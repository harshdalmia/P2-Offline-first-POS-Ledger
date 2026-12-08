"""Runner: plays a scenario against the ledger on the shared test clock.

The timeline moves in one-hour ticks. At each tick the runner sets the clock, then
uploads every event whose arrival falls in that hour (one batch per store, at most
500 events, retried until acknowledged) and waits for all of them before moving the
clock. So every effect is applied at a known clock value, and the checker can work out
on which day it must land without asking the ledger.

Alongside the timeline:
- load: a reader queries totals at 50 requests per second while probe batches (+10 to
  two probe stores each) are ingested; any read where the two differ saw half a batch;
- chaos: at a chosen tick app1 is killed with SIGKILL while that tick's uploads are in
  flight, and restarted some ticks later.
"""
import math
import random
import statistics
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import httpx

from .common import compose, http, iso, post_until_acked, set_clock, wait_healthy, bday
from .generate import GC_WINDOW, SETUP_AT, START, Scenario

TICK = timedelta(hours=1)


def tick_of(t: datetime) -> int:
    """The tick at which an upload arriving at `t` is sent: the first tick at or after it."""
    return max(0, math.ceil((t - START) / TICK))


def tick_time(k: int) -> datetime:
    return START + k * TICK


@dataclass
class RunLog:
    online: list[dict] = field(default_factory=list)          # every online gift-card call and its outcome
    gc_offline: list[dict] = field(default_factory=list)      # offline redemption events, uploaded at reconnect
    leases: list[dict] = field(default_factory=list)
    closed_snapshots: dict[tuple[str, str], int] = field(default_factory=dict)
    statuses: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    load: dict = field(default_factory=dict)
    chaos: list[str] = field(default_factory=list)
    last_tick: int = 0


class Load:
    """Reads the two probe stores at a fixed 50 per second while probe batches are ingested.

    Open loop: a scheduler sends a read every 20 ms whether or not earlier replies have
    come back, and a pool of reader threads lets slow replies overlap. (A single thread
    that waits for each reply cannot exceed 1 / latency reads per second.)
    """

    RATE = 50                     # reads per second
    READERS = 16                  # enough threads that slow replies never hold the schedule back

    def __init__(self, run: str):
        self.a, self.b = f"h{run}-probeA", f"h{run}-probeB"
        self.now = SETUP_AT
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.latencies: list[float] = []
        self.partial = self.errors = self.probes = 0
        self.started = self.ended = 0.0

    def start(self) -> None:
        threading.Thread(target=self._schedule, daemon=True).start()
        threading.Thread(target=self._write, daemon=True).start()

    def _schedule(self) -> None:
        with ThreadPoolExecutor(self.READERS) as readers:
            self.started = next_at = time.perf_counter()
            while not self.stop.is_set():
                readers.submit(self._read_once)
                next_at += 1 / self.RATE
                time.sleep(max(0.0, next_at - time.perf_counter()))
            self.ended = time.perf_counter()

    def _read_once(self) -> None:
        t0 = time.perf_counter()
        try:
            rows = http.get("/totals", params={"store_id": [self.a, self.b]}).json()["totals"]
            sums = defaultdict(int)
            for r in rows:
                sums[r["store_id"]] += r["sales"]
            with self.lock:
                self.latencies.append(time.perf_counter() - t0)
                if sums[self.a] != sums[self.b]:
                    self.partial += 1
        except (httpx.HTTPError, KeyError, ValueError):
            with self.lock:
                self.errors += 1

    def _write(self) -> None:
        n = 0
        while not self.stop.is_set():
            n += 1
            at = self.now.isoformat()
            batch = [{"event_id": f"{s}-{n}", "type": "sale", "store_id": s, "occurred_at": at, "amount": 10}
                     for s in (self.a, self.b)]
            try:
                post_until_acked(batch)
                self.probes += 1
            except RuntimeError:
                self.errors += 1
            time.sleep(0.2)

    def report(self) -> dict:
        self.stop.set()
        time.sleep(1)                                   # let the scheduler record its end time
        lat = sorted(self.latencies) or [0.0]
        seconds = max((self.ended or time.perf_counter()) - self.started, 1e-9)
        return {
            "target_per_s": self.RATE,
            "achieved_per_s": round(len(self.latencies) / seconds, 1),
            "seconds": round(seconds),
            "reads": len(self.latencies),
            "p50_ms": round(statistics.median(lat) * 1000, 1),
            "p95_ms": round(lat[int(len(lat) * 0.95) - 1] * 1000, 1),
            "max_ms": round(lat[-1] * 1000, 1),
            "partial_batches_seen": self.partial,
            "read_errors": self.errors,
            "probe_batches": self.probes,
        }


def run(sc: Scenario, chaos: bool = True, load: bool = True, workers: int = 16) -> RunLog:
    log = RunLog()
    rng = random.Random(sc.seed + 1)
    schedule: dict[int, list[dict]] = defaultdict(list)
    for u in sc.uploads:
        schedule[tick_of(u.arrival)].append(u.payload)

    _setup_cards(sc, log)
    probe = Load(sc.run) if load else None
    if probe:
        probe.start()

    last = max(schedule)
    gc_reconnect = tick_of(GC_WINDOW[1])
    kill_at, restart_at = (round(last * 0.3), round(last * 0.3) + 6) if chaos else (-1, -1)
    with ThreadPoolExecutor(workers) as pool:
        for k in range(last + 1):
            now = tick_time(k)
            set_clock(now)
            if probe:
                probe.now = now
            if k == tick_of(GC_WINDOW[0]):
                schedule[gc_reconnect] += _offline_gc_spend(sc, log, rng)
            if k == kill_at:
                threading.Timer(0.3, _kill, args=(log,)).start()
            _upload(pool, schedule.pop(k, []), log)
            if k == restart_at:
                compose("start", "app1")
                wait_healthy()
                log.chaos.append(f"tick {k}: app1 restarted")
            _drain_online(sc, log, now)
            if k == gc_reconnect:
                for lease in log.leases:                    # stores reconnected and uploaded: settle
                    http.post(f"/leases/{lease['lease_id']}/settle").raise_for_status()
            if bday(now) > bday(now - TICK):                # the 02:00 close just happened
                _snapshot_closed(sc, log, bday(now))
    log.last_tick = last
    if probe:
        log.load = probe.report()
    return log


def _upload(pool: ThreadPoolExecutor, events: list[dict], log: RunLog) -> None:
    by_store: dict[str, list[dict]] = defaultdict(list)
    for e in events:
        by_store[e["store_id"]].append(e)
    batches = [evs[i:i + 500] for evs in by_store.values() for i in range(0, len(evs), 500)]
    for reply in pool.map(post_until_acked, batches):
        for r in reply["results"]:
            log.statuses[r["status"]] += 1


def _kill(log: RunLog) -> None:
    compose("kill", "-s", "SIGKILL", "app1")
    log.chaos.append("app1 killed with SIGKILL while uploads were in flight")


def _snapshot_closed(sc: Scenario, log: RunLog, today) -> None:
    """Right after 02:00: wait until every earlier harness day is closed, then record
    its frozen total. The checker later confirms none of them ever changed."""
    prefix = f"h{sc.run}-s"
    deadline = time.monotonic() + 30
    while True:
        rows = [r for r in http.get("/totals").json()["totals"]
                if r["store_id"].startswith(prefix) and r["day"] < today.isoformat()]
        if all(r["status"] == "closed" for r in rows) or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    for r in rows:
        log.closed_snapshots.setdefault((r["store_id"], r["day"]), r["closed_total"])


# ---------- gift cards ----------

def _online(log: RunLog, kind: str, path: str, body: dict, clock: datetime) -> httpx.Response:
    r = http.post(path, json=body)
    log.online.append({"kind": kind, "path": path, "body": body, "clock": iso(clock),
                       "status": r.status_code, "reply": r.json()})
    return r


def _setup_cards(sc: Scenario, log: RunLog) -> None:
    """Issue each card at its first store, use it online at the others (a minute apart,
    so 'most recent store' is well defined), then every store asks for a lease."""
    t = SETUP_AT
    for card in sc.cards:
        t += timedelta(minutes=1)
        set_clock(t)
        _online(log, "issue", "/giftcards",
                {"card_id": card.card_id, "store_id": card.stores[0], "amount": card.balance}, t)
        for store in card.stores[1:]:
            t += timedelta(minutes=1)
            set_clock(t)
            r = _online(log, "redeem", f"/giftcards/{card.card_id}/redeem", {"store_id": store, "amount": 1}, t)
            assert r.status_code == 200, r.text
        for store in card.stores:
            r = http.post(f"/giftcards/{card.card_id}/leases", json={"store_id": store})
            if r.status_code == 201:
                log.leases.append(r.json())


def _offline_gc_spend(sc: Scenario, log: RunLog, rng: random.Random) -> list[dict]:
    """While the stores are offline, each leased store spends up to its allowance (the
    terminal rule). These redemptions are buffered and uploaded at reconnect."""
    events = []
    for lease in log.leases:
        left = lease["allowance"] if rng.random() < 0.7 else rng.randint(0, lease["allowance"])
        n = 0
        while left > 0:
            n += 1
            amount = min(left, rng.randint(100, 900))
            at = GC_WINDOW[0] + timedelta(minutes=rng.uniform(5, 230))
            events.append({"event_id": f"{lease['card_id']}-{lease['store_id']}-g{n}", "type": "giftcard_redeem",
                           "store_id": lease["store_id"], "terminal_id": "t1", "occurred_at": at.isoformat(),
                           "amount": amount, "card_id": lease["card_id"]})
            left -= amount
    log.gc_offline = events
    return events


def _drain_online(sc: Scenario, log: RunLog, now: datetime) -> None:
    """Online redemptions on the same cards while their stores are offline."""
    for card in sc.cards:
        for when, amount in card.drains:
            if when == now:
                _online(log, "redeem", f"/giftcards/{card.card_id}/redeem",
                        {"store_id": sc.web_store, "amount": amount}, now)
