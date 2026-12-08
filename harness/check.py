"""Independent checker: computes what the ledger must contain from the scenario and the
clock the runner controlled, then compares. Uses no app code.

Expected booking, from first principles:
- An upload is applied at the tick it was sent. A return or void whose sale is not
  there yet waits, and is applied at the tick its sale arrives.
- Target: sale, return and gift-card redemption on their own store and business day;
  void on its sale's store and day, for the sale's full amount.
- The day closes at 02:00. If the clock's business day is past the target day when an
  effect is applied, it lands in the clock's day as an adjustment linked to the target.
"""
import hashlib
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

import psycopg

from .common import DB_URL, H, bday, compose, http, totals_line
from .generate import GC_WINDOW, Scenario
from .run import RunLog, tick_of, tick_time

COLUMNS = ("sales", "returns", "voids", "net_sales", "adjustments", "giftcard_tender")


@dataclass
class Result:
    name: str
    ok: bool
    detail: str


@dataclass
class Effect:
    event_id: str
    store: str
    day: str
    adjustment_of: str | None
    kind: str
    amount: int


def expected_effects(sc: Scenario, log: RunLog) -> tuple[list[Effect], dict[str, dict]]:
    first: dict[str, tuple[int, dict]] = {}
    for u in sc.uploads:
        k = tick_of(u.arrival)
        if u.payload["event_id"] not in first or k < first[u.payload["event_id"]][0]:
            first[u.payload["event_id"]] = (k, u.payload)
    for e in log.gc_offline:
        first[e["event_id"]] = (tick_of(GC_WINDOW[1]), e)

    def book(event_id, store, target, applied_at: datetime, kind, amount) -> Effect:
        today = bday(applied_at)
        if today > target:
            return Effect(event_id, store, today.isoformat(), target.isoformat(), kind, amount)
        return Effect(event_id, store, target.isoformat(), None, kind, amount)

    effects = []
    for event_id, (k, e) in first.items():
        at = tick_time(k)
        occurred = datetime.fromisoformat(e["occurred_at"])
        if e["type"] == "sale":
            effects.append(book(event_id, e["store_id"], bday(occurred), at, "sale", e["amount"]))
        elif e["type"] in ("return", "void"):
            ks, sale = first[e["ref_sale"]]
            at = max(at, tick_time(ks))
            if e["type"] == "return":
                effects.append(book(event_id, e["store_id"], bday(occurred), at, "return", e["amount"]))
            else:
                sale_day = bday(datetime.fromisoformat(sale["occurred_at"]))
                effects.append(book(event_id, sale["store_id"], sale_day, at, "void", sale["amount"]))
        elif e["type"] == "giftcard_redeem":
            effects.append(book(event_id, e["store_id"], bday(occurred), at, "giftcard_tender", e["amount"]))
    for op in log.online:
        if op["kind"] == "redeem" and op["status"] == 200:
            at = datetime.fromisoformat(op["clock"])
            effects.append(book(op["reply"]["event_id"], op["body"]["store_id"], bday(at), at,
                                "giftcard_tender", op["body"]["amount"]))
    return effects, {eid: e for eid, (_, e) in first.items()}


def expected_totals(effects: list[Effect]) -> dict[tuple[str, str], tuple]:
    sums: dict[tuple[str, str], dict[str, int]] = defaultdict(lambda: dict.fromkeys(COLUMNS, 0))
    column = {"sale": "sales", "return": "returns", "void": "voids", "giftcard_tender": "giftcard_tender"}
    sign = {"sale": 1, "return": -1, "void": -1, "giftcard_tender": 0}
    for e in effects:
        row = sums[(e.store, e.day)]
        row[column[e.kind]] += e.amount
        row["net_sales"] += sign[e.kind] * e.amount
        if e.adjustment_of:
            row["adjustments"] += sign[e.kind] * e.amount
    return {k: tuple(v[c] for c in COLUMNS) for k, v in sums.items()}


def sha_of(rows: list[dict]) -> str:
    rows = sorted(rows, key=lambda r: (r["store_id"].encode(), r["day"]))
    return hashlib.sha256("\n".join(totals_line(r) for r in rows).encode()).hexdigest()


def check(sc: Scenario, log: RunLog) -> list[Result]:
    results: list[Result] = []
    add = lambda name, ok, detail: results.append(Result(name, bool(ok), detail))
    ours = (f"h{sc.run}-s", sc.web_store)
    effects, unique = expected_effects(sc, log)
    want = expected_totals(effects)
    all_rows = http.get("/totals").json()["totals"]
    rows = [r for r in all_rows if r["store_id"].startswith(ours)]
    got = {(r["store_id"], r["day"]): tuple(r[c] for c in COLUMNS) for r in rows}

    wrong = sorted(k for k in want.keys() | got.keys() if want.get(k) != got.get(k))
    want_sha = sha_of([{"store_id": s, "day": d, **dict(zip(COLUMNS, v))} for (s, d), v in want.items()])
    add("store-day totals match the harness checksum", not wrong and want_sha == sha_of(rows),
        f"{len(want)} store-days, sha256 {want_sha[:16]}..." + (f"; {len(wrong)} differ, e.g. {wrong[:3]} "
        f"want {[want.get(k) for k in wrong[:3]]} got {[got.get(k) for k in wrong[:3]]}" if wrong else ""))

    want_adj = {(e.event_id, e.day, e.adjustment_of, e.kind, e.amount) for e in effects if e.adjustment_of}
    stores = {e.store for e in effects}
    got_adj = {(a["event_id"], a["day"], a["adjustment_of"], a["kind"], a["amount"])
               for s in stores for a in http.get(f"/stores/{s}/adjustments").json()["adjustments"]}
    add("late events booked only as linked adjustments", want_adj == got_adj,
        f"{len(want_adj)} adjustments" + ("" if want_adj == got_adj else
        f"; missing {len(want_adj - got_adj)}, unexpected {len(got_adj - want_adj)}"))

    status = {(r["store_id"], r["day"]): r for r in rows}
    changed = [k for k, frozen in log.closed_snapshots.items()
               if status[k]["closed_total"] != frozen or status[k]["net_sales"] != frozen or want[k][3] != frozen]
    add("closed days never changed", log.closed_snapshots and not changed,
        f"{len(log.closed_snapshots)} closed store-days snapshotted at 02:00, re-read at the end"
        + (f"; changed: {changed[:3]}" if changed else ""))

    with psycopg.connect(DB_URL) as db:
        n_events = db.execute("SELECT count(*) FROM events WHERE event_id = ANY(%s)", (list(unique),)).fetchone()[0]
        n_apps = db.execute(
            "SELECT count(*) FROM applications WHERE event_id = ANY(%s)", ([e.event_id for e in effects],)
        ).fetchone()[0]
        add("every event applied exactly once", n_events == len(unique) and n_apps == len(effects)
            and log.statuses["conflict"] == 0,
            f"{len(unique)} unique events in the log, {n_apps} effects, "
            f"uploads: {dict(log.statuses)}")

        stuck = db.execute("""SELECT count(*) FROM parked p JOIN sale_keys k ON k.sale_id = p.ref_sale
                              WHERE k.arrived""").fetchone()[0]
        ours_parked = db.execute("SELECT count(*) FROM parked WHERE store_id LIKE %s", (f"h{sc.run}-%",)).fetchone()[0]
        add("nothing left parked whose sale exists", stuck == 0 and ours_parked == 0,
            f"stuck anywhere: {stuck}; parked in this run: {ours_parked}")

        flagged_sales = db.execute(
            "SELECT count(*) FROM sale_keys WHERE exception AND sale_id LIKE %s", (f"h{sc.run}-%",)
        ).fetchone()[0]
        add("no false exception flags", flagged_sales == 0, f"{flagged_sales} sales flagged")

        results += _check_gift_cards(sc, log)
        results += _check_loyalty(unique, db)
    results += _check_rebuild(all_rows)
    return results


def _check_gift_cards(sc: Scenario, log: RunLog) -> list[Result]:
    spent = defaultdict(int)
    for op in log.online:
        if op["kind"] == "redeem" and op["status"] == 200:
            spent[op["path"].split("/")[2]] += op["body"]["amount"]
    for e in log.gc_offline:
        spent[e["card_id"]] += e["amount"]
    flagged = {c["card_id"]: c["overspend"] for c in http.get("/giftcards/overspent").json()["cards"]}
    bad, over = [], []
    for card in sc.cards:
        view = http.get(f"/giftcards/{card.card_id}").json()
        balance = card.balance - spent[card.card_id]
        if view["balance"] < 0:
            over.append(view["overspend"])
        if (view["balance"] != balance or not 0 <= view["overspend"] <= H or view["escrow"] != 0
                or (view["overspend"] > 0) != (card.card_id in flagged)):
            bad.append((card.card_id, balance, view))
    stores = [len(c.stores) for c in sc.cards]
    return [Result("gift-card overspend <= H and every overspend flagged", not bad and bool(over),
                   f"{len(sc.cards)} cards at {min(stores)}-{max(stores)} offline stores, {len(log.leases)} leases, "
                   f"{len(log.gc_offline)} offline redemptions; {len(over)} cards overspent, max {max(over, default=0)} "
                   f"(H = {H}); all flagged" + (f"; WRONG: {bad[:2]}" if bad else ""))]


def _check_loyalty(unique: dict[str, dict], db) -> list[Result]:
    want = defaultdict(int)
    for e in unique.values():
        if e["type"] == "loyalty_earn":
            want[e["account_id"]] += e["points"]
        elif e["type"] == "loyalty_burn":
            want[e["account_id"]] -= e["points"]
    got = dict((a, (b, d)) for a, b, d in db.execute(
        "SELECT account_id, balance, debt FROM loyalty_accounts WHERE account_id = ANY(%s)", (list(want),)))
    bad = [a for a, w in want.items() if got.get(a) != (w, max(0, -w))]
    return [Result("loyalty balances converge, debts flagged", not bad,
                   f"{len(want)} accounts, {sum(w < 0 for w in want.values())} in debt"
                   + (f"; wrong: {bad[:3]}" if bad else ""))]


def _check_rebuild(all_rows: list[dict]) -> list[Result]:
    ours = sha_of(all_rows)
    before = json.loads(compose("exec", "-T", "app1", "python", "-m", "ledger.rebuild", "--check", check=False))
    rebuilt = json.loads(compose("exec", "-T", "app1", "python", "-m", "ledger.rebuild", "--rebuild"))
    after = json.loads(compose("exec", "-T", "app1", "python", "-m", "ledger.rebuild", "--check", check=False))
    ok = before["ok"] and after["ok"] and ours == before["live_sha256"] == rebuilt["sha256"] == after["live_sha256"]
    return [Result("drop-and-rebuild gives the same SHA-256", ok,
                   f"{rebuilt['rows']} totals rows; before {before['live_sha256'][:16]}..., "
                   f"after {rebuilt['sha256'][:16]}..., harness-computed {ours[:16]}...; "
                   f"check before/after: {before['ok']}/{after['ok']}")]
