"""Step 5: queries and read-model rebuild."""
import hashlib
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date

from conftest import BASE_URL, http, post_batch, ret, sale, set_clock, uid
from ledger import rebuild


def keep_ingesting(stop: threading.Event, stores: list[str], statuses: list[int]) -> None:
    """Post batches that touch every store in `stores` until stopped."""
    while not stop.is_set():
        batch = [sale(uid("s"), st, 10) for st in stores for _ in range(5)]
        statuses.append(post_batch(batch).status_code)


def ingest_in_background(stores: list[str], senders: int = 4):
    stop, statuses = threading.Event(), []
    pool = ThreadPoolExecutor(senders)
    for _ in range(senders):
        pool.submit(keep_ingesting, stop, stores, statuses)
    return stop, pool, statuses


# ---------- queries ----------

def test_store_day_and_adjustment_queries():
    store = uid("store")
    s = uid("s")
    post_batch([sale(s, store, 1000), ret(uid("r"), store, s, 250)])
    set_clock("2026-01-06T09:00:00+05:30")
    late = uid("s")
    post_batch([sale(late, store, 450, "2026-01-05T21:00:00+05:30")])

    mon = http.get(f"{BASE_URL}/stores/{store}/days/2026-01-05").json()
    assert {k: mon[k] for k in ("sales", "returns", "net_sales", "status", "closed_total")} == \
        {"sales": 1000, "returns": 250, "net_sales": 750, "status": "closed", "closed_total": 750}
    tue = http.get(f"{BASE_URL}/stores/{store}/days/2026-01-06").json()
    assert (tue["net_sales"], tue["adjustments"], tue["status"]) == (450, 450, "open")

    adj = http.get(f"{BASE_URL}/stores/{store}/adjustments").json()["adjustments"]
    assert [(a["event_id"], a["day"], a["adjustment_of"], a["kind"], a["amount"]) for a in adj] == \
        [(late, "2026-01-06", "2026-01-05", "sale", 450)]

    rows = http.get(f"{BASE_URL}/totals", params={"store_id": store}).json()["totals"]
    assert [(r["day"], r["net_sales"]) for r in rows] == [("2026-01-05", 750), ("2026-01-06", 450)]
    assert http.get(f"{BASE_URL}/stores/{store}/days/2026-02-01").status_code == 404


def test_queries_during_ingest_never_see_half_a_batch():
    """Every batch adds 50 to store A and 50 to store B. A reader that ever saw half a
    batch would see A and B differ, or a total that is not a multiple of 50."""
    a, b = uid("storeA"), uid("storeB")
    stop, pool, statuses = ingest_in_background([a, b])
    seen = []
    try:
        for _ in range(150):
            rows = http.get(f"{BASE_URL}/totals", params={"store_id": [a, b]}).json()["totals"]
            seen.append({r["store_id"]: r["sales"] for r in rows})
    finally:
        stop.set()
        pool.shutdown()

    assert set(statuses) == {200}
    assert len({tuple(sorted(s.values())) for s in seen}) > 5       # readers really overlapped writers
    for snapshot in seen:
        assert snapshot.get(a, 0) == snapshot.get(b, 0)
        assert snapshot.get(a, 0) % 50 == 0


# ---------- rebuild ----------

def test_rebuild_check_matches_in_every_snapshot_while_ingest_runs(app_pool):
    stop, pool, statuses = ingest_in_background([uid("store") for _ in range(3)])
    try:
        results = [rebuild.check() for _ in range(15)]
    finally:
        stop.set()
        pool.shutdown()
    assert set(statuses) == {200}
    assert all(r["ok"] for r in results), [r["mismatches"] for r in results if not r["ok"]]
    assert len({r["live_sha256"] for r in results}) > 1                 # ingest really moved on between checks


def test_drop_and_rebuild_twice_gives_the_same_sha256(app_pool):
    before = rebuild.check()
    assert before["ok"]
    first = rebuild.drop_and_rebuild()
    second = rebuild.drop_and_rebuild()
    assert first["sha256"] == second["sha256"] == before["live_sha256"]
    assert rebuild.check()["ok"]


def test_drop_and_rebuild_during_ingest_loses_nothing(app_pool):
    stop, pool, statuses = ingest_in_background([uid("store") for _ in range(3)])
    try:
        for _ in range(3):
            rebuild.drop_and_rebuild()
    finally:
        stop.set()
        pool.shutdown()
    assert set(statuses) == {200}                                       # ingest paused, never failed
    assert rebuild.check()["ok"]


def test_check_detects_a_corrupted_read_model_and_rebuild_repairs_it(conn, app_pool):
    store = uid("store")
    post_batch([sale(uid("s"), store, 1000)])                           # Monday, still open
    conn.execute("UPDATE totals SET sales = sales + 1 WHERE store_id = %s", (store,))

    broken = rebuild.check()
    assert not broken["ok"]
    assert any(m[0] == store for m in broken["mismatches"]["totals"])

    rebuild.drop_and_rebuild()
    assert rebuild.check()["ok"]
    assert conn.execute("SELECT sales FROM totals WHERE store_id = %s", (store,)).fetchone() == (1000,)


def test_sha256_format_is_fixed():
    rows = [("s1", date(2026, 1, 5), 1000, 250, 0, 750, 0, 0), ("s2", date(2026, 1, 6), 5, 0, 0, 5, 5, 0)]
    expected = hashlib.sha256(b"s1|2026-01-05|1000|250|0|750|0|0\ns2|2026-01-06|5|0|0|5|5|0").hexdigest()
    assert rebuild.sha256_of(rows) == expected


def test_rebuild_command_line():
    env = {**os.environ, "PYTHONPATH": "app"}
    out = subprocess.run([sys.executable, "-m", "ledger.rebuild", "--check"],
                         env=env, capture_output=True, text=True)
    assert out.returncode == 0, out.stdout + out.stderr
    assert '"ok": true' in out.stdout
