"""Step 4: test clock, day close, adjustments, parked-return expiry, background jobs."""
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

from conftest import (BASE_URL, http, post_batch, ret, run_together, sale, set_clock, uid,
                      wait_until)
from ledger import booking, clock, dayclose, db, locks

MON = date(2026, 1, 5)
TUE = date(2026, 1, 6)
WED = date(2026, 1, 7)


def day_row(conn, store: str, day: date):
    """(sales, returns, voids, net_sales, adjustments) for one store-day, or None."""
    return conn.execute(
        "SELECT sales, returns, voids, net_sales, adjustments FROM totals WHERE store_id = %s AND day = %s",
        (store, day),
    ).fetchone()


def day_status(conn, store: str, day: date):
    return conn.execute(
        "SELECT status, closed_total FROM store_days WHERE store_id = %s AND day = %s", (store, day)
    ).fetchone()


def application(conn, event_id: str):
    return conn.execute(
        "SELECT day, adjustment_of, kind, amount, note FROM applications WHERE event_id = %s", (event_id,)
    ).fetchone()


# ---------- worked example ----------

def test_late_sale_after_close_is_an_adjustment_linked_to_the_closed_day(conn):
    """Store 12's Monday closes at 02:00 Tuesday. A Monday 21:00 sale of 450 arrives
    Tuesday 09:00: Monday is unchanged, Tuesday gets +450 linked to Monday."""
    store = uid("store-12")
    set_clock("2026-01-05T20:30:00+05:30")
    post_batch([sale(uid("s"), store, 1000, "2026-01-05T20:00:00+05:30")])

    set_clock("2026-01-06T02:00:01+05:30")
    wait_until(lambda: day_status(conn, store, MON) == ("closed", 1000))   # closed by the job

    set_clock("2026-01-06T09:00:00+05:30")
    late = uid("s")
    assert post_batch([sale(late, store, 450, "2026-01-05T21:00:00+05:30")]).status_code == 200

    assert day_row(conn, store, MON) == (1000, 0, 0, 1000, 0)
    assert day_row(conn, store, TUE) == (450, 0, 0, 450, 450)
    assert application(conn, late) == (TUE, MON, "sale", 450, None)


def test_ingest_closes_a_due_day_itself_if_the_job_has_not(conn):
    """No event ever lands in a day after its cutoff, however late the job is. A store
    with no Monday sales still gets Monday closed (at 0) and the late sale adjusts it."""
    store = uid("store")
    set_clock("2026-01-06T09:00:00+05:30")
    late = uid("s")
    post_batch([sale(late, store, 450, "2026-01-05T21:00:00+05:30")])
    assert day_status(conn, store, MON) == ("closed", 0)
    assert day_row(conn, store, MON) is None
    assert application(conn, late) == (TUE, MON, "sale", 450, None)


def test_late_return_and_void_for_a_closed_day_are_negative_adjustments(conn):
    store = uid("store")
    s1, s2 = uid("s"), uid("s")
    post_batch([sale(s1, store, 1000), sale(s2, store, 700)])
    set_clock("2026-01-06T09:00:00+05:30")
    post_batch([
        ret(uid("r"), store, s1, 200, "2026-01-05T22:00:00+05:30"),
        {"event_id": uid("v"), "type": "void", "store_id": store,
         "occurred_at": "2026-01-05T22:30:00+05:30", "ref_sale": s2},
    ])
    assert day_row(conn, store, MON) == (1700, 0, 0, 1700, 0)
    assert day_row(conn, store, TUE) == (0, 200, 700, -900, -900)


# ---------- day close under concurrency ----------

def test_day_close_while_batches_are_ingested(conn):
    """Eight senders keep posting Monday sales while the clock crosses 02:00 Tuesday.
    Batches land on both sides of the close; Monday's frozen total never moves and
    nothing is lost or counted twice."""
    store = uid("store")
    set_clock("2026-01-05T23:50:00+05:30")
    batches = [[sale(uid("s"), store, 10 + i, "2026-01-05T23:00:00+05:30") for i in range(10)]
               for _ in range(60)]
    statuses = []
    flipped = threading.Event()

    def send(batch):
        statuses.append(post_batch(batch).status_code)
        if len(statuses) == 20:
            set_clock("2026-01-06T02:10:00+05:30")
            flipped.set()

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(send, batches))

    assert flipped.is_set() and statuses == [200] * 60
    total = sum(e["amount"] for b in batches for e in b)
    mon, tue = day_row(conn, store, MON), day_row(conn, store, TUE)
    assert day_status(conn, store, MON) == ("closed", mon[3])
    assert mon[3] > 0 and tue[4] > 0                 # batches really landed on both sides
    assert mon[3] + tue[4] == total                  # nothing lost, nothing doubled
    ids = [e["event_id"] for b in batches for e in b]
    assert conn.execute("SELECT count(*) FROM applications WHERE event_id = ANY(%s)", (ids,)).fetchone() == (600,)

    frozen = mon[3]
    set_clock("2026-01-06T09:00:00+05:30")
    post_batch([sale(uid("s"), store, 999, "2026-01-05T23:30:00+05:30")])
    assert day_row(conn, store, MON)[3] == frozen
    assert day_status(conn, store, MON) == ("closed", frozen)


def test_one_day_closed_by_many_closers_at_once_is_closed_exactly_once(conn, app_pool):
    store = uid("store")
    post_batch([sale(uid("s"), store, 1234)])

    def close():
        with db.transaction() as c:
            locks.acquire(c, set(), lambda _: locks.Scope(stores={store}))
            return booking.close_day(c, store, MON, clock.now(c))

    results = run_together([close] * 8)
    assert results.count(True) == 1
    assert day_status(conn, store, MON) == ("closed", 1234)


def test_close_job_on_many_threads_and_both_replicas_closes_every_day(conn, app_pool):
    stores = [uid("store") for _ in range(30)]
    post_batch([sale(uid("s"), s, 100 + i) for i, s in enumerate(stores)])
    set_clock("2026-01-06T03:00:00+05:30")             # the replicas' jobs start closing too

    run_together([dayclose.close_due_days] * 8)

    for i, s in enumerate(stores):
        assert day_status(conn, s, MON) == ("closed", 100 + i)


# ---------- parked-return expiry ----------

def test_parked_return_expires_after_48h_and_a_later_sale_applies_alone(conn, app_pool):
    store = uid("store")
    s, r = uid("s"), uid("r")
    set_clock("2026-01-05T12:00:00+05:30")
    post_batch([ret(r, store, s, 300, "2026-01-05T11:30:00+05:30")])

    set_clock("2026-01-07T11:59:00+05:30")             # 47 h 59 min later
    dayclose.expire_parked()
    assert conn.execute("SELECT count(*) FROM parked WHERE event_id = %s", (r,)).fetchone() == (1,)

    set_clock("2026-01-07T12:00:00+05:30")             # 48 h later
    wait_until(lambda: application(conn, r) is not None)
    assert application(conn, r) == (WED, MON, "return", 300, "unmatched_return")
    assert conn.execute("SELECT count(*) FROM parked WHERE event_id = %s", (r,)).fetchone() == (0,)

    post_batch([sale(s, store, 1000, "2026-01-05T11:00:00+05:30")])
    assert conn.execute(
        "SELECT returned, exception FROM sale_keys WHERE sale_id = %s", (s,)
    ).fetchone() == (0, False)
    assert day_row(conn, store, WED) == (1000, 300, 0, 700, 700)


def test_expiry_racing_late_sales_applies_every_return_exactly_once(conn, app_pool):
    """20 returns have waited 48 h. Their sales arrive at the same moment as expiry runs
    on 6 threads here (and on both replicas). Each return ends up booked exactly once,
    either matched or unmatched, and nothing stays parked."""
    store = uid("store")
    pairs = [(uid("s"), uid("r")) for _ in range(20)]
    set_clock("2026-01-05T12:00:00+05:30")
    post_batch([ret(r, store, s, 50, "2026-01-05T11:30:00+05:30") for s, r in pairs])

    set_clock("2026-01-07T12:00:01+05:30")
    sales = [lambda s=s: post_batch([sale(s, store, 1000, "2026-01-05T11:00:00+05:30")]).status_code
             for s, _ in pairs]
    results = run_together(sales + [dayclose.expire_parked] * 6)

    assert results[:20] == [200] * 20
    returns = [r for _, r in pairs]
    rows = conn.execute(
        "SELECT event_id, note FROM applications WHERE event_id = ANY(%s)", (returns,)
    ).fetchall()
    assert sorted(eid for eid, _ in rows) == sorted(returns)          # exactly once each
    assert conn.execute("SELECT count(*) FROM parked WHERE event_id = ANY(%s)", (returns,)).fetchone() == (0,)
    # Matched or not, every refund counts once: 20 x 50 on the returns line.
    assert day_row(conn, store, WED)[1] == 1000


# ---------- clock ----------

def test_timestamp_far_in_the_future_uses_the_server_day_and_is_flagged(conn):
    store = uid("store")
    set_clock("2026-01-05T12:00:00+05:30")
    near, far = uid("s"), uid("s")
    post_batch([
        sale(near, store, 100, "2026-01-05T12:04:00+05:30"),   # 4 min ahead: trusted
        sale(far, store, 200, "2026-01-07T12:00:00+05:30"),    # 2 days ahead: corrected
    ])
    assert application(conn, near) == (MON, None, "sale", 100, None)
    assert application(conn, far) == (MON, None, "sale", 200, "clock_corrected")


def test_test_clock_endpoint_moves_both_replicas():
    set_clock("2026-03-01T10:00:00+05:30")
    seen = {datetime.fromisoformat(http.get(f"{BASE_URL}/test/clock").json()["now"]) for _ in range(6)}
    assert seen == {datetime(2026, 3, 1, 4, 30, tzinfo=timezone.utc)}


def test_test_clock_endpoint_does_not_exist_in_real_mode():
    code = "from ledger.main import app; print(sorted(r.path for r in app.routes))"
    env = {**os.environ, "CLOCK_MODE": "real", "PYTHONPATH": "app"}
    out = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True)
    assert "/batches" in out.stdout and "/test/clock" not in out.stdout
