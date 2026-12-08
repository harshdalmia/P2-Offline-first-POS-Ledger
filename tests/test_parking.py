"""Step 3: returns and voids, parking, and arrival-order independence."""
import itertools
import time

import pytest

from conftest import post_batch, ret, run_concurrently, run_together, sale, set_clock, store_totals, uid, void
from ledger import booking, ingest, locks
from ledger.ingest import Event

DAY1 = "2026-01-05T12:00:00+05:30"
LATER = "2026-01-05T15:00:00+05:30"


def sale_flags(conn, sale_id: str) -> tuple:
    return conn.execute(
        "SELECT arrived, voided, returned, exception FROM sale_keys WHERE sale_id = %s", (sale_id,)
    ).fetchone()


def stuck(conn, sale_ids: list[str]) -> int:
    """Returns/voids still parked although their sale has arrived. Must always be 0."""
    return conn.execute(
        """SELECT count(*) FROM parked p JOIN sale_keys k ON k.sale_id = p.ref_sale
           WHERE k.arrived AND p.ref_sale = ANY(%s)""",
        (sale_ids,),
    ).fetchone()[0]


def parked_count(conn, sale_id: str) -> int:
    return conn.execute("SELECT count(*) FROM parked WHERE ref_sale = %s", (sale_id,)).fetchone()[0]


# ---------- worked examples ----------

def test_void_before_its_sale_is_parked_then_cancels_the_sale(conn):
    store = uid("store")
    s40, v7 = uid("s-40"), uid("v-7")

    assert post_batch([void(v7, store, s40)]).json()["results"][0]["status"] == "applied"
    assert parked_count(conn, s40) == 1
    assert store_totals(conn, store) == {}

    post_batch([sale(s40, store, 1000)])
    assert parked_count(conn, s40) == 0
    assert store_totals(conn, store) == {"2026-01-05": (1000, 0, 1000, 0)}


def test_orphan_return_is_parked_and_applied_when_its_sale_arrives(conn):
    store = uid("store")
    s55, r9 = uid("s-55"), uid("r-9")

    post_batch([ret(r9, store, s55, 300, "2026-01-05T10:00:00+05:30")])
    assert parked_count(conn, s55) == 1
    assert store_totals(conn, store) == {}

    post_batch([sale(s55, store, 1000, "2026-01-05T09:00:00+05:30")])
    assert parked_count(conn, s55) == 0
    assert store_totals(conn, store) == {"2026-01-05": (1000, 300, 0, 700)}


def test_return_and_sale_in_the_same_batch_apply_together(conn):
    store = uid("store")
    s, r = uid("s"), uid("r")
    post_batch([ret(r, store, s, 400), sale(s, store, 1000)])  # return listed first
    assert parked_count(conn, s) == 0
    assert store_totals(conn, store) == {"2026-01-05": (1000, 400, 0, 600)}


def test_return_books_on_its_own_store_and_day_void_on_the_sales(conn):
    """Sales on Monday at store A; on Tuesday store B takes a return for one and a
    void for the other. The return counts on B's Tuesday. The void cancels the sale on
    A's Monday, which is closed by then, so it becomes an adjustment on A's Tuesday."""
    a, b = uid("storeA"), uid("storeB")
    s1, s2 = uid("s"), uid("s")
    post_batch([sale(s1, a, 1000, DAY1), sale(s2, a, 500, DAY1)])
    set_clock("2026-01-06T16:00:00+05:30")
    post_batch([
        ret(uid("r"), b, s1, 300, "2026-01-06T15:00:00+05:30"),
        void(uid("v"), b, s2, "2026-01-06T15:30:00+05:30"),
    ])
    assert store_totals(conn, a) == {"2026-01-05": (1500, 0, 0, 1500), "2026-01-06": (0, 0, 500, -500)}
    assert store_totals(conn, b) == {"2026-01-06": (0, 300, 0, -300)}
    assert conn.execute(
        "SELECT store_id, day::text, adjustment_of::text FROM applications WHERE kind = 'void' AND event_id IN "
        "(SELECT event_id FROM events WHERE ref_sale = %s)", (s2,)
    ).fetchone() == (a, "2026-01-06", "2026-01-05")


@pytest.mark.parametrize("change", [
    {"amount": None},          # a return needs its amount
    {"ref_sale": None},        # and its sale
])
def test_return_without_amount_or_sale_is_invalid(change):
    bad = {k: v for k, v in {**ret(uid("r"), "s", "x", 100), **change}.items() if v is not None}
    assert post_batch([bad]).status_code == 422


def test_void_with_an_amount_is_invalid():
    assert post_batch([{**void(uid("v"), "s", "x"), "amount": 100}]).status_code == 422


# ---------- arrival-order independence ----------

def scenario_outcome(conn, events: list[dict], sale_id: str, store: str) -> tuple:
    for e in events:
        assert post_batch([e]).json()["results"][0]["status"] == "applied"
    notes = conn.execute(
        """SELECT kind, amount, note FROM applications
           WHERE event_id = ANY(%s) AND kind = 'void' ORDER BY amount""",
        ([e["event_id"] for e in events],),
    ).fetchall()
    return store_totals(conn, store), sale_flags(conn, sale_id), notes, parked_count(conn, sale_id)


def test_sale_two_returns_two_voids_all_120_orders_give_the_same_result(conn):
    outcomes = set()
    for order in itertools.permutations(range(5)):
        store, s = uid("store"), uid("s")
        events = [
            sale(s, store, 1000, DAY1),
            ret(uid("r"), store, s, 200, LATER),
            ret(uid("r"), store, s, 300, LATER),
            void(uid("v"), store, s, DAY1),
            void(uid("v"), store, s, DAY1),
        ]
        totals, flags, voids, parked = scenario_outcome(conn, [events[i] for i in order], s, store)
        outcomes.add((tuple(sorted(totals.items())), flags, tuple(voids), parked))

    assert outcomes == {(
        (("2026-01-05", (1000, 500, 1000, -500)),),
        (True, True, 500, True),                       # arrived, voided, returned, exception
        (("void", 0, "duplicate_void"), ("void", 1000, None)),
        0,
    )}


@pytest.mark.parametrize("returns, exception", [
    ([300], False),              # an ordinary partial return
    ([600, 400], False),         # refunds exactly the sale
    ([600, 500], True),          # refunds above the sale amount
])
def test_over_refund_flag_is_the_same_in_every_order(conn, returns, exception):
    results = set()
    for order in itertools.permutations(range(len(returns) + 1)):
        store, s = uid("store"), uid("s")
        events = [sale(s, store, 1000)] + [ret(uid("r"), store, s, amt) for amt in returns]
        totals, flags, _, _ = scenario_outcome(conn, [events[i] for i in order], s, store)
        results.add((tuple(totals.items()), flags))
    assert results == {(
        (("2026-01-05", (1000, sum(returns), 0, 1000 - sum(returns))),),
        (True, False, sum(returns), exception),
    )}


# ---------- cross-store race ----------

def test_cross_store_sale_and_return_racing_leave_nothing_parked(conn):
    """A sale at store A and its return at store B are sent at the same moment,
    100 times, through both replicas. Every return must end up applied."""
    a, b = uid("storeA"), uid("storeB")
    sale_ids = []
    for _ in range(10):
        batches = []
        for _ in range(10):
            s = uid("s")
            sale_ids.append(s)
            batches += [[sale(s, a, 1000)], [ret(uid("r"), b, s, 100)]]
        assert all(r.status_code == 200 for r in run_concurrently(batches))

    assert stuck(conn, sale_ids) == 0
    assert conn.execute("SELECT count(*) FROM parked WHERE ref_sale = ANY(%s)", (sale_ids,)).fetchone() == (0,)
    assert store_totals(conn, a) == {"2026-01-05": (100_000, 0, 0, 100_000)}
    assert store_totals(conn, b) == {"2026-01-05": (0, 10_000, 0, -10_000)}


def race_in_process(conn, monkeypatch, pairs: int) -> list[str]:
    """Run sale/return pairs at two stores concurrently, in-process, with a slow commit
    so both transactions are open at the same time. The sale_keys rows already exist
    (as when an earlier event referenced the sale), so inserting them cannot serialise
    the two transactions; only the row lock can. Each pair uses its own two stores, so
    store locks do not queue the pairs behind each other."""
    real_post = booking.post

    def slow_post(*args):
        time.sleep(0.2)
        real_post(*args)

    monkeypatch.setattr(booking, "post", slow_post)
    sale_ids = []
    for _ in range(pairs // 5):
        calls = []
        for _ in range(5):
            s, a, b = uid("s"), uid("storeA"), uid("storeB")
            sale_ids.append(s)
            conn.execute("INSERT INTO sale_keys (sale_id) VALUES (%s)", (s,))
            calls.append(lambda s=s, a=a: ingest.ingest_batch([Event(**sale(s, a, 1000))]))
            calls.append(lambda s=s, b=b: ingest.ingest_batch([Event(**ret(uid("r"), b, s, 100))]))
        run_together(calls)
    return sale_ids


def test_race_with_sale_keys_lock_leaves_nothing_stuck(conn, app_pool, monkeypatch):
    sale_ids = race_in_process(conn, monkeypatch, pairs=20)
    assert stuck(conn, sale_ids) == 0


def test_race_without_sale_keys_lock_leaves_returns_stuck(conn, app_pool, monkeypatch):
    """Proves the lock matters: remove only the sale_keys row lock and the same race
    strands returns in `parked` even though their sale has arrived."""
    monkeypatch.setattr(locks, "_lock_sale_keys", lambda c, ids: None)
    sale_ids = race_in_process(conn, monkeypatch, pairs=20)
    assert stuck(conn, sale_ids) > 0
