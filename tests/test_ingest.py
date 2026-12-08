"""Step 2: idempotent ingest of sales across both replicas."""
import random
from collections import Counter
from datetime import date, datetime

import httpx
import pytest

from conftest import post_batch, run_concurrently, sale, set_clock, store_totals, uid
from ledger.booking import business_day


def applied_count(responses: list[httpx.Response]) -> Counter:
    return Counter(
        r["event_id"] for resp in responses for r in resp.json()["results"] if r["status"] == "applied"
    )


# ---------- duplicates under concurrency ----------

def test_same_batch_sent_six_times_at_once_is_counted_once(conn):
    stores = [uid("store"), uid("store")]
    events = [sale(uid("s"), stores[i % 2], 100 + i) for i in range(50)]

    responses = run_concurrently([events] * 6)

    assert [r.status_code for r in responses] == [200] * 6
    assert {r.json()["replica"] for r in responses} == {"app1", "app2"}
    # Every event was applied by exactly one of the six requests; the rest saw duplicates.
    assert applied_count(responses) == Counter({e["event_id"]: 1 for e in events})
    for resp in responses:
        assert {r["status"] for r in resp.json()["results"]} <= {"applied", "duplicate"}
    for i, store in enumerate(stores):
        expected = sum(e["amount"] for e in events if e["store_id"] == store)
        assert store_totals(conn, store) == {"2026-01-05": (expected, 0, 0, expected)}
    ids = [e["event_id"] for e in events]
    assert conn.execute("SELECT count(*) FROM events WHERE event_id = ANY(%s)", (ids,)).fetchone() == (50,)
    assert conn.execute("SELECT count(*) FROM applications WHERE event_id = ANY(%s)", (ids,)).fetchone() == (50,)


def test_overlapping_batches_in_opposite_orders_do_not_deadlock(conn):
    """Twelve batches share the same events and stores in different orders.
    Without one sorted lock order these would deadlock; with it, all succeed."""
    stores = [uid("store") for _ in range(4)]
    events = [sale(uid("s"), stores[i % 4], 10 + i) for i in range(40)]
    rng = random.Random(7)
    batches = []
    for _ in range(12):
        b = events[:]
        rng.shuffle(b)
        batches.append(b)

    responses = run_concurrently(batches)

    assert [r.status_code for r in responses] == [200] * 12
    assert applied_count(responses) == Counter({e["event_id"]: 1 for e in events})
    for store in stores:
        expected = sum(e["amount"] for e in events if e["store_id"] == store)
        assert store_totals(conn, store)["2026-01-05"][3] == expected


# ---------- replay and conflict ----------

def test_replay_returns_duplicate_and_changes_nothing(conn):
    store = uid("store")
    events = [sale(uid("s"), store, 1250)]
    first = post_batch(events).json()["results"]
    again = post_batch(events).json()["results"]
    assert first == [{"event_id": events[0]["event_id"], "status": "applied"}]
    assert again == [{"event_id": events[0]["event_id"], "status": "duplicate"}]
    assert store_totals(conn, store) == {"2026-01-05": (1250, 0, 0, 1250)}


def test_same_id_with_different_payload_is_a_conflict_and_keeps_the_original(conn):
    store = uid("store")
    eid = uid("s")
    post_batch([sale(eid, store, 1250)])

    r = post_batch([sale(eid, store, 9999)]).json()["results"]

    assert r == [{"event_id": eid, "status": "conflict"}]
    assert conn.execute("SELECT amount FROM events WHERE event_id = %s", (eid,)).fetchone() == (1250,)
    rejected = conn.execute(
        "SELECT payload->>'amount', reason FROM rejected_events WHERE event_id = %s", (eid,)
    ).fetchall()
    assert rejected == [("9999", "conflict")]
    assert store_totals(conn, store) == {"2026-01-05": (1250, 0, 0, 1250)}
    # The original payload still replays as a plain duplicate.
    assert post_batch([sale(eid, store, 1250)]).json()["results"][0]["status"] == "duplicate"


def test_duplicates_inside_one_batch(conn):
    store = uid("store")
    a, b = uid("s"), uid("s")
    r = post_batch([sale(a, store, 100), sale(a, store, 100), sale(b, store, 200), sale(b, store, 999)])
    assert [x["status"] for x in r.json()["results"]] == ["applied", "duplicate", "applied", "conflict"]
    assert store_totals(conn, store) == {"2026-01-05": (300, 0, 0, 300)}


def test_reordered_keys_in_payload_are_still_a_duplicate(conn):
    store = uid("store")
    e = sale(uid("s"), store, 500)
    post_batch([e])
    reordered = dict(reversed(list(e.items())))
    assert post_batch([reordered]).json()["results"][0]["status"] == "duplicate"


# ---------- batch cap and validation ----------

def test_batch_of_501_is_rejected_and_nothing_is_stored(conn):
    store = uid("store")
    events = [sale(uid("s"), store, 1) for _ in range(501)]
    r = post_batch(events)
    assert r.status_code == 413
    assert store_totals(conn, store) == {}
    assert conn.execute(
        "SELECT count(*) FROM events WHERE event_id = %s", (events[0]["event_id"],)
    ).fetchone() == (0,)


def test_batch_of_500_is_accepted(conn):
    store = uid("store")
    events = [sale(uid("s"), store, 3) for _ in range(500)]
    r = post_batch(events)
    assert r.status_code == 200
    assert store_totals(conn, store) == {"2026-01-05": (1500, 0, 0, 1500)}


@pytest.mark.parametrize("change", [
    {"amount": 12.5},                              # money must be integer minor units
    {"amount": "1250"},                            # no strings either
    {"amount": 0},
    {"amount": -1},
    {"occurred_at": "2026-01-05T12:00:00"},        # no timezone
    {"type": "refund"},
    {"surprise": 1},                               # unknown field
])
def test_invalid_event_rejects_the_whole_batch(conn, change):
    store = uid("store")
    good = sale(uid("s"), store, 100)
    bad = {**sale(uid("s"), store, 100), **change}
    r = post_batch([good, bad])
    assert r.status_code == 422
    assert store_totals(conn, store) == {}


def test_empty_batch_is_rejected():
    assert post_batch([]).status_code == 422


# ---------- business day ----------

@pytest.mark.parametrize("occurred_at, expected", [
    ("2026-01-05T21:00:00+05:30", date(2026, 1, 5)),   # Monday evening
    ("2026-01-06T01:59:59+05:30", date(2026, 1, 5)),   # still Monday's business day
    ("2026-01-06T02:00:00+05:30", date(2026, 1, 6)),   # Tuesday starts at 02:00
    ("2026-01-05T20:29:59+00:00", date(2026, 1, 5)),   # 01:59:59 IST on the 6th
    ("2026-01-05T20:30:00+00:00", date(2026, 1, 6)),   # 02:00 IST on the 6th
])
def test_business_day_uses_ist_and_the_0200_cutoff(occurred_at, expected):
    assert business_day(datetime.fromisoformat(occurred_at)) == expected


def test_sales_land_on_their_business_day(conn):
    store = uid("store")
    set_clock("2026-01-06T01:45:00+05:30")
    post_batch([sale(uid("s"), store, 100, "2026-01-06T01:30:00+05:30")])
    set_clock("2026-01-06T02:45:00+05:30")
    post_batch([sale(uid("s"), store, 200, "2026-01-06T02:30:00+05:30")])
    assert store_totals(conn, store) == {
        "2026-01-05": (100, 0, 0, 100),
        "2026-01-06": (200, 0, 0, 200),
    }
