"""Step 1: the database itself protects the log and closed days, and app
connections cannot hold locks or wait for them forever."""
import time

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb

from conftest import DATABASE_URL, uid
from ledger import db
from ledger.main import app


@pytest.fixture
def scratch():
    """A connection whose writes are all rolled back at the end of the test. These tests
    insert raw rows (bypassing ingest) to attack the guards; rolling back keeps those
    rows out of the read models that the rebuild check compares."""
    with psycopg.connect(DATABASE_URL) as c:
        with c.transaction(force_rollback=True):
            yield c


def fails(conn, error, match: str, statement: str, params=()) -> None:
    """Run a statement that must fail, inside a savepoint so the test can continue."""
    with pytest.raises(error, match=match):
        with conn.transaction():
            conn.execute(statement, params)


def insert_event(conn, event_id: str, store_id: str = "store-1") -> None:
    conn.execute(
        """INSERT INTO events (event_id, type, source, store_id, occurred_at, received_at,
                               amount, payload, payload_hash)
           VALUES (%s, 'sale', 'terminal', %s, now(), now(), 1250, %s, 'h')""",
        (event_id, store_id, Jsonb({"event_id": event_id})),
    )


def insert_application(conn, event_id: str) -> None:
    conn.execute(
        """INSERT INTO applications (event_id, store_id, day, kind, amount, applied_at)
           VALUES (%s, 'store-1', current_date, 'sale', 1250, now())""",
        (event_id,),
    )


# ---------- append-only log ----------

@pytest.mark.parametrize("statement", [
    "UPDATE events SET amount = 1 WHERE event_id = %s",
    "DELETE FROM events WHERE event_id = %s",
])
def test_events_reject_update_and_delete(scratch, statement):
    eid = uid("e")
    insert_event(scratch, eid)
    fails(scratch, psycopg.errors.RestrictViolation, "append-only", statement, (eid,))
    row = scratch.execute("SELECT amount FROM events WHERE event_id = %s", (eid,)).fetchone()
    assert row == (1250,)


@pytest.mark.parametrize("statement", [
    "UPDATE applications SET amount = 1 WHERE event_id = %s",
    "DELETE FROM applications WHERE event_id = %s",
])
def test_applications_reject_update_and_delete(scratch, statement):
    eid = uid("e")
    insert_event(scratch, eid)
    insert_application(scratch, eid)
    fails(scratch, psycopg.errors.RestrictViolation, "append-only", statement, (eid,))


@pytest.mark.parametrize("table", ["events", "applications"])
def test_log_rejects_truncate(scratch, table):
    fails(scratch, psycopg.errors.RestrictViolation, "append-only", f"TRUNCATE {table} CASCADE")


# ---------- closed-day guard ----------

def make_closed_day(conn, total: int) -> str:
    store = uid("store")
    conn.execute("INSERT INTO totals (store_id, day, sales) VALUES (%s, '2026-01-05', %s)",
                 (store, total))
    conn.execute(
        """INSERT INTO store_days (store_id, day, status, closed_total, closed_at)
           VALUES (%s, '2026-01-05', 'closed', %s, now())""",
        (store, total),
    )
    return store


def net_sales(conn, store: str) -> int:
    return conn.execute(
        "SELECT net_sales FROM totals WHERE store_id = %s AND day = '2026-01-05'", (store,)
    ).fetchone()[0]


@pytest.mark.parametrize("statement", [
    "UPDATE totals SET sales = sales + 450 WHERE store_id = %s",
    "UPDATE totals SET returns = returns + 1 WHERE store_id = %s",
    "UPDATE totals SET voids = voids + 1 WHERE store_id = %s",
])
def test_closed_day_net_sales_cannot_change(scratch, statement):
    store = make_closed_day(scratch, 1000)
    fails(scratch, psycopg.errors.RestrictViolation, "is closed", statement, (store,))
    assert net_sales(scratch, store) == 1000


def test_closed_day_cannot_be_reinserted_with_a_different_total(scratch):
    store = make_closed_day(scratch, 1000)
    with pytest.raises(psycopg.errors.RestrictViolation, match="is closed"):
        with scratch.transaction():
            scratch.execute("DELETE FROM totals WHERE store_id = %s", (store,))
            scratch.execute(
                "INSERT INTO totals (store_id, day, sales) VALUES (%s, '2026-01-05', 999)",
                (store,),
            )
    assert net_sales(scratch, store) == 1000


def test_rebuild_may_delete_and_refill_a_closed_day_with_the_same_total(scratch):
    store = make_closed_day(scratch, 1000)
    with scratch.transaction():
        scratch.execute("DELETE FROM totals WHERE store_id = %s", (store,))
        scratch.execute(
            "INSERT INTO totals (store_id, day, sales, returns) VALUES (%s, '2026-01-05', 1200, 200)",
            (store,),
        )
    assert net_sales(scratch, store) == 1000


def test_tender_on_closed_day_is_not_part_of_the_frozen_total(scratch):
    store = make_closed_day(scratch, 1000)
    scratch.execute("UPDATE totals SET giftcard_tender = 300 WHERE store_id = %s", (store,))
    assert net_sales(scratch, store) == 1000


@pytest.mark.parametrize("statement", [
    "UPDATE store_days SET status = 'open', closed_total = NULL, closed_at = NULL WHERE store_id = %s",
    "UPDATE store_days SET closed_total = 5 WHERE store_id = %s",
    "DELETE FROM store_days WHERE store_id = %s",
])
def test_closed_store_day_cannot_be_reopened_or_changed(scratch, statement):
    store = make_closed_day(scratch, 1000)
    fails(scratch, psycopg.errors.RestrictViolation, "is closed", statement, (store,))


def test_net_sales_is_always_sales_minus_returns_minus_voids(scratch):
    store = uid("store")
    scratch.execute(
        "INSERT INTO totals (store_id, day, sales, returns, voids) VALUES (%s, '2026-01-05', 1000, 300, 200)",
        (store,),
    )
    assert net_sales(scratch, store) == 500
    fails(scratch, psycopg.errors.GeneratedAlways, "", "UPDATE totals SET net_sales = 1 WHERE store_id = %s", (store,))


# ---------- connection timeouts ----------

def test_app_connections_carry_the_three_timeouts(app_pool):
    with db.transaction() as c:
        got = {
            name: c.execute(f"SHOW {name}").fetchone()[0]
            for name in ("idle_in_transaction_session_timeout", "statement_timeout", "lock_timeout")
        }
    assert got == {
        "idle_in_transaction_session_timeout": "10s",
        "statement_timeout": "5s",
        "lock_timeout": "3s",
    }


def test_lock_wait_gives_up_after_lock_timeout(app_pool, conn):
    key = uid("sale")
    conn.execute("INSERT INTO sale_keys (sale_id) VALUES (%s)", (key,))
    with psycopg.connect(DATABASE_URL) as holder:  # holds the row lock, no timeouts
        holder.execute("SELECT 1 FROM sale_keys WHERE sale_id = %s FOR UPDATE", (key,))
        start = time.monotonic()
        with pytest.raises(psycopg.errors.LockNotAvailable):
            with db.transaction() as c:
                c.execute("SELECT 1 FROM sale_keys WHERE sale_id = %s FOR UPDATE", (key,))
        waited = time.monotonic() - start
    assert 2.5 < waited < 5


def test_lock_timeout_becomes_503_with_retry_after():
    def boom():
        raise psycopg.errors.LockNotAvailable("canceling statement due to lock timeout")

    app.add_api_route("/_test/lock-timeout", boom)
    r = TestClient(app).get("/_test/lock-timeout")
    assert r.status_code == 503
    assert r.json()["error"] == "lock_timeout"
    assert r.headers["retry-after"] == "1"


def test_idle_transaction_is_killed_and_its_locks_released(conn):
    """A frozen replica that holds a lock mid-transaction loses it after 10 s."""
    key = uid("sale")
    conn.execute("INSERT INTO sale_keys (sale_id) VALUES (%s)", (key,))
    frozen = psycopg.connect(DATABASE_URL, options=db.CONNECTION_OPTIONS)
    frozen.execute("SELECT 1 FROM sale_keys WHERE sale_id = %s FOR UPDATE", (key,))
    frozen.execute("UPDATE sale_keys SET arrived = true WHERE sale_id = %s", (key,))
    time.sleep(11)  # the "replica" stays idle inside its transaction

    # The lock is free again and the uncommitted write was rolled back.
    with conn.transaction():
        conn.execute("SET LOCAL lock_timeout = '1s'")
        row = conn.execute(
            "SELECT arrived FROM sale_keys WHERE sale_id = %s FOR UPDATE", (key,)
        ).fetchone()
    assert row == (False,)
    with pytest.raises(psycopg.OperationalError):
        frozen.execute("SELECT 1")
    frozen.close()
