"""Tests run against the stack started with the shared test clock:

    CLOCK_MODE=test docker compose up -d --build --wait

Tests never reset the database (the event log is append-only, even against
TRUNCATE). Each test uses its own unique IDs instead, so tests are independent
and can run against a database that already holds data.
"""
import os
import threading
import time
import uuid

import httpx
import psycopg
import pytest

BASE_URL = os.environ.get("LEDGER_URL", "http://127.0.0.1:18080")
DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://ledger:ledger@127.0.0.1:55432/ledger"
)
# In-process tests import the app package; point it at the same database and clock.
os.environ.setdefault("DATABASE_URL", DATABASE_URL)
os.environ.setdefault("CLOCK_MODE", "test")

# Every test starts at this time: Monday 2026-01-05, 23:00 IST (business day 2026-01-05).
BASE_TIME = "2026-01-05T23:00:00+05:30"


# One shared client: creating an httpx client per request costs ~1 s on Windows
# (it builds a new SSL context). httpx.Client is safe to share between threads.
http = httpx.Client(timeout=30)


@pytest.fixture(scope="session", autouse=True)
def stack_in_test_mode():
    health = http.get(f"{BASE_URL}/health").json()
    if health.get("clock") != "test":
        pytest.exit("Start the stack with CLOCK_MODE=test (see README: How to test).", returncode=2)


@pytest.fixture(autouse=True)
def base_clock():
    set_clock(BASE_TIME)


def set_clock(iso: str) -> None:
    r = http.post(f"{BASE_URL}/test/clock", json={"now": iso})
    assert r.status_code == 200, r.text


def wait_until(check, timeout: float = 10.0) -> None:
    """Poll until check() is truthy; the background jobs run every second."""
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        time.sleep(0.2)


def uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def sale(event_id: str, store_id: str, amount: int, occurred_at: str = "2026-01-05T12:00:00+05:30") -> dict:
    return {"event_id": event_id, "type": "sale", "store_id": store_id, "terminal_id": "t1",
            "occurred_at": occurred_at, "amount": amount}


def ret(event_id: str, store_id: str, ref_sale: str, amount: int,
        occurred_at: str = "2026-01-05T12:30:00+05:30") -> dict:
    return {"event_id": event_id, "type": "return", "store_id": store_id, "terminal_id": "t1",
            "occurred_at": occurred_at, "amount": amount, "ref_sale": ref_sale}


def void(event_id: str, store_id: str, ref_sale: str, occurred_at: str = "2026-01-05T12:10:00+05:30") -> dict:
    return {"event_id": event_id, "type": "void", "store_id": store_id, "terminal_id": "t1",
            "occurred_at": occurred_at, "ref_sale": ref_sale}


def post_batch(events: list[dict], client: httpx.Client | None = None) -> httpx.Response:
    return (client or http).post(f"{BASE_URL}/batches", json={"events": events}, timeout=30)


def store_totals(conn, store_id: str) -> dict:
    """{day_iso: (sales, returns, voids, net_sales)} for one store."""
    rows = conn.execute(
        "SELECT day, sales, returns, voids, net_sales FROM totals WHERE store_id = %s", (store_id,)
    ).fetchall()
    return {d.isoformat(): tuple(rest) for d, *rest in rows}


@pytest.fixture
def conn():
    """A plain autocommit connection for setting up and inspecting state."""
    with psycopg.connect(DATABASE_URL, autocommit=True) as c:
        yield c


def run_concurrently(batches: list[list[dict]]) -> list[httpx.Response]:
    """Post every batch at the same moment, one thread each, through nginx."""
    return run_together([lambda b=b: post_batch(b) for b in batches])


def run_together(calls: list) -> list:
    """Run every call in its own thread, all released at the same moment. Returns results in order."""
    barrier = threading.Barrier(len(calls))
    results: list = [None] * len(calls)
    errors: list = []

    def worker(i: int) -> None:
        barrier.wait()
        try:
            results[i] = calls[i]()
        except Exception as exc:  # surfaced to the test below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(len(calls))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise errors[0]
    return results


@pytest.fixture(scope="session")
def app_pool():
    """The app's own connection pool, for tests that call app code in-process."""
    from ledger import db
    db.pool.open(wait=True)
    yield db.pool
    db.pool.close()
