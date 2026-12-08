"""Step 8: crash and stall safety. These tests kill, freeze and restart containers.

To catch a replica inside its transaction every time, the test holds a row lock on
the store's totals row. The replica's batch then blocks at the totals upsert: after
it has written events, applications and parked rows, before it can commit.
"""
import subprocess
import threading
import time

import httpx
import psycopg
import pytest

from conftest import BASE_URL, DATABASE_URL, http, post_batch, sale, uid, wait_until

pytestmark = pytest.mark.chaos

REPLICA_URL = {"app1": "http://127.0.0.1:18081", "app2": "http://127.0.0.1:18082"}


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def healthy(replica: str) -> bool:
    try:
        return httpx.get(f"{REPLICA_URL[replica]}/health", timeout=2).status_code == 200
    except httpx.HTTPError:
        return False


def post_to(replica: str, events: list[dict], timeout: float = 60) -> httpx.Response:
    return httpx.post(f"{REPLICA_URL[replica]}/batches", json={"events": events}, timeout=timeout)


def blocked_backend(conn, replica: str) -> bool:
    """Is a backend of this replica waiting for a lock (i.e. inside its batch transaction)?"""
    return conn.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE application_name = %s AND wait_event_type = 'Lock'",
        (replica,),
    ).fetchone()[0] > 0


def in_log(conn, event_ids: list[str]) -> int:
    return conn.execute("SELECT count(*) FROM events WHERE event_id = ANY(%s)", (event_ids,)).fetchone()[0]


def net(conn, store: str) -> int:
    return conn.execute("SELECT net_sales FROM totals WHERE store_id = %s", (store,)).fetchone()[0]


def send_in_background(replica: str, events: list[dict]) -> dict:
    """Post a batch to one replica from a thread; the outcome lands in the returned dict."""
    outcome: dict = {}

    def run():
        try:
            outcome["status"] = post_to(replica, events).status_code
        except httpx.HTTPError as exc:          # the replica died: no acknowledgement
            outcome["error"] = type(exc).__name__

    outcome["thread"] = threading.Thread(target=run)
    outcome["thread"].start()
    return outcome


def primed_store(conn) -> str:
    store = uid("store")
    assert post_batch([sale(uid("s"), store, 1000)]).status_code == 200
    return store


@pytest.fixture
def restore_stack():
    """Whatever a test does to the containers, leave the stack healthy for the next test."""
    yield
    subprocess.run(["docker", "compose", "kill", "-s", "SIGCONT", "app1", "app2"], capture_output=True)
    compose("start", "postgres", "app1", "app2")
    wait_until(lambda: healthy("app1") and healthy("app2"), timeout=60)


def test_kill_9_mid_batch_applies_nothing_and_the_retry_applies_once(conn, restore_stack):
    store = primed_store(conn)
    batch = [sale(uid("s"), store, 7) for _ in range(100)]
    ids = [e["event_id"] for e in batch]

    with psycopg.connect(DATABASE_URL) as blocker:
        blocker.execute("SELECT 1 FROM totals WHERE store_id = %s FOR UPDATE", (store,))
        outcome = send_in_background("app1", batch)
        wait_until(lambda: blocked_backend(conn, "app1"))          # app1 is mid-transaction
        compose("kill", "-s", "SIGKILL", "app1")
        outcome["thread"].join()
    # The batch was never acknowledged, and nothing of it was committed.
    assert "status" not in outcome, outcome
    wait_until(lambda: conn.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'app1'").fetchone()[0] == 0)
    assert in_log(conn, ids) == 0
    assert net(conn, store) == 1000

    # The terminal retries (through nginx) once app1 is back: applied once, then duplicates.
    compose("start", "app1")
    wait_until(lambda: healthy("app1"), timeout=60)
    first = post_batch(batch).json()["results"]
    again = post_batch(batch).json()["results"]
    assert {r["status"] for r in first} == {"applied"}
    assert {r["status"] for r in again} == {"duplicate"}
    assert in_log(conn, ids) == 100 and net(conn, store) == 1700


def test_frozen_replica_holding_locks_is_cut_off_after_the_idle_timeout(conn, restore_stack):
    """app1 is frozen (SIGSTOP) inside its transaction while holding the store's lock.
    Other stores carry on at once; the same store waits until Postgres ends the frozen
    transaction (idle_in_transaction_session_timeout, 10 s) and then carries on. The
    frozen batch is rolled back and its late reply is never a success."""
    store, other = primed_store(conn), primed_store(conn)
    frozen = [sale(uid("s"), store, 5) for _ in range(50)]

    with psycopg.connect(DATABASE_URL) as blocker:
        blocker.execute("SELECT 1 FROM totals WHERE store_id = %s FOR UPDATE", (store,))
        outcome = send_in_background("app1", frozen)
        wait_until(lambda: blocked_backend(conn, "app1"))
        compose("kill", "-s", "SIGSTOP", "app1")
    frozen_at = time.monotonic()
    # The blocker is gone: app1's backend finishes its statement and then sits idle in
    # its transaction, holding the store lock, waiting for a client that is frozen.

    assert post_to("app2", [sale(uid("s"), other, 1)]).status_code == 200    # other stores: unaffected

    same_store = [sale(uid("s"), store, 3)]
    statuses = []
    while (code := post_to("app2", same_store).status_code) != 200:
        statuses.append(code)
        assert time.monotonic() - frozen_at < 20, statuses
    waited = time.monotonic() - frozen_at
    assert set(statuses) <= {503} and 8 < waited < 20               # lock timeouts, until the 10 s cut-off

    compose("kill", "-s", "SIGCONT", "app1")
    outcome["thread"].join()
    assert outcome.get("status") != 200, outcome                    # never acknowledged
    assert in_log(conn, [e["event_id"] for e in frozen]) == 0       # rolled back
    assert net(conn, store) == 1003
    wait_until(lambda: healthy("app1"))


def test_database_outage_gives_503_and_replicas_recover(conn, restore_stack):
    compose("stop", "postgres")
    try:
        for replica in ("app1", "app2"):
            assert httpx.get(f"{REPLICA_URL[replica]}/health", timeout=10).status_code == 503
        r = httpx.post(f"{BASE_URL}/batches", json={"events": [sale(uid("s"), uid("store"), 1)]}, timeout=30)
        assert r.status_code == 503 and r.headers["retry-after"] == "1"
    finally:
        compose("start", "postgres")
    wait_until(lambda: healthy("app1") and healthy("app2"), timeout=60)
    store = uid("store")
    for replica in ("app1", "app2"):
        assert post_to(replica, [sale(uid("s"), store, 10)]).status_code == 200
    assert http.get(f"{BASE_URL}/totals", params={"store_id": store}).json()["totals"][0]["net_sales"] == 20
