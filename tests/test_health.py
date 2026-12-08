"""Step 0: the stack is up, every replica checks the database, and nginx spreads traffic."""
import httpx

from conftest import BASE_URL


def test_health_through_nginx_reports_db_ok():
    r = httpx.get(f"{BASE_URL}/health", timeout=5)
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["db"] == "ok"
    assert body["replica"] in {"app1", "app2"}


def test_both_replicas_receive_traffic():
    seen = set()
    with httpx.Client(timeout=5) as client:
        for _ in range(20):
            r = client.get(f"{BASE_URL}/health")
            assert r.status_code == 200
            seen.add(r.json()["replica"])
    assert seen == {"app1", "app2"}
