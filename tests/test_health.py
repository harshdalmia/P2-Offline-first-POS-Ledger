"""Step 0: the stack is up, every replica checks the database, and nginx spreads traffic."""
from conftest import BASE_URL, http


def test_health_through_nginx_reports_db_ok():
    r = http.get(f"{BASE_URL}/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["db"] == "ok"
    assert body["replica"] in {"app1", "app2"}


def test_both_replicas_receive_traffic():
    seen = set()
    for _ in range(20):
        r = http.get(f"{BASE_URL}/health")
        assert r.status_code == 200
        seen.add(r.json()["replica"])
    assert seen == {"app1", "app2"}
