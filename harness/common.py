"""Shared harness helpers. The harness never imports app code: it talks to the ledger
over HTTP (through nginx), drives containers with `docker compose`, and reads the
database directly only to inspect state."""
import os
import subprocess
import time
from datetime import date, datetime, timedelta, timezone

import httpx

BASE_URL = os.environ.get("HARNESS_URL", "http://127.0.0.1:18080")
DB_URL = os.environ.get("HARNESS_DB", "postgresql://ledger:ledger@127.0.0.1:55432/ledger")
H = int(os.environ.get("GC_OVERSPEND_LIMIT_H", 2500))
LEASE_STORES = int(os.environ.get("GC_LEASE_STORES", 3))

# The harness's own business-day rule (all stores on IST, day closes at 02:00).
IST = timezone(timedelta(hours=5, minutes=30))
CUTOFF = timedelta(hours=2)

http = httpx.Client(base_url=BASE_URL, timeout=60,
                    limits=httpx.Limits(max_connections=64, max_keepalive_connections=64))


def bday(t: datetime) -> date:
    return (t.astimezone(IST) - CUTOFF).date()


def iso(t: datetime) -> str:
    return t.isoformat()


def set_clock(t: datetime) -> None:
    r = http.post("/test/clock", json={"now": iso(t)})
    r.raise_for_status()


def post_until_acked(events: list[dict]) -> dict:
    """Upload one batch like a terminal: keep it and retry until acknowledged.
    Safe because ingest is idempotent by event_id."""
    for attempt in range(200):
        try:
            r = http.post("/batches", json={"events": events})
            if r.status_code == 200:
                return r.json()
            if r.status_code not in (502, 503, 504):
                raise RuntimeError(f"batch rejected: {r.status_code} {r.text[:300]}")
        except httpx.TransportError:
            pass                                  # replica died mid-request: no ack, retry
        time.sleep(min(0.05 * (attempt + 1), 1.0))
    raise RuntimeError("batch never acknowledged")


def compose(*args: str, check: bool = True) -> str:
    out = subprocess.run(["docker", "compose", *args], capture_output=True, text=True, check=check)
    return out.stdout


def wait_healthy(timeout: float = 90) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if all(httpx.get(f"http://127.0.0.1:{p}/health", timeout=2).status_code == 200 for p in (18081, 18082)):
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("replicas did not become healthy")


def totals_line(row: dict) -> str:
    """The ledger's documented SHA-256 line format for one totals row."""
    return "|".join(str(row[k]) for k in
                    ("store_id", "day", "sales", "returns", "voids", "net_sales", "adjustments", "giftcard_tender"))
