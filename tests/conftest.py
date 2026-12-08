"""Tests run against the stack started by `docker compose up`."""
import os

BASE_URL = os.environ.get("LEDGER_URL", "http://localhost:18080")
DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://ledger:ledger@localhost:55432/ledger"
)
