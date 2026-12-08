"""Tests run against the stack started by `docker compose up`.

Tests never reset the database (the event log is append-only, even against
TRUNCATE). Each test uses its own unique IDs instead, so tests are independent
and can run against a database that already holds data.
"""
import os
import uuid

import psycopg
import pytest

BASE_URL = os.environ.get("LEDGER_URL", "http://localhost:18080")
DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://ledger:ledger@localhost:55432/ledger"
)


def uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


@pytest.fixture
def conn():
    """A plain autocommit connection for setting up and inspecting state."""
    with psycopg.connect(DATABASE_URL, autocommit=True) as c:
        yield c
