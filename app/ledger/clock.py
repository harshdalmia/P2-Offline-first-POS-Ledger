"""The ledger's notion of "now".

real: the server's UTC clock.
test: a single row in the database (test_clock), so both replicas share one time and
      the harness can move it forward. Read inside the caller's transaction, so one
      transaction sees one time.
"""
from datetime import datetime, timezone

import psycopg

from .config import settings


def now(conn: psycopg.Connection) -> datetime:
    if settings.clock_mode == "test":
        return conn.execute("SELECT now FROM test_clock").fetchone()[0]
    return datetime.now(timezone.utc)


def set_test_now(conn: psycopg.Connection, when: datetime) -> None:
    assert settings.clock_mode == "test", "the clock can only be set in test mode"
    conn.execute("UPDATE test_clock SET now = %s", (when,))
