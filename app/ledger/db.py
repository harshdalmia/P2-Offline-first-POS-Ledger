"""Connection pool with per-connection safety timeouts, and the transaction helper.

Every app connection carries three server-side timeouts:
- idle_in_transaction_session_timeout: a frozen or killed replica cannot hold locks
  for longer than this; Postgres ends its session and rolls the transaction back.
- statement_timeout: no single statement runs forever.
- lock_timeout: a request waits this long for a lock, then fails with 503 and the
  terminal retries.
"""
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg_pool import ConnectionPool

from .config import settings

CONNECTION_OPTIONS = (
    f"-c idle_in_transaction_session_timeout={settings.idle_in_tx_timeout_ms}"
    f" -c statement_timeout={settings.statement_timeout_ms}"
    f" -c lock_timeout={settings.lock_timeout_ms}"
)

pool = ConnectionPool(
    settings.database_url,
    # application_name shows in pg_stat_activity which replica owns each backend.
    kwargs={"options": CONNECTION_OPTIONS, "application_name": settings.replica_id},
    min_size=1,
    max_size=10,
    open=False,
    timeout=5,  # seconds to wait for a free connection; then the request gets 503
    # Test each connection before lending it, so a connection broken by a database
    # restart or an idle-transaction kill is replaced instead of failing a request.
    check=ConnectionPool.check_connection,
)


@contextmanager
def transaction() -> Iterator[psycopg.Connection]:
    """One READ COMMITTED transaction: commits on success, rolls back on any exception."""
    with pool.connection() as conn:
        with conn.transaction():
            yield conn


def ping() -> None:
    with pool.connection() as conn:
        conn.execute("SELECT 1")
