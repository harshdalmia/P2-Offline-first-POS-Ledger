"""Connection pool. Step 1 adds per-connection timeouts and the transaction helper."""
from psycopg_pool import ConnectionPool

from .config import settings

pool = ConnectionPool(
    settings.database_url,
    min_size=1,
    max_size=10,
    open=False,
    timeout=5,  # seconds to wait for a free connection
)


def ping() -> None:
    with pool.connection() as conn:
        conn.execute("SELECT 1")
