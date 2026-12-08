"""The one lock order. Every transaction that writes ledger state takes its locks here.

Order (each class sorted, classes always in this sequence):
  1. rebuild lock: shared for normal work, exclusive for a full rebuild
  2. sale_keys rows, one per sale ID, upserted and locked sorted by sale_id
  3. store advisory locks, sorted by lock key
  4. loyalty account rows, sorted (added with loyalty)

Because every transaction acquires locks in the same global order, no two
transactions can wait on each other in a cycle, so deadlocks cannot form.

Advisory locks are transaction-scoped (pg_advisory_xact_lock*): they are released on
commit or rollback, including when Postgres ends a killed or idle session.
"""
from collections.abc import Callable

import psycopg

# Two-key advisory lock namespaces (first key).
REBUILD_NS = 1
STORE_NS = 2


def acquire(
    conn: psycopg.Connection,
    sale_ids: set[str],
    stores_for: Callable[[psycopg.Connection], set[str]],
) -> None:
    """Take every lock a write needs, in the fixed order.

    `stores_for` is called once the sale_keys rows are locked, because which stores a
    batch touches depends on them (the store of a parked return that a sale releases,
    the sale's store for a void). While those rows are locked, no other transaction can
    park or release anything for these sales, so the answer cannot change under us.
    """
    conn.execute("SELECT pg_advisory_xact_lock_shared(%s, 0)", (REBUILD_NS,))
    sorted_ids = sorted(sale_ids)
    _ensure_sale_keys(conn, sorted_ids)
    _lock_sale_keys(conn, sorted_ids)
    _lock_stores(conn, stores_for(conn))


def lock_rebuild_exclusive(conn: psycopg.Connection) -> None:
    """Lock 1 in exclusive mode: waits for in-flight writes to commit and holds new ones
    back until the rebuild commits. Takes no other lock, so it cannot deadlock."""
    conn.execute("SELECT pg_advisory_xact_lock(%s, 0)", (REBUILD_NS,))


def _ensure_sale_keys(conn: psycopg.Connection, sale_ids: list[str]) -> None:
    if sale_ids:
        conn.execute(
            """INSERT INTO sale_keys (sale_id)
               SELECT s FROM unnest(%s::text[]) AS s ORDER BY s
               ON CONFLICT (sale_id) DO NOTHING""",
            (sale_ids,),
        )


def _lock_sale_keys(conn: psycopg.Connection, sale_ids: list[str]) -> None:
    # The Sort runs below the row-locking step, so rows are locked in sale_id order.
    if sale_ids:
        conn.execute(
            "SELECT sale_id FROM sale_keys WHERE sale_id = ANY(%s) ORDER BY sale_id FOR UPDATE",
            (sale_ids,),
        )


def _lock_stores(conn: psycopg.Connection, store_ids: set[str]) -> None:
    if not store_ids:
        return
    # Sort by the lock key itself, not the store name: two stores can share a hash,
    # and only an order over the keys actually locked is deadlock-free.
    keys = [
        k for (k,) in conn.execute(
            "SELECT DISTINCT hashtext(s) AS k FROM unnest(%s::text[]) AS s ORDER BY k",
            (sorted(store_ids),),
        )
    ]
    for key in keys:
        conn.execute("SELECT pg_advisory_xact_lock(%s, %s)", (STORE_NS, key))
