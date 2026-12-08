"""The one lock order. Every transaction that writes ledger state takes its locks here.

Order (each class sorted, classes always in this sequence):
  1. rebuild lock: shared for normal work, exclusive for a full rebuild
  2. sale_keys rows, one per sale ID, upserted and locked sorted by sale_id
  3. store advisory locks, sorted by lock key
  4. gift-card rows, sorted by card_id
  5. loyalty account rows, sorted by account_id

A transaction may skip levels, but never goes back to an earlier one.

Because every transaction acquires locks in the same global order, no two
transactions can wait on each other in a cycle, so deadlocks cannot form.

Advisory locks are transaction-scoped (pg_advisory_xact_lock*): they are released on
commit or rollback, including when Postgres ends a killed or idle session.
"""
from collections.abc import Callable
from dataclasses import dataclass, field

import psycopg

# Two-key advisory lock namespaces (first key).
REBUILD_NS = 1
STORE_NS = 2


@dataclass
class Scope:
    """What a write touches below the sale_keys level."""
    stores: set[str] = field(default_factory=set)
    cards: set[str] = field(default_factory=set)
    accounts: set[str] = field(default_factory=set)


def acquire(
    conn: psycopg.Connection,
    sale_ids: set[str],
    scope_for: Callable[[psycopg.Connection], Scope],
) -> None:
    """Take every lock a write needs, in the fixed order.

    `scope_for` is called once the sale_keys rows are locked, because what a batch
    touches depends on them (the store of a parked return that a sale releases, the
    sale's store for a void, the cards to restore when a sale is voided). While those
    rows are locked, no other transaction can park, release or void anything for
    these sales, so the answer cannot change under us.
    """
    conn.execute("SELECT pg_advisory_xact_lock_shared(%s, 0)", (REBUILD_NS,))
    sorted_ids = sorted(sale_ids)
    _ensure_sale_keys(conn, sorted_ids)
    _lock_sale_keys(conn, sorted_ids)
    scope = scope_for(conn)
    _lock_stores(conn, scope.stores)
    _lock_rows(conn, "cards", "card_id", sorted(scope.cards))
    _lock_rows(conn, "loyalty_accounts", "account_id", sorted(scope.accounts))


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


def _lock_rows(conn: psycopg.Connection, table: str, key: str, ids: list[str]) -> None:
    """Card and loyalty-account rows: create missing rows in sorted order, then lock them
    sorted (the same pattern as sale_keys). `table` and `key` are fixed names, never input."""
    if ids:
        conn.execute(
            f"""INSERT INTO {table} ({key})
                SELECT k FROM unnest(%s::text[]) AS k ORDER BY k
                ON CONFLICT ({key}) DO NOTHING""",
            (ids,),
        )
        conn.execute(f"SELECT {key} FROM {table} WHERE {key} = ANY(%s) ORDER BY {key} FOR UPDATE", (ids,))
