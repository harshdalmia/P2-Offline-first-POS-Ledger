"""Loyalty points: offline earns and burns from terminals, exact online burns.

Convergence: an account's balance is the sum of its entries. Addition does not care
about order, and each event adds exactly one entry (keyed by its event_id), so every
arrival order, with any number of duplicates, reaches the same balance.

Negative-balance policy:
- Offline burns are always accepted: the customer already has the reward. Burns at
  two offline stores can therefore take a balance below zero.
- The account is then in debt: loyalty_accounts.debt = GREATEST(-balance, 0), a
  generated column. It is computed from the final balance only, never from an
  intermediate state, so the flag does not depend on arrival order.
- Later earns pay the debt off first (they simply add to the balance).
- Online burns are refused while the balance is below the amount (conditional update),
  so the debt can never be made worse online.
"""
import uuid

import psycopg
from psycopg.rows import dict_row

from . import clock, db, events, locks
from .errors import Rejected
from .events import Event


def book_offline(conn: psycopg.Connection, new: list[Event]) -> None:
    """Apply new earn/burn events from terminals. Account rows are already locked."""
    if not new:
        return
    added = conn.execute(
        """INSERT INTO loyalty_entries (entry_id, account_id, points)
           SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[])
           ON CONFLICT (entry_id) DO NOTHING
           RETURNING account_id, points""",
        (
            [e.event_id for e in new],
            [e.account_id for e in new],
            [e.points if e.type == "loyalty_earn" else -e.points for e in new],
        ),
    ).fetchall()
    deltas: dict[str, int] = {}
    for account_id, points in added:
        deltas[account_id] = deltas.get(account_id, 0) + points
    accounts = sorted(deltas)
    conn.execute(
        """UPDATE loyalty_accounts a SET balance = a.balance + d.delta
           FROM unnest(%s::text[], %s::bigint[]) AS d(account_id, delta)
           WHERE a.account_id = d.account_id""",
        (accounts, [deltas[a] for a in accounts]),
    )


def burn_online(account_id: str, store_id: str, points: int) -> dict:
    """Exact online burn: succeeds only if the balance covers it."""
    with db.transaction() as conn:
        locks.acquire(conn, set(), lambda c: locks.Scope())    # rebuild lock; the update takes the row
        row = conn.execute(
            """UPDATE loyalty_accounts SET balance = balance - %(p)s
               WHERE account_id = %(a)s AND balance >= %(p)s
               RETURNING balance""",
            {"p": points, "a": account_id},
        ).fetchone()
        if row is None:
            known = conn.execute("SELECT 1 FROM loyalty_accounts WHERE account_id = %s", (account_id,)).fetchone()
            raise Rejected(409 if known else 404, "declined" if known else "unknown_account")
        now = clock.now(conn)
        event_id = f"online:{uuid.uuid4().hex}"
        events.insert(conn, [Event(event_id=event_id, type="loyalty_burn", store_id=store_id,
                                   occurred_at=now, account_id=account_id, points=points)], now, "online")
        conn.execute(
            "INSERT INTO loyalty_entries (entry_id, account_id, points) VALUES (%s, %s, %s)",
            (event_id, account_id, -points),
        )
        return {"event_id": event_id, **_view(conn, account_id)}


def account(account_id: str) -> dict:
    with db.pool.connection() as conn:
        view = _view(conn, account_id)
    if view is None:
        raise Rejected(404, "unknown_account")
    return view


def in_debt() -> list[dict]:
    with db.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT account_id, balance, debt FROM loyalty_accounts WHERE debt > 0 ORDER BY account_id")
        return cur.fetchall()


def _view(conn: psycopg.Connection, account_id: str) -> dict | None:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT account_id, balance, debt FROM loyalty_accounts WHERE account_id = %s", (account_id,))
        return cur.fetchone()
