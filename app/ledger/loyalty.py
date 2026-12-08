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
- Every time the policy acts, it is logged in loyalty_policy_log: an upload opened,
  changed or cleared a debt (with the balance before and after and the events that
  moved it), or an online burn was refused because the account was in debt.
"""
import uuid
from datetime import datetime

import psycopg
from psycopg.rows import dict_row

from . import clock, db, events, locks
from .errors import Rejected
from .events import Event


def book_offline(conn: psycopg.Connection, new: list[Event], now: datetime) -> None:
    """Apply new earn/burn events from terminals, and log any change in debt.
    Account rows are already locked."""
    if not new:
        return
    added = conn.execute(
        """INSERT INTO loyalty_entries (entry_id, account_id, points)
           SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[])
           ON CONFLICT (entry_id) DO NOTHING
           RETURNING entry_id, account_id, points""",
        (
            [e.event_id for e in new],
            [e.account_id for e in new],
            [e.points if e.type == "loyalty_earn" else -e.points for e in new],
        ),
    ).fetchall()
    deltas: dict[str, int] = {}
    causes: dict[str, list[str]] = {}
    for entry_id, account_id, points in added:
        deltas[account_id] = deltas.get(account_id, 0) + points
        causes.setdefault(account_id, []).append(entry_id)
    accounts = sorted(deltas)
    balances = conn.execute(
        """UPDATE loyalty_accounts a SET balance = a.balance + d.delta
           FROM unnest(%s::text[], %s::bigint[]) AS d(account_id, delta)
           WHERE a.account_id = d.account_id
           RETURNING a.account_id, a.balance""",
        (accounts, [deltas[a] for a in accounts]),
    ).fetchall()
    log = []
    for account_id, after in sorted(balances):
        before = after - deltas[account_id]
        action = _debt_action(before, after)
        if action:
            log.append((account_id, action, before, after, None, sorted(causes[account_id]), now))
    _log(conn, log)


def _debt_action(before: int, after: int) -> str | None:
    if before >= 0 > after:
        return "debt_opened"
    if before < 0 <= after:
        return "debt_cleared"
    if before < 0 and after < 0 and before != after:
        return "debt_changed"
    return None


def _log(conn: psycopg.Connection, rows: list[tuple]) -> None:
    if rows:
        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO loyalty_policy_log
                       (account_id, action, balance_before, balance_after, points, event_ids, logged_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                rows,
            )


def burn_online(account_id: str, store_id: str, points: int) -> dict:
    """Exact online burn: succeeds only if the balance covers it. A refusal because the
    account is in debt is logged, so it is committed before the refusal is returned."""
    refusal = None
    with db.transaction() as conn:
        locks.acquire(conn, set(), lambda c: locks.Scope())    # rebuild lock; the update takes the row
        row = conn.execute(
            """UPDATE loyalty_accounts SET balance = balance - %(p)s
               WHERE account_id = %(a)s AND balance >= %(p)s
               RETURNING balance""",
            {"p": points, "a": account_id},
        ).fetchone()
        if row is None:
            refusal = _refuse(conn, account_id, points)
        else:
            result = _record_burn(conn, account_id, store_id, points)
    if refusal is not None:
        raise refusal
    return result


def _refuse(conn: psycopg.Connection, account_id: str, points: int) -> Rejected:
    current = conn.execute(
        "SELECT balance FROM loyalty_accounts WHERE account_id = %s FOR UPDATE", (account_id,)
    ).fetchone()
    if current is None:
        return Rejected(404, "unknown_account")
    if current[0] < 0:
        _log(conn, [(account_id, "online_burn_refused", current[0], current[0], points, [], clock.now(conn))])
        return Rejected(409, "declined_in_debt")
    return Rejected(409, "declined")


def _record_burn(conn: psycopg.Connection, account_id: str, store_id: str, points: int) -> dict:
    now = clock.now(conn)
    event_id = f"online:{uuid.uuid4().hex}"
    events.insert(conn, [Event(event_id=event_id, type="loyalty_burn", store_id=store_id,
                               occurred_at=now, account_id=account_id, points=points)], now, "online")
    conn.execute(
        "INSERT INTO loyalty_entries (entry_id, account_id, points) VALUES (%s, %s, %s)",
        (event_id, account_id, -points),
    )
    return {"event_id": event_id, **_view(conn, account_id)}


def policy_log(account_id: str) -> list[dict]:
    with db.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """SELECT id, action, balance_before, balance_after, points, event_ids, logged_at
               FROM loyalty_policy_log WHERE account_id = %s ORDER BY id""",
            (account_id,),
        )
        return cur.fetchall()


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
