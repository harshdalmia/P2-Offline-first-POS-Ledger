"""Gift cards: issue, exact online redemption, offline leases, settlement, void restore.

Overspend bound (per card, H = GC_OVERSPEND_LIMIT_H):
  A lease gives one holder (a store, or a terminal) an offline allowance for a card:
      allowance = escrow + overcommit
  escrow is reserved out of the card's balance; overcommit is spend beyond it.
  Granting keeps two invariants, under the card's row lock:
      sum(active escrow)     <= balance - escrow already reserved   (never more than the money)
      sum(active overcommit) <= H
  Online redemption may spend only balance - escrow (one conditional update).
  So online spend <= B - sum(escrow), offline spend <= sum(escrow) + sum(overcommit),
  and total spend <= B + H: overspend <= H.

  Terminal rules while offline (the harness plays the terminals): spend on a card only
  under an active lease, and at most its allowance; upload the redemptions, then settle.

Offline redemptions arrive later as giftcard_redeem events. They always apply: the
customer already left with the goods. If the balance goes below zero, the card's
generated `overspend` column shows the amount.

Void restore: a void of a sale paid by gift card restores each redemption that paid
for it with a fixed entry ID (<redemption_id>:restore), so it happens exactly once,
whichever of the void and the redemption arrives first, however often either repeats.
"""
import uuid

import psycopg
from psycopg.rows import dict_row

from . import booking, clock, db, events, locks
from .config import settings
from .errors import Rejected
from .events import Event

H = settings.gc_overspend_limit_h
LEASE_STORES = settings.gc_lease_stores
ESCROW = settings.gc_escrow


# ---------- online ----------

def issue(card_id: str, store_id: str, amount: int) -> dict:
    """Issue a card. Idempotent: the same issue again returns the card unchanged."""
    event_id = f"issue:{card_id}"
    with db.transaction() as conn:
        locks.acquire(conn, set(), lambda c: locks.Scope(cards={card_id}))
        existing = conn.execute(
            "SELECT store_id, amount FROM events WHERE event_id = %s", (event_id,)
        ).fetchone()
        if existing is not None:
            if existing != (store_id, amount):
                raise Rejected(409, "already_issued")
            return _view(conn, card_id)
        now = clock.now(conn)
        events.insert(conn, [Event(event_id=event_id, type="giftcard_issue", store_id=store_id,
                                   occurred_at=now, amount=amount, card_id=card_id)], now, "online")
        _add_entries(conn, [(event_id, card_id, event_id, amount)])
        return _view(conn, card_id)


def redeem_online(card_id: str, store_id: str, amount: int) -> dict:
    """Exact online redemption: succeeds only if balance - escrow covers it."""
    with db.transaction() as conn:
        locks.acquire(conn, set(), lambda c: locks.Scope(stores={store_id}))
        # One conditional update decides, under the card's row lock. Two concurrent
        # redemptions that together exceed the balance: the second re-checks the
        # condition against the first one's committed balance and matches no row.
        row = conn.execute(
            """UPDATE cards SET balance = balance - %(a)s
               WHERE card_id = %(c)s AND balance - escrow >= %(a)s
               RETURNING balance""",
            {"a": amount, "c": card_id},
        ).fetchone()
        if row is None:
            known = conn.execute("SELECT 1 FROM cards WHERE card_id = %s", (card_id,)).fetchone()
            raise Rejected(409 if known else 404, "declined" if known else "unknown_card")
        now = clock.now(conn)
        event_id = f"online:{uuid.uuid4().hex}"
        events.insert(conn, [Event(event_id=event_id, type="giftcard_redeem", store_id=store_id,
                                   occurred_at=now, amount=amount, card_id=card_id)], now, "online")
        conn.execute(
            "INSERT INTO card_entries (entry_id, card_id, event_id, amount) VALUES (%s, %s, %s, %s)",
            (event_id, card_id, event_id, -amount),
        )
        booking.post(conn, [booking.Effect(event_id, store_id, booking.business_day(now),
                                           "giftcard_tender", amount)], now)
        return {"event_id": event_id, **_view(conn, card_id)}


# ---------- leases ----------

def grant_lease(card_id: str, store_id: str, terminal_id: str | None) -> dict:
    holder = terminal_id if settings.gc_lease_holder == "terminal" else store_id
    if holder is None:
        raise Rejected(422, "terminal_id_required")
    with db.transaction() as conn:
        if conn.execute("SELECT 1 FROM cards WHERE card_id = %s", (card_id,)).fetchone() is None:
            raise Rejected(404, "unknown_card")
        locks.acquire(conn, set(), lambda c: locks.Scope(cards={card_id}))
        active = _lease(conn, "card_id = %s AND holder = %s AND status = 'active'", (card_id, holder))
        if active:
            return active                                  # one active lease per holder: idempotent
        if store_id not in _last_stores(conn, card_id):
            raise Rejected(409, "not_eligible")
        balance, reserved = conn.execute(
            "SELECT balance, escrow FROM cards WHERE card_id = %s", (card_id,)
        ).fetchone()
        committed = conn.execute(
            "SELECT COALESCE(sum(overcommit), 0) FROM leases WHERE card_id = %s AND status = 'active'",
            (card_id,),
        ).fetchone()[0]
        escrow = max(0, min(ESCROW, balance - reserved))
        overcommit = max(0, min(H // LEASE_STORES, H - committed))
        lease_id = conn.execute(
            """INSERT INTO leases (card_id, store_id, holder, escrow, overcommit, granted_at)
               VALUES (%s, %s, %s, %s, %s, %s) RETURNING lease_id""",
            (card_id, store_id, holder, escrow, overcommit, clock.now(conn)),
        ).fetchone()[0]
        conn.execute("UPDATE cards SET escrow = escrow + %s WHERE card_id = %s", (escrow, card_id))
        return _lease(conn, "lease_id = %s", (lease_id,))


def settle_lease(lease_id: int) -> dict:
    """The holder is back online and has uploaded its redemptions: release unused escrow.
    Idempotent: settling twice releases once."""
    with db.transaction() as conn:
        row = conn.execute("SELECT card_id FROM leases WHERE lease_id = %s", (lease_id,)).fetchone()
        if row is None:
            raise Rejected(404, "unknown_lease")
        locks.acquire(conn, set(), lambda c: locks.Scope(cards={row[0]}))
        settled = conn.execute(
            """UPDATE leases SET status = 'settled', settled_at = %s
               WHERE lease_id = %s AND status = 'active' RETURNING card_id, escrow""",
            (clock.now(conn), lease_id),
        ).fetchone()
        if settled:
            conn.execute("UPDATE cards SET escrow = escrow - %s WHERE card_id = %s", (settled[1], settled[0]))
        return _lease(conn, "lease_id = %s", (lease_id,))


def _last_stores(conn: psycopg.Connection, card_id: str) -> list[str]:
    """The card's last GC_LEASE_STORES distinct stores, by most recent use (issue or redeem)."""
    rows = conn.execute(
        """SELECT store_id FROM events
           WHERE card_id = %s AND type IN ('giftcard_issue', 'giftcard_redeem')
           GROUP BY store_id ORDER BY max(received_at) DESC, store_id LIMIT %s""",
        (card_id, LEASE_STORES),
    ).fetchall()
    return [r[0] for r in rows]


# ---------- offline (called by ingest, card rows already locked) ----------

def book_offline(conn: psycopg.Connection, redemptions: list[Event], voided_sales: list[str]) -> None:
    """Apply new offline redemptions, and restore every redemption that paid for a voided sale."""
    entries = [(e.event_id, e.card_id, e.event_id, -e.amount) for e in redemptions]
    if voided_sales:
        rows = conn.execute(
            """SELECT event_id, card_id, amount FROM events
               WHERE type = 'giftcard_redeem' AND ref_sale = ANY(%s)""",
            (voided_sales,),
        ).fetchall()
        entries += [(f"{eid}:restore", card, eid, amount) for eid, card, amount in rows]
    _add_entries(conn, entries)


def _add_entries(conn: psycopg.Connection, entries: list[tuple[str, str, str, int]]) -> None:
    """Insert card entries; move balances only by the entries that were new.
    The entry ID is the exactly-once key: a repeat inserts nothing and moves nothing."""
    if not entries:
        return
    added = conn.execute(
        """INSERT INTO card_entries (entry_id, card_id, event_id, amount)
           SELECT * FROM unnest(%s::text[], %s::text[], %s::text[], %s::bigint[])
           ON CONFLICT (entry_id) DO NOTHING
           RETURNING card_id, amount""",
        tuple(list(col) for col in zip(*entries)),
    ).fetchall()
    deltas: dict[str, int] = {}
    for card_id, amount in added:
        deltas[card_id] = deltas.get(card_id, 0) + amount
    cards = sorted(deltas)
    conn.execute(
        """UPDATE cards c SET balance = c.balance + d.delta
           FROM unnest(%s::text[], %s::bigint[]) AS d(card_id, delta)
           WHERE c.card_id = d.card_id""",
        (cards, [deltas[c] for c in cards]),
    )


# ---------- reads ----------

def card(card_id: str) -> dict:
    with db.pool.connection() as conn:
        if conn.execute("SELECT 1 FROM cards WHERE card_id = %s", (card_id,)).fetchone() is None:
            raise Rejected(404, "unknown_card")
        return _view(conn, card_id)


def overspent() -> list[dict]:
    with db.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT card_id, balance, overspend FROM cards WHERE overspend > 0 ORDER BY card_id")
        return cur.fetchall()


def _view(conn: psycopg.Connection, card_id: str) -> dict:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """SELECT card_id, balance, escrow, balance - escrow AS available, overspend
               FROM cards WHERE card_id = %s""",
            (card_id,),
        )
        view = cur.fetchone()
        cur.execute(
            """SELECT lease_id, store_id, holder, escrow, overcommit, escrow + overcommit AS allowance
               FROM leases WHERE card_id = %s AND status = 'active' ORDER BY lease_id""",
            (card_id,),
        )
        view["leases"] = cur.fetchall()
    return view


def _lease(conn: psycopg.Connection, where: str, params: tuple) -> dict | None:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            f"""SELECT lease_id, card_id, store_id, holder, escrow, overcommit,
                       escrow + overcommit AS allowance, status
                FROM leases WHERE {where}""",
            params,
        )
        return cur.fetchone()
