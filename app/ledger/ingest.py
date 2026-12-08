"""Batch ingest: validation, duplicates and conflicts, parking, booking. One transaction per batch.

Exactly-once effects on top of at-least-once delivery:
- events.event_id is unique; INSERT ... ON CONFLICT DO NOTHING tells new events apart
  from ones already seen. Only new events produce effects.
- A seen ID with the same payload hash is a duplicate. With a different hash it is a
  conflict: the original is kept, the new payload goes to rejected_events.
- A return or void whose sale has not arrived is parked. When the sale arrives,
  everything parked for it is applied in the same transaction.
- The whole batch commits or rolls back together, so a query never sees half a batch
  and a terminal that retries after a failure gets "duplicate" for what did commit.
"""
from datetime import datetime
from typing import Literal

import psycopg
from psycopg.rows import class_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field, field_validator

from . import booking, clock, db, events as eventlog, giftcards, locks, loyalty
from .events import LOYALTY, ONLINE_ONLY, Event

Status = Literal["applied", "duplicate", "conflict"]


class Batch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    events: list[Event] = Field(min_length=1)

    @field_validator("events")
    @classmethod
    def _terminal_types_only(cls, events: list[Event]) -> list[Event]:
        for e in events:
            if e.type in ONLINE_ONLY:
                raise ValueError(f"{e.type} events are created online, not uploaded by terminals")
        return events


def ingest_batch(events: list[Event]) -> list[dict]:
    """Apply one batch atomically. Returns one result per input event, in input order."""
    hashes = [e.payload_hash() for e in events]
    first: dict[str, int] = {}            # event_id -> index of its first occurrence
    for i, e in enumerate(events):
        first.setdefault(e.event_id, i)
    unique = [events[i] for i in first.values()]

    with db.transaction() as conn:
        locks.acquire(conn, {e.sale_id for e in unique if e.sale_id}, lambda c: _scope(c, unique))
        now = clock.now(conn)
        inserted = eventlog.insert(conn, unique, now, source="terminal")
        known = eventlog.known_hashes(conn, [e.event_id for e in unique if e.event_id not in inserted])

        statuses: list[Status] = []
        for i, e in enumerate(events):
            if i == first[e.event_id] and e.event_id in inserted:
                statuses.append("applied")
                continue
            original = hashes[first[e.event_id]] if e.event_id in inserted else known[e.event_id]
            statuses.append("duplicate" if hashes[i] == original else "conflict")

        _record_rejected(conn, [(e, hashes[i]) for i, e in enumerate(events) if statuses[i] == "conflict"], now)
        _apply(conn, [e for e in unique if e.event_id in inserted], now)

    return [{"event_id": e.event_id, "status": s} for e, s in zip(events, statuses)]


def _scope(conn: psycopg.Connection, events: list[Event]) -> locks.Scope:
    """Every store and card this batch may write to. Runs while the sale_keys rows are locked.

    Stores: each event's own store; the stores of returns/voids parked for a sale in
    this batch (released now); the sale's store for a void (voids book there).
    Cards: each redemption's card; the cards of earlier redemptions that paid for a
    sale in this batch (a void, now or released now, restores them).
    Accounts: each loyalty event's account.
    """
    sale_ids = [e.event_id for e in events if e.type == "sale"]
    void_refs = [e.ref_sale for e in events if e.type == "void"]
    stores = conn.execute(
        """SELECT store_id FROM parked WHERE ref_sale = ANY(%s)
           UNION
           SELECT store_id FROM sale_keys WHERE sale_id = ANY(%s) AND arrived""",
        (sale_ids, void_refs),
    ).fetchall()
    cards = conn.execute(
        "SELECT DISTINCT card_id FROM events WHERE type = 'giftcard_redeem' AND ref_sale = ANY(%s)",
        (sale_ids + void_refs,),
    ).fetchall()
    return locks.Scope(
        stores={e.store_id for e in events} | {r[0] for r in stores},
        cards={e.card_id for e in events if e.card_id} | {r[0] for r in cards},
        accounts={e.account_id for e in events if e.account_id},
    )


def _apply(conn: psycopg.Connection, new: list[Event], now: datetime) -> None:
    """Book new events, release what their sales unblock, and park the rest."""
    if not new:
        return
    sales = _load_sales(conn, {e.sale_id for e in new if e.sale_id})
    arriving = [e.event_id for e in new if e.type == "sale"]
    released, received_at = _release_parked(conn, arriving)
    received_at.update({e.event_id: now for e in new})
    money = [e for e in new if e.type not in LOYALTY]
    effects, still_parked = booking.resolve(sales, money + released, received_at)
    _park(conn, still_parked, now)
    _save_sales(conn, sales.values())
    booking.post(conn, effects, now)
    giftcards.book_offline(
        conn,
        redemptions=[e for e in new if e.type == "giftcard_redeem"],
        voided_sales=[s.sale_id for s in sales.values() if s.voided],
    )
    loyalty.book_offline(conn, [e for e in new if e.type in LOYALTY], now)


def _record_rejected(conn: psycopg.Connection, rejected: list[tuple[Event, str]], now: datetime) -> None:
    if not rejected:
        return
    conn.execute(
        """INSERT INTO rejected_events (event_id, payload, payload_hash, reason, received_at)
           SELECT r.event_id, r.payload, r.payload_hash, 'conflict', %s
           FROM unnest(%s::text[], %s::jsonb[], %s::text[]) AS r(event_id, payload, payload_hash)""",
        (
            now,
            [e.event_id for e, _ in rejected],
            [Jsonb(e.canonical()) for e, _ in rejected],
            [h for _, h in rejected],
        ),
    )


# ---------- sale state (sale_keys rows, already locked by locks.acquire) ----------

def _load_sales(conn: psycopg.Connection, sale_ids: set[str]) -> dict[str, booking.SaleState]:
    with conn.cursor(row_factory=class_row(booking.SaleState)) as cur:
        cur.execute(
            """SELECT sale_id, arrived, store_id, day, amount, voided, returned
               FROM sale_keys WHERE sale_id = ANY(%s)""",
            (list(sale_ids),),
        )
        return {s.sale_id: s for s in cur.fetchall()}


def _save_sales(conn: psycopg.Connection, sales) -> None:
    sales = sorted(sales, key=lambda s: s.sale_id)
    conn.execute(
        """UPDATE sale_keys k
           SET arrived = s.arrived, store_id = s.store_id, day = s.day,
               amount = s.amount, voided = s.voided, returned = s.returned
           FROM unnest(%s::text[], %s::bool[], %s::text[], %s::date[], %s::bigint[],
                       %s::bool[], %s::bigint[])
                AS s(sale_id, arrived, store_id, day, amount, voided, returned)
           WHERE k.sale_id = s.sale_id""",
        (
            [s.sale_id for s in sales],
            [s.arrived for s in sales],
            [s.store_id for s in sales],
            [s.day for s in sales],
            [s.amount for s in sales],
            [s.voided for s in sales],
            [s.returned for s in sales],
        ),
    )


# ---------- parking ----------

def _park(conn: psycopg.Connection, events: list[Event], now: datetime) -> None:
    if not events:
        return
    conn.execute(
        """INSERT INTO parked (event_id, ref_sale, store_id, parked_at)
           SELECT p.event_id, p.ref_sale, p.store_id, %s
           FROM unnest(%s::text[], %s::text[], %s::text[]) AS p(event_id, ref_sale, store_id)""",
        (now, [e.event_id for e in events], [e.ref_sale for e in events], [e.store_id for e in events]),
    )


def _release_parked(conn: psycopg.Connection, sale_ids: list[str]) -> tuple[list[Event], dict[str, datetime]]:
    """Remove everything parked for these sales; return the events and when each was received."""
    if not sale_ids:
        return [], {}
    return take_parked(conn, "ref_sale = ANY(%s)", (sale_ids,))


def take_parked(conn: psycopg.Connection, where: str, params: tuple) -> tuple[list[Event], dict[str, datetime]]:
    """Delete the parked rows matching `where`; return their events and received_at times."""
    rows = conn.execute(
        f"""WITH taken AS (DELETE FROM parked WHERE {where} RETURNING event_id)
            SELECT e.payload, e.received_at FROM events e JOIN taken USING (event_id)""",
        params,
    ).fetchall()
    events = [Event.model_validate(payload) for payload, _ in rows]
    return events, {e.event_id: r for e, (_, r) in zip(events, rows)}
