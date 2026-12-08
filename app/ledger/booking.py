"""Booking: which effect each event has, on which store and business day.

The booking decision (day, adjustment_of, kind, amount, note) is written to
`applications` once. Totals are only ever a sum over applications, so a rebuild
reads the decision and never recomputes it, and needs no clock.

Business day: the store's local date (IST), where a day runs from 02:00 to 02:00.
A day is *due* once its 02:00 cutoff has passed, and *closed* once its total is frozen
in store_days. An effect aimed at a closed day is booked into the store's current
open day as an adjustment linked to the original day.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

import psycopg

from .config import settings

if TYPE_CHECKING:
    from .events import Event

STORE_TZ = ZoneInfo(settings.store_timezone)
CUTOFF = timedelta(hours=settings.day_cutoff_hour)
FUTURE_SKEW = timedelta(minutes=settings.future_skew_minutes)


def business_day(t: datetime) -> date:
    return (t.astimezone(STORE_TZ) - CUTOFF).date()


def event_day(occurred_at: datetime, received_at: datetime) -> tuple[date, str | None]:
    """The event's business day from the terminal's clock. A timestamp more than 5
    minutes ahead of the server when the event was received is not trusted: the
    server's time is used instead and the event is flagged. Based on received_at
    (stored with the event), not on when it is applied, so the answer never changes."""
    if occurred_at > received_at + FUTURE_SKEW:
        return business_day(received_at), "clock_corrected"
    return business_day(occurred_at), None


@dataclass(frozen=True)
class Effect:
    event_id: str
    store_id: str
    day: date
    kind: str      # sale | return | void | giftcard_tender
    amount: int    # minor units, >= 0
    note: str | None = None
    adjustment_of: date | None = None


@dataclass
class SaleState:
    """What returns and voids need to know about one sale (a locked sale_keys row)."""
    sale_id: str
    arrived: bool
    store_id: str | None
    day: date | None
    amount: int | None
    voided: bool
    returned: int


def resolve(
    sales: dict[str, SaleState],
    events: list[Event],
    received_at: dict[str, datetime],
) -> tuple[list[Effect], list[Event]]:
    """Decide the effect of each new event. Mutates `sales`.

    Returns the effects to post and the returns/voids that must stay parked because
    their sale has not arrived. Every effect is recorded as it happened at the till:
    a real refund is never rejected, only flagged (see sale_keys.exception).

    - sale: the sale's amount on its own store and business day.
    - return: the return's amount on the return's own store and business day.
    - void: the first void cancels the full sale amount on the sale's store and day;
      any later void is recorded with zero effect and note duplicate_void.
    - giftcard_redeem: gift-card tender on its own store and day (not part of net
      sales). Its effect on the card is booked by giftcards.book_offline.

    Sales are resolved first, so a return or void in the same batch as its sale
    applies at once. The final totals do not depend on arrival order: every return
    adds its amount, and exactly one void cancels the sale.
    """
    effects: list[Effect] = []
    parked: list[Event] = []
    for e in sorted(events, key=lambda e: (e.type != "sale", e.event_id)):
        day, note = event_day(e.occurred_at, received_at[e.event_id])
        if e.type == "sale":
            s = sales[e.event_id]
            s.arrived, s.store_id, s.day, s.amount = True, e.store_id, day, e.amount
            effects.append(Effect(e.event_id, s.store_id, day, "sale", e.amount, note))
            continue
        if e.type == "giftcard_redeem":
            # Tender, never parked: the spend happened whether or not its sale is here yet.
            effects.append(Effect(e.event_id, e.store_id, day, "giftcard_tender", e.amount, note))
            continue
        s = sales[e.ref_sale]
        if not s.arrived:
            parked.append(e)
        elif e.type == "return":
            s.returned += e.amount
            effects.append(Effect(e.event_id, e.store_id, day, "return", e.amount, note))
        elif s.voided:
            effects.append(Effect(e.event_id, s.store_id, s.day, "void", 0, "duplicate_void"))
        else:
            s.voided = True
            effects.append(Effect(e.event_id, s.store_id, s.day, "void", s.amount))
    return effects, parked


# Which totals column each kind adds to, and its sign in net_sales.
_COLUMN = {"sale": "sales", "return": "returns", "void": "voids", "giftcard_tender": "giftcard_tender"}
_NET_SIGN = {"sale": 1, "return": -1, "void": -1, "giftcard_tender": 0}


def post(conn: psycopg.Connection, effects: list[Effect], now: datetime) -> None:
    """Book effects. Caller holds the store locks for every store in `effects`.

    Any due day is closed first (the same idempotent close the day-close job runs),
    so no effect can land in a day after its 02:00 cutoff, however late the job is.
    Effects for closed days become adjustments in today's open day.
    """
    if not effects:
        return
    today = business_day(now)
    keys = sorted({(e.store_id, e.day) for e in effects})
    for store_id, day in keys:
        if day < today:
            close_day(conn, store_id, day, now)
    closed = _closed_days(conn, keys)
    booked = [
        replace(e, day=today, adjustment_of=e.day) if (e.store_id, e.day) in closed else e
        for e in effects
    ]
    _open_days(conn, sorted({(e.store_id, e.day) for e in booked}))
    _record(conn, booked, now)
    _add_to_totals(conn, booked)


def close_day(conn: psycopg.Connection, store_id: str, day: date, now: datetime) -> bool:
    """Freeze the day's net total, if it is still open. Caller holds the store lock.
    Idempotent: returns True only for the call that actually closed the day. A day
    with no row (no sales yet) is closed with a total of 0."""
    row = conn.execute(
        """INSERT INTO store_days AS d (store_id, day, status, closed_total, closed_at)
           VALUES (%(s)s, %(d)s, 'closed',
                   COALESCE((SELECT net_sales FROM totals WHERE store_id = %(s)s AND day = %(d)s), 0),
                   %(now)s)
           ON CONFLICT (store_id, day) DO UPDATE
               SET status = 'closed', closed_total = EXCLUDED.closed_total, closed_at = EXCLUDED.closed_at
               WHERE d.status = 'open'
           RETURNING 1""",
        {"s": store_id, "d": day, "now": now},
    ).fetchone()
    return row is not None


def _closed_days(conn: psycopg.Connection, keys: list[tuple[str, date]]) -> set[tuple[str, date]]:
    rows = conn.execute(
        """SELECT d.store_id, d.day FROM store_days d
           JOIN unnest(%s::text[], %s::date[]) AS k(store_id, day) USING (store_id, day)
           WHERE d.status = 'closed'""",
        ([s for s, _ in keys], [d for _, d in keys]),
    ).fetchall()
    return {(s, d) for s, d in rows}


def _open_days(conn: psycopg.Connection, keys: list[tuple[str, date]]) -> None:
    """Make sure each booked day has a store_days row, so the day-close job finds it."""
    conn.execute(
        """INSERT INTO store_days (store_id, day)
           SELECT * FROM unnest(%s::text[], %s::date[])
           ON CONFLICT (store_id, day) DO NOTHING""",
        ([s for s, _ in keys], [d for _, d in keys]),
    )


def _record(conn: psycopg.Connection, effects: list[Effect], now: datetime) -> None:
    conn.execute(
        """INSERT INTO applications (event_id, store_id, day, adjustment_of, kind, amount, note, applied_at)
           SELECT e.event_id, e.store_id, e.day, e.adjustment_of, e.kind, e.amount, e.note, %s
           FROM unnest(%s::text[], %s::text[], %s::date[], %s::date[], %s::text[], %s::bigint[], %s::text[])
                AS e(event_id, store_id, day, adjustment_of, kind, amount, note)""",
        (
            now,
            [e.event_id for e in effects],
            [e.store_id for e in effects],
            [e.day for e in effects],
            [e.adjustment_of for e in effects],
            [e.kind for e in effects],
            [e.amount for e in effects],
            [e.note for e in effects],
        ),
    )


def _add_to_totals(conn: psycopg.Connection, effects: list[Effect]) -> None:
    cols = ("sales", "returns", "voids", "giftcard_tender", "adjustments")
    sums: dict[tuple[str, date], dict[str, int]] = defaultdict(lambda: dict.fromkeys(cols, 0))
    for e in effects:
        row = sums[(e.store_id, e.day)]
        row[_COLUMN[e.kind]] += e.amount
        if e.adjustment_of is not None:
            row["adjustments"] += _NET_SIGN[e.kind] * e.amount
    keys = sorted(sums)
    conn.execute(
        """INSERT INTO totals AS t (store_id, day, sales, returns, voids, giftcard_tender, adjustments)
           SELECT * FROM unnest(%s::text[], %s::date[], %s::bigint[], %s::bigint[], %s::bigint[],
                                %s::bigint[], %s::bigint[])
           ON CONFLICT (store_id, day) DO UPDATE SET
               sales           = t.sales           + EXCLUDED.sales,
               returns         = t.returns         + EXCLUDED.returns,
               voids           = t.voids           + EXCLUDED.voids,
               giftcard_tender = t.giftcard_tender + EXCLUDED.giftcard_tender,
               adjustments     = t.adjustments     + EXCLUDED.adjustments""",
        ([s for s, _ in keys], [d for _, d in keys], *([sums[k][c] for k in keys] for c in cols)),
    )
