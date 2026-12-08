"""Booking: which effect each event has, on which store and business day.

The booking decision (day, kind, amount, note) is written to `applications` once.
Totals are only ever a sum over applications, so a rebuild reads the decision and
never recomputes it.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

import psycopg

from .config import settings

if TYPE_CHECKING:
    from .ingest import Event

STORE_TZ = ZoneInfo(settings.store_timezone)
CUTOFF = timedelta(hours=settings.day_cutoff_hour)


def business_day(occurred_at: datetime) -> date:
    """The store's business day: local date, where the day runs from 02:00 to 02:00."""
    return (occurred_at.astimezone(STORE_TZ) - CUTOFF).date()


@dataclass(frozen=True)
class Effect:
    event_id: str
    store_id: str
    day: date
    kind: str      # sale | return | void | giftcard_tender
    amount: int    # minor units, >= 0
    note: str | None = None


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


def resolve(sales: dict[str, SaleState], events: list[Event]) -> tuple[list[Effect], list[Event]]:
    """Decide the effect of each new event. Mutates `sales`.

    Returns the effects to post and the returns/voids that must stay parked because
    their sale has not arrived. Every effect is recorded as it happened at the till:
    a real refund is never rejected, only flagged (see sale_keys.exception).

    - sale: the sale's amount on its own store and business day.
    - return: the return's amount on the return's own store and business day.
    - void: the first void cancels the full sale amount on the sale's store and day;
      any later void is recorded with zero effect and note duplicate_void.

    Sales are resolved first, so a return or void in the same batch as its sale
    applies at once. The final totals do not depend on arrival order: every return
    adds its amount, and exactly one void cancels the sale.
    """
    effects: list[Effect] = []
    parked: list[Event] = []
    for e in sorted(events, key=lambda e: (e.type != "sale", e.event_id)):
        if e.type == "sale":
            s = sales[e.event_id]
            s.arrived, s.store_id, s.day, s.amount = True, e.store_id, business_day(e.occurred_at), e.amount
            effects.append(Effect(e.event_id, s.store_id, s.day, "sale", e.amount))
            continue
        s = sales[e.ref_sale]
        if not s.arrived:
            parked.append(e)
        elif e.type == "return":
            s.returned += e.amount
            effects.append(Effect(e.event_id, e.store_id, business_day(e.occurred_at), "return", e.amount))
        elif s.voided:
            effects.append(Effect(e.event_id, s.store_id, s.day, "void", 0, "duplicate_void"))
        else:
            s.voided = True
            effects.append(Effect(e.event_id, s.store_id, s.day, "void", s.amount))
    return effects, parked


# Which totals column each kind of effect adds to.
_COLUMN = {"sale": "sales", "return": "returns", "void": "voids", "giftcard_tender": "giftcard_tender"}


def post(conn: psycopg.Connection, effects: list[Effect]) -> None:
    """Record each effect in applications and add it to totals. Caller holds the store locks."""
    if not effects:
        return
    conn.execute(
        """INSERT INTO applications (event_id, store_id, day, kind, amount, note, applied_at)
           SELECT e.event_id, e.store_id, e.day, e.kind, e.amount, e.note, now()
           FROM unnest(%s::text[], %s::text[], %s::date[], %s::text[], %s::bigint[], %s::text[])
                AS e(event_id, store_id, day, kind, amount, note)""",
        (
            [e.event_id for e in effects],
            [e.store_id for e in effects],
            [e.day for e in effects],
            [e.kind for e in effects],
            [e.amount for e in effects],
            [e.note for e in effects],
        ),
    )
    _add_to_totals(conn, effects)


def _add_to_totals(conn: psycopg.Connection, effects: list[Effect]) -> None:
    sums: dict[tuple[str, date], dict[str, int]] = defaultdict(lambda: dict.fromkeys(_COLUMN.values(), 0))
    for e in effects:
        sums[(e.store_id, e.day)][_COLUMN[e.kind]] += e.amount
    keys = sorted(sums)
    conn.execute(
        """INSERT INTO totals AS t (store_id, day, sales, returns, voids, giftcard_tender)
           SELECT * FROM unnest(%s::text[], %s::date[], %s::bigint[], %s::bigint[], %s::bigint[], %s::bigint[])
           ON CONFLICT (store_id, day) DO UPDATE SET
               sales           = t.sales           + EXCLUDED.sales,
               returns         = t.returns         + EXCLUDED.returns,
               voids           = t.voids           + EXCLUDED.voids,
               giftcard_tender = t.giftcard_tender + EXCLUDED.giftcard_tender""",
        (
            [s for s, _ in keys],
            [d for _, d in keys],
            *([sums[k][col] for k in keys] for col in ("sales", "returns", "voids", "giftcard_tender")),
        ),
    )
