"""The event model and writes to the event log, shared by terminal ingest and online actions.

Every change to the ledger is an event in `events`, including online gift-card
issues and redemptions (server-generated IDs), so every read model can be rebuilt
from the log.
"""
import hashlib
import json
from datetime import datetime
from typing import Literal

import psycopg
from psycopg.types.json import Jsonb
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StrictInt, model_validator

EventType = Literal["sale", "return", "void", "giftcard_issue", "giftcard_redeem",
                    "loyalty_earn", "loyalty_burn"]
LOYALTY = {"loyalty_earn", "loyalty_burn"}
ONLINE_ONLY = {"giftcard_issue"}   # terminals may not send these

# Which optional fields each type requires (True), allows (None) or forbids (False).
_MONEY = {"account_id": False, "points": False}
_POINTS = {"amount": False, "ref_sale": False, "card_id": False, "account_id": True, "points": True}
_FIELDS: dict[str, dict[str, bool | None]] = {
    "sale":            {"amount": True, "ref_sale": False, "card_id": False, **_MONEY},
    "return":          {"amount": True, "ref_sale": True,  "card_id": False, **_MONEY},
    "void":            {"amount": False, "ref_sale": True, "card_id": False, **_MONEY},
    "giftcard_issue":  {"amount": True, "ref_sale": False, "card_id": True, **_MONEY},
    "giftcard_redeem": {"amount": True, "ref_sale": None,  "card_id": True, **_MONEY},  # ref_sale: the sale it paid for
    "loyalty_earn":    _POINTS,
    "loyalty_burn":    _POINTS,
}


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=128)
    type: EventType
    store_id: str = Field(min_length=1, max_length=64)
    terminal_id: str | None = Field(default=None, max_length=64)
    occurred_at: AwareDatetime                            # terminal clock, must carry a UTC offset
    amount: StrictInt | None = Field(default=None, gt=0)  # minor units; floats are rejected
    ref_sale: str | None = Field(default=None, min_length=1, max_length=128)
    card_id: str | None = Field(default=None, min_length=1, max_length=64)
    account_id: str | None = Field(default=None, min_length=1, max_length=64)
    points: StrictInt | None = Field(default=None, gt=0)   # loyalty points, never money

    @model_validator(mode="after")
    def _fields_match_type(self):
        for name, rule in _FIELDS[self.type].items():
            present = getattr(self, name) is not None
            if rule is True and not present:
                raise ValueError(f"{self.type}: {name} is required")
            if rule is False and present:
                raise ValueError(f"{self.type}: {name} is not allowed")
        if self.ref_sale == self.event_id:
            raise ValueError("an event cannot reference itself")
        return self

    @property
    def sale_id(self) -> str | None:
        """The sale this event belongs to: its own ID for a sale, else the referenced sale."""
        return self.event_id if self.type == "sale" else self.ref_sale

    def canonical(self) -> dict:
        return self.model_dump(mode="json", exclude_none=True)

    def payload_hash(self) -> str:
        text = json.dumps(self.canonical(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(text.encode()).hexdigest()


def insert(conn: psycopg.Connection, events: list[Event], now: datetime, source: str) -> set[str]:
    """Insert all events in one statement; return the IDs that were new.
    ON CONFLICT DO NOTHING: an ID already in the log is left exactly as it was."""
    rows = conn.execute(
        """INSERT INTO events (event_id, type, source, store_id, terminal_id, occurred_at,
                               received_at, amount, ref_sale, card_id, account_id, points,
                               payload, payload_hash)
           SELECT e.event_id, e.type, %s, e.store_id, e.terminal_id, e.occurred_at,
                  %s, e.amount, e.ref_sale, e.card_id, e.account_id, e.points,
                  e.payload, e.payload_hash
           FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::timestamptz[],
                       %s::bigint[], %s::text[], %s::text[], %s::text[], %s::bigint[],
                       %s::jsonb[], %s::text[])
                AS e(event_id, type, store_id, terminal_id, occurred_at, amount, ref_sale,
                     card_id, account_id, points, payload, payload_hash)
           ORDER BY e.event_id
           ON CONFLICT (event_id) DO NOTHING
           RETURNING event_id""",
        (
            source,
            now,
            [e.event_id for e in events],
            [e.type for e in events],
            [e.store_id for e in events],
            [e.terminal_id for e in events],
            [e.occurred_at for e in events],
            [e.amount for e in events],
            [e.ref_sale for e in events],
            [e.card_id for e in events],
            [e.account_id for e in events],
            [e.points for e in events],
            [Jsonb(e.canonical()) for e in events],
            [e.payload_hash() for e in events],
        ),
    ).fetchall()
    return {r[0] for r in rows}


def known_hashes(conn: psycopg.Connection, event_ids: list[str]) -> dict[str, str]:
    if not event_ids:
        return {}
    rows = conn.execute(
        "SELECT event_id, payload_hash FROM events WHERE event_id = ANY(%s)", (event_ids,)
    ).fetchall()
    return dict(rows)
