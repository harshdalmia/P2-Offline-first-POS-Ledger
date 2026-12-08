"""Rebuild read models from the event log, and prove the rebuild is exact.

Each read model is recomputed from the log only:
  totals        from `applications`: the booking decisions (day, adjustment_of, kind,
                amount) recorded when each event was applied, so no clock is needed.
  card_entries  from `events`: +issue, -redemption, and +restore for a redemption whose
                sale was voided (a void application with effect, in `applications`).
  cards         balance = sum of card_entries; escrow = sum of active lease escrow.
  loyalty_entries   from `events`: +earn, -burn.
  loyalty_accounts  balance = sum of loyalty_entries.

  check    One REPEATABLE READ snapshot: recompute every model and compare with the
           live tables. Read-only and lock-free, so ingest carries on while it runs.
  rebuild  Take the exclusive rebuild lock (writes pause briefly: every write holds the
           shared lock), then DELETE and refill every model in one transaction. DELETE,
           not TRUNCATE or ALTER, so readers keep reading the old rows until commit.

The SHA-256 is over the totals table. Usage:  python -m ledger.rebuild --check | --rebuild
"""
import argparse
import hashlib
import json
import sys
from dataclasses import dataclass

from . import db, locks


@dataclass(frozen=True)
class Model:
    table: str
    columns: tuple[str, ...]     # compared, and hashed for totals
    insert: tuple[str, ...]      # written on rebuild (generated columns excluded)
    recomputed: str              # SELECT producing `columns`, from the log only
    order: str                   # byte-order sort, so results never depend on the locale

    def live(self) -> str:
        return f"SELECT {', '.join(self.columns)} FROM {self.table} ORDER BY {self.order}"

    def rebuilt(self) -> str:
        return f"SELECT {', '.join(self.columns)} FROM ({self.recomputed}) r ORDER BY {self.order}"


TOTALS = Model(
    table="totals",
    columns=("store_id", "day", "sales", "returns", "voids", "net_sales", "adjustments", "giftcard_tender"),
    insert=("store_id", "day", "sales", "returns", "voids", "adjustments", "giftcard_tender"),
    order='store_id COLLATE "C", day',
    recomputed="""
        SELECT store_id, day, sales, returns, voids, sales - returns - voids AS net_sales,
               adjustments, giftcard_tender
        FROM (
            SELECT store_id, day,
                   COALESCE(sum(amount) FILTER (WHERE kind = 'sale'), 0)::bigint            AS sales,
                   COALESCE(sum(amount) FILTER (WHERE kind = 'return'), 0)::bigint          AS returns,
                   COALESCE(sum(amount) FILTER (WHERE kind = 'void'), 0)::bigint            AS voids,
                   COALESCE(sum(CASE kind WHEN 'sale' THEN amount
                                          WHEN 'giftcard_tender' THEN 0
                                          ELSE -amount END)
                            FILTER (WHERE adjustment_of IS NOT NULL), 0)::bigint            AS adjustments,
                   COALESCE(sum(amount) FILTER (WHERE kind = 'giftcard_tender'), 0)::bigint AS giftcard_tender
            FROM applications
            GROUP BY store_id, day
        ) a""",
)

_CARD_ENTRIES_FROM_LOG = """
    SELECT event_id AS entry_id, card_id, event_id, amount
    FROM events WHERE type = 'giftcard_issue'
    UNION ALL
    SELECT event_id, card_id, event_id, -amount
    FROM events WHERE type = 'giftcard_redeem'
    UNION ALL
    SELECT r.event_id || ':restore', r.card_id, r.event_id, r.amount
    FROM events r
    WHERE r.type = 'giftcard_redeem' AND r.ref_sale IS NOT NULL
      AND EXISTS (SELECT 1 FROM applications a JOIN events v USING (event_id)
                  WHERE a.kind = 'void' AND a.amount > 0 AND v.ref_sale = r.ref_sale)
"""

CARD_ENTRIES = Model(
    table="card_entries",
    columns=("entry_id", "card_id", "event_id", "amount"),
    insert=("entry_id", "card_id", "event_id", "amount"),
    order='entry_id COLLATE "C"',
    recomputed=_CARD_ENTRIES_FROM_LOG,
)

CARDS = Model(
    table="cards",
    columns=("card_id", "balance", "escrow"),
    insert=("card_id", "balance", "escrow"),
    order='card_id COLLATE "C"',
    recomputed=f"""
        SELECT e.card_id, sum(e.amount)::bigint AS balance,
               COALESCE((SELECT sum(l.escrow) FROM leases l
                         WHERE l.card_id = e.card_id AND l.status = 'active'), 0)::bigint AS escrow
        FROM ({_CARD_ENTRIES_FROM_LOG}) e
        GROUP BY e.card_id""",
)

_LOYALTY_ENTRIES_FROM_LOG = """
    SELECT event_id AS entry_id, account_id,
           CASE type WHEN 'loyalty_earn' THEN points ELSE -points END AS points
    FROM events WHERE type IN ('loyalty_earn', 'loyalty_burn')
"""

LOYALTY_ENTRIES = Model(
    table="loyalty_entries",
    columns=("entry_id", "account_id", "points"),
    insert=("entry_id", "account_id", "points"),
    order='entry_id COLLATE "C"',
    recomputed=_LOYALTY_ENTRIES_FROM_LOG,
)

LOYALTY_ACCOUNTS = Model(
    table="loyalty_accounts",
    columns=("account_id", "balance"),
    insert=("account_id", "balance"),
    order='account_id COLLATE "C"',
    recomputed=f"""
        SELECT account_id, sum(points)::bigint AS balance
        FROM ({_LOYALTY_ENTRIES_FROM_LOG}) e
        GROUP BY account_id""",
)

MODELS = (TOTALS, CARD_ENTRIES, CARDS, LOYALTY_ENTRIES, LOYALTY_ACCOUNTS)

REBUILD_STATEMENT_TIMEOUT = "120s"   # a full rebuild may outlast the normal 5 s limit


def sha256_of(rows: list[tuple]) -> str:
    """SHA-256 over rows already sorted by (store, day): one line per row,
    fields joined by '|', dates as YYYY-MM-DD, integers in decimal, lines joined by '\\n'."""
    text = "\n".join("|".join(str(v) for v in row) for row in rows)
    return hashlib.sha256(text.encode()).hexdigest()


def check() -> dict:
    result: dict = {"ok": True, "mismatches": {}}
    with db.transaction() as conn:
        # Every query reads the same snapshot, so a batch is either fully in or fully out.
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        conn.execute(f"SET LOCAL statement_timeout = '{REBUILD_STATEMENT_TIMEOUT}'")
        for m in MODELS:
            live = conn.execute(m.live()).fetchall()
            rebuilt = conn.execute(m.rebuilt()).fetchall()
            if live != rebuilt:
                result["ok"] = False
                diff = sorted(set(live) ^ set(rebuilt), key=str)
                result["mismatches"][m.table] = [list(map(str, r)) for r in diff[:20]]
            if m is TOTALS:
                result.update(rows=len(live), live_sha256=sha256_of(live), rebuilt_sha256=sha256_of(rebuilt))
    return result


def drop_and_rebuild() -> dict:
    with db.transaction() as conn:
        conn.execute(f"SET LOCAL statement_timeout = '{REBUILD_STATEMENT_TIMEOUT}'")
        locks.lock_rebuild_exclusive(conn)
        for m in MODELS:
            conn.execute(f"DELETE FROM {m.table}")
            cols = ", ".join(m.insert)
            conn.execute(f"INSERT INTO {m.table} ({cols}) SELECT {cols} FROM ({m.recomputed}) r")
        rows = conn.execute(TOTALS.live()).fetchall()
    return {"rows": len(rows), "sha256": sha256_of(rows)}


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m ledger.rebuild")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="compare live read models with a rebuild")
    mode.add_argument("--rebuild", action="store_true", help="drop and rebuild the read models")
    args = parser.parse_args()
    db.pool.open(wait=True)
    try:
        result = check() if args.check else drop_and_rebuild()
    finally:
        db.pool.close()
    print(json.dumps(result, indent=2))
    return 0 if result.get("ok", True) else 1


if __name__ == "__main__":
    sys.exit(main())
