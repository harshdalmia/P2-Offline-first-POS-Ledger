"""Rebuild read models from the event log, and prove the rebuild is exact.

totals is recomputed from `applications` alone: the booking decisions (day,
adjustment_of, kind, amount) were recorded when each event was applied, so a
rebuild needs no clock and gives the same answer every time.

  check    One REPEATABLE READ snapshot: recompute and compare with the live table.
           Read-only and lock-free, so ingest carries on while it runs.
  rebuild  Take the exclusive rebuild lock (ingest pauses briefly: every write holds
           the shared lock), then DELETE and refill in one transaction. DELETE, not
           TRUNCATE or ALTER, so concurrent readers keep reading the old rows until
           commit instead of blocking.

Usage:  python -m ledger.rebuild --check | --rebuild
"""
import argparse
import hashlib
import json
import sys

from . import db, locks

COLUMNS = ("store_id", "day", "sales", "returns", "voids", "net_sales", "adjustments", "giftcard_tender")

# Byte-order sort (COLLATE "C") so the hash never depends on the database locale.
_ORDER = 'ORDER BY store_id COLLATE "C", day'

_LIVE = f"SELECT {', '.join(COLUMNS)} FROM totals {_ORDER}"

_RECOMPUTED = f"""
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
    ) a
    {_ORDER}
"""

REBUILD_STATEMENT_TIMEOUT = "120s"   # a full rebuild may outlast the normal 5 s limit


def sha256_of(rows: list[tuple]) -> str:
    """SHA-256 over rows already sorted by (store, day): one line per row,
    fields joined by '|', dates as YYYY-MM-DD, integers in decimal, lines joined by '\\n'."""
    text = "\n".join("|".join(str(v) for v in row) for row in rows)
    return hashlib.sha256(text.encode()).hexdigest()


def check() -> dict:
    with db.transaction() as conn:
        # Both queries read the same snapshot, so a batch is either fully in both or in neither.
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        conn.execute(f"SET LOCAL statement_timeout = '{REBUILD_STATEMENT_TIMEOUT}'")
        live = conn.execute(_LIVE).fetchall()
        rebuilt = conn.execute(_RECOMPUTED).fetchall()
    diff = sorted(set(live) ^ set(rebuilt))
    return {
        "ok": live == rebuilt,
        "rows": len(live),
        "live_sha256": sha256_of(live),
        "rebuilt_sha256": sha256_of(rebuilt),
        "mismatches": [list(map(str, r)) for r in diff[:20]],
    }


def drop_and_rebuild() -> dict:
    with db.transaction() as conn:
        conn.execute(f"SET LOCAL statement_timeout = '{REBUILD_STATEMENT_TIMEOUT}'")
        locks.lock_rebuild_exclusive(conn)
        conn.execute("DELETE FROM totals")
        conn.execute(
            f"""INSERT INTO totals (store_id, day, sales, returns, voids, adjustments, giftcard_tender)
                SELECT store_id, day, sales, returns, voids, adjustments, giftcard_tender
                FROM ({_RECOMPUTED}) r"""
        )
        rows = conn.execute(_LIVE).fetchall()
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
