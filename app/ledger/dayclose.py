"""Background work that depends on time: the 02:00 day close and parked-return expiry.

Both run on every replica. They are safe to run concurrently and to repeat because
they take the same locks as ingest (locks.acquire) and every step is "do it if still
needed": a day is closed only if still open, a return is expired only if still parked.
Each unit of work is its own short transaction, so locks are held briefly.
"""
from datetime import timedelta

from . import booking, clock, db, locks
from .config import settings
from .ingest import take_parked

PARK_EXPIRY = timedelta(hours=settings.park_expiry_hours)
EXPIRY_BATCH = 500


def close_due_days() -> int:
    """Close every open store-day whose 02:00 cutoff has passed. Returns how many this call closed."""
    with db.pool.connection() as conn:
        today = booking.business_day(clock.now(conn))
        due = conn.execute(
            "SELECT store_id, day FROM store_days WHERE status = 'open' AND day < %s ORDER BY store_id, day",
            (today,),
        ).fetchall()
    closed = 0
    for store_id, day in due:
        with db.transaction() as conn:
            locks.acquire(conn, set(), lambda c: locks.Scope(stores={store_id}))
            closed += booking.close_day(conn, store_id, day, clock.now(conn))
    return closed


def expire_parked() -> int:
    """Book returns parked for longer than 48 h as unmatched refunds. Returns how many.

    The refund counts on the return's own day (or as an adjustment if that day is
    closed) with note unmatched_return. If its sale arrives later, the parked row is
    gone, so only the sale is applied.
    """
    with db.pool.connection() as conn:
        cutoff = clock.now(conn) - PARK_EXPIRY
        candidates = conn.execute(
            """SELECT p.event_id, p.ref_sale, p.store_id FROM parked p
               JOIN events e USING (event_id)
               WHERE e.type = 'return' AND p.parked_at <= %s
               ORDER BY p.parked_at, p.event_id LIMIT %s""",
            (cutoff, EXPIRY_BATCH),
        ).fetchall()
    if not candidates:
        return 0
    with db.transaction() as conn:
        # Same locks as ingest: the sale's row first, so a sale arriving right now either
        # released the return already or waits until we are done.
        locks.acquire(conn, {ref for _, ref, _ in candidates},
                      lambda c: locks.Scope(stores={store for _, _, store in candidates}))
        now = clock.now(conn)
        # Re-check under the locks: only rows that are still parked and still expired.
        returns, received_at = take_parked(
            conn, "event_id = ANY(%s) AND parked_at <= %s",
            ([eid for eid, _, _ in candidates], now - PARK_EXPIRY),
        )
        effects = []
        for r in returns:
            day, _ = booking.event_day(r.occurred_at, received_at[r.event_id])
            effects.append(booking.Effect(r.event_id, r.store_id, day, "return", r.amount, "unmatched_return"))
        booking.post(conn, effects, now)
    return len(effects)
