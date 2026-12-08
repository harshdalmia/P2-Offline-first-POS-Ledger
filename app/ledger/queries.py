"""Read-side queries. Each is one SQL statement, so it reads one snapshot and can never
see half of a batch (a batch commits all its rows at once)."""
from datetime import date

from psycopg.rows import dict_row

from . import db

_TOTALS = """
    SELECT t.store_id, t.day, t.sales, t.returns, t.voids, t.net_sales, t.adjustments,
           t.giftcard_tender, COALESCE(d.status, 'open') AS status, d.closed_total
    FROM totals t LEFT JOIN store_days d USING (store_id, day)
"""


def totals(store_ids: list[str] | None) -> list[dict]:
    with db.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        if store_ids:
            cur.execute(_TOTALS + " WHERE t.store_id = ANY(%s) ORDER BY t.store_id, t.day", (store_ids,))
        else:
            cur.execute(_TOTALS + " ORDER BY t.store_id, t.day")
        return cur.fetchall()


def store_day(store_id: str, day: date) -> dict | None:
    """Totals and close status of one store-day. A closed day with no sales has status
    closed and zero totals; a day never seen returns None."""
    with db.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """SELECT k.store_id, k.day,
                      COALESCE(t.sales, 0) AS sales, COALESCE(t.returns, 0) AS returns,
                      COALESCE(t.voids, 0) AS voids, COALESCE(t.net_sales, 0) AS net_sales,
                      COALESCE(t.adjustments, 0) AS adjustments,
                      COALESCE(t.giftcard_tender, 0) AS giftcard_tender,
                      COALESCE(d.status, 'open') AS status, d.closed_total
               FROM (SELECT %(s)s::text AS store_id, %(d)s::date AS day) k
               LEFT JOIN totals t USING (store_id, day)
               LEFT JOIN store_days d USING (store_id, day)
               WHERE t.store_id IS NOT NULL OR d.store_id IS NOT NULL""",
            {"s": store_id, "d": day},
        )
        return cur.fetchone()


def adjustments(store_id: str) -> list[dict]:
    """Every effect booked into a later day because its own day was closed."""
    with db.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """SELECT event_id, day, adjustment_of, kind, amount, note
               FROM applications
               WHERE store_id = %s AND adjustment_of IS NOT NULL
               ORDER BY day, adjustment_of, event_id""",
            (store_id,),
        )
        return cur.fetchall()
