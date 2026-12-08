"""Replay: re-send 500 random events, twice. Every answer must be `duplicate`, both
replays must answer identically, and no row may be added anywhere."""
import random

import psycopg

from .check import Result, sha_of
from .common import DB_URL, http, post_until_acked
from .generate import Scenario

TABLES = ("events", "applications", "rejected_events", "parked", "card_entries", "loyalty_entries", "totals")


def counts() -> dict[str, int]:
    with psycopg.connect(DB_URL) as db:
        return {t: db.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in TABLES}


def replay(sc: Scenario, n: int = 500, seed: int = 99) -> Result:
    unique = {u.payload["event_id"]: u.payload for u in sc.uploads}
    picked = random.Random(seed).sample(sorted(unique), n)
    batches = [[unique[eid] for eid in picked[i:i + 100]] for i in range(0, n, 100)]

    rows_before, sha_before = counts(), sha_of(http.get("/totals").json()["totals"])
    first = [post_until_acked(b)["results"] for b in batches]
    second = [post_until_acked(b)["results"] for b in batches]
    rows_after, sha_after = counts(), sha_of(http.get("/totals").json()["totals"])

    statuses = {r["status"] for batch in first + second for r in batch}
    ok = statuses == {"duplicate"} and first == second and rows_before == rows_after and sha_before == sha_after
    return Result("replaying 500 random events changes nothing", ok,
                  f"answers: {sorted(statuses)}; identical both times: {first == second}; "
                  f"row counts unchanged: {rows_before == rows_after}; totals sha unchanged: {sha_before == sha_after}")
