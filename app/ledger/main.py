"""FastAPI app and routes only. Business logic lives in the other modules."""
from contextlib import asynccontextmanager
from datetime import date

import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from psycopg_pool import PoolTimeout
from pydantic import AwareDatetime, BaseModel

from . import clock, db, ingest, jobs, queries
from .config import settings


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.pool.open(wait=False)
    stop_jobs = jobs.start()
    yield
    stop_jobs.set()
    db.pool.close()


app = FastAPI(title="POS ledger", lifespan=lifespan)


def _retry_later(reason: str) -> JSONResponse:
    # Nothing was committed: the transaction rolled back. The terminal keeps its
    # events and retries; idempotent ingest makes the retry safe.
    return JSONResponse(
        status_code=503,
        headers={"Retry-After": "1"},
        content={"error": reason, "replica": settings.replica_id},
    )


@app.exception_handler(psycopg.errors.LockNotAvailable)
async def _lock_timeout(_req: Request, _exc: Exception):
    return _retry_later("lock_timeout")


@app.exception_handler(psycopg.errors.QueryCanceled)
async def _statement_timeout(_req: Request, _exc: Exception):
    return _retry_later("statement_timeout")


@app.exception_handler(psycopg.OperationalError)
@app.exception_handler(PoolTimeout)
async def _db_unavailable(_req: Request, _exc: Exception):
    return _retry_later("database_unavailable")


@app.post("/batches")
def post_batch(batch: ingest.Batch):
    if len(batch.events) > settings.batch_max_events:
        return JSONResponse(
            status_code=413,
            content={"error": "batch_too_large", "max_events": settings.batch_max_events},
        )
    return {"replica": settings.replica_id, "results": ingest.ingest_batch(batch.events)}


@app.get("/totals")
def get_totals(store_id: list[str] | None = Query(default=None)):
    return {"totals": queries.totals(store_id)}


@app.get("/stores/{store_id}/days/{day}")
def get_store_day(store_id: str, day: date):
    row = queries.store_day(store_id, day)
    if row is None:
        raise HTTPException(status_code=404, detail="no activity for this store-day")
    return row


@app.get("/stores/{store_id}/adjustments")
def get_adjustments(store_id: str):
    return {"adjustments": queries.adjustments(store_id)}


@app.get("/health")
def health():
    try:
        db.ping()
    except Exception as exc:  # any database failure means this replica cannot serve
        return JSONResponse(
            status_code=503,
            content={"status": "unavailable", "replica": settings.replica_id, "db": str(exc)},
        )
    return {"status": "ok", "replica": settings.replica_id, "db": "ok", "clock": settings.clock_mode}


# ---------- test mode only: these routes do not exist when CLOCK_MODE=real ----------

class ClockIn(BaseModel):
    now: AwareDatetime


def get_test_clock():
    with db.transaction() as conn:
        return {"now": clock.now(conn)}


def set_test_clock(body: ClockIn):
    with db.transaction() as conn:
        clock.set_test_now(conn, body.now)
    return {"now": body.now}


if settings.clock_mode == "test":
    app.add_api_route("/test/clock", get_test_clock, methods=["GET"])
    app.add_api_route("/test/clock", set_test_clock, methods=["POST"])
