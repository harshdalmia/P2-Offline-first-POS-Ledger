"""FastAPI app and routes only. Business logic lives in the other modules."""
from contextlib import asynccontextmanager
from datetime import date

import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from psycopg_pool import PoolTimeout
from pydantic import AwareDatetime, BaseModel, Field, StrictInt

from . import clock, db, giftcards, ingest, jobs, loyalty, queries
from .errors import Rejected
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


@app.exception_handler(Rejected)
async def _rejected(_req: Request, exc: Rejected):
    return JSONResponse(status_code=exc.status, content={"error": exc.code})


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


# ---------- gift cards ----------

class IssueIn(BaseModel):
    card_id: str = Field(min_length=1, max_length=64)
    store_id: str = Field(min_length=1, max_length=64)
    amount: StrictInt = Field(gt=0)


class RedeemIn(BaseModel):
    store_id: str = Field(min_length=1, max_length=64)
    amount: StrictInt = Field(gt=0)


class LeaseIn(BaseModel):
    store_id: str = Field(min_length=1, max_length=64)
    terminal_id: str | None = Field(default=None, max_length=64)


@app.post("/giftcards", status_code=201)
def issue_card(body: IssueIn):
    return giftcards.issue(body.card_id, body.store_id, body.amount)


@app.get("/giftcards/overspent")          # before /giftcards/{card_id}, so it is not read as a card ID
def overspent_cards():
    return {"cards": giftcards.overspent()}


@app.get("/giftcards/{card_id}")
def get_card(card_id: str):
    return giftcards.card(card_id)


@app.post("/giftcards/{card_id}/redeem")
def redeem_card(card_id: str, body: RedeemIn):
    return giftcards.redeem_online(card_id, body.store_id, body.amount)


@app.post("/giftcards/{card_id}/leases", status_code=201)
def grant_lease(card_id: str, body: LeaseIn):
    return giftcards.grant_lease(card_id, body.store_id, body.terminal_id)


@app.post("/leases/{lease_id}/settle")
def settle_lease(lease_id: int):
    return giftcards.settle_lease(lease_id)


# ---------- loyalty ----------

class BurnIn(BaseModel):
    store_id: str = Field(min_length=1, max_length=64)
    points: StrictInt = Field(gt=0)


@app.get("/loyalty/negative")               # before /loyalty/{account_id}
def accounts_in_debt():
    return {"accounts": loyalty.in_debt()}


@app.get("/loyalty/{account_id}")
def get_account(account_id: str):
    return loyalty.account(account_id)


@app.get("/loyalty/{account_id}/policy-log")
def get_policy_log(account_id: str):
    return {"log": loyalty.policy_log(account_id)}


@app.post("/loyalty/{account_id}/burn")
def burn_points(account_id: str, body: BurnIn):
    return loyalty.burn_online(account_id, body.store_id, body.points)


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
