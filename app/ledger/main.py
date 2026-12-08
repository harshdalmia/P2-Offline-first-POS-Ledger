"""FastAPI app and routes only. Business logic lives in the other modules."""
from contextlib import asynccontextmanager

import psycopg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from psycopg_pool import PoolTimeout

from . import db, ingest
from .config import settings


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.pool.open(wait=False)
    yield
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


@app.get("/health")
def health():
    try:
        db.ping()
    except Exception as exc:  # any database failure means this replica cannot serve
        return JSONResponse(
            status_code=503,
            content={"status": "unavailable", "replica": settings.replica_id, "db": str(exc)},
        )
    return {"status": "ok", "replica": settings.replica_id, "db": "ok"}
