"""FastAPI app and routes only. Business logic lives in the other modules."""
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from . import db
from .config import settings


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.pool.open(wait=False)
    yield
    db.pool.close()


app = FastAPI(title="POS ledger", lifespan=lifespan)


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
