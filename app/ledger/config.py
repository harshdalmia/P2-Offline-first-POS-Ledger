"""Settings read once from environment variables. Defaults follow the design document."""
import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    replica_id: str
    database_url: str
    clock_mode: str              # "real" or "test"
    batch_max_events: int
    # Per-connection safety timeouts (milliseconds)
    idle_in_tx_timeout_ms: int
    statement_timeout_ms: int
    lock_timeout_ms: int
    # Business day
    store_timezone: str
    day_cutoff_hour: int         # the business day closes at 02:00 local time
    future_skew_minutes: int     # only timestamps further in the future are corrected
    park_expiry_hours: int       # a parked return becomes an unmatched refund after this
    job_interval_seconds: float  # how often each replica runs day close and expiry
    # Gift cards
    gc_overspend_limit_h: int    # H, in minor units
    gc_lease_stores: int
    gc_escrow: int               # escrow part of a lease, in minor units
    gc_lease_holder: str         # "store" or "terminal"


def load() -> Settings:
    clock_mode = os.environ.get("CLOCK_MODE", "real")
    if clock_mode not in ("real", "test"):
        raise ValueError(f"CLOCK_MODE must be 'real' or 'test', got {clock_mode!r}")
    holder = os.environ.get("GC_LEASE_HOLDER", "store")
    if holder not in ("store", "terminal"):
        raise ValueError(f"GC_LEASE_HOLDER must be 'store' or 'terminal', got {holder!r}")
    return Settings(
        replica_id=os.environ.get("REPLICA_ID", "local"),
        database_url=os.environ.get(
            "DATABASE_URL", "postgresql://ledger:ledger@localhost:55432/ledger"
        ),
        clock_mode=clock_mode,
        batch_max_events=_int("BATCH_MAX_EVENTS", 500),
        idle_in_tx_timeout_ms=_int("IDLE_IN_TX_TIMEOUT_MS", 10_000),
        statement_timeout_ms=_int("STATEMENT_TIMEOUT_MS", 5_000),
        lock_timeout_ms=_int("LOCK_TIMEOUT_MS", 3_000),
        store_timezone=os.environ.get("STORE_TIMEZONE", "Asia/Kolkata"),
        day_cutoff_hour=_int("DAY_CUTOFF_HOUR", 2),
        future_skew_minutes=_int("FUTURE_SKEW_MINUTES", 5),
        park_expiry_hours=_int("PARK_EXPIRY_HOURS", 48),
        job_interval_seconds=float(os.environ.get("JOB_INTERVAL_SECONDS", 1)),
        gc_overspend_limit_h=_int("GC_OVERSPEND_LIMIT_H", 2_500),
        gc_lease_stores=_int("GC_LEASE_STORES", 3),
        gc_escrow=_int("GC_ESCROW", 0),
        gc_lease_holder=holder,
    )


settings = load()
