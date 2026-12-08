"""The background job loop. Every replica runs it; the jobs are safe to run twice."""
import logging
import threading

from . import dayclose
from .config import settings

log = logging.getLogger("ledger.jobs")


def run_once() -> None:
    for job in (dayclose.close_due_days, dayclose.expire_parked):
        try:
            job()
        except Exception:  # a failed run is retried on the next tick (or by the other replica)
            log.exception("job %s failed", job.__name__)


def start() -> threading.Event:
    """Start the loop in a daemon thread. Set the returned event to stop it."""
    stop = threading.Event()

    def loop() -> None:
        while not stop.wait(settings.job_interval_seconds):
            run_once()

    threading.Thread(target=loop, name="ledger-jobs", daemon=True).start()
    return stop
