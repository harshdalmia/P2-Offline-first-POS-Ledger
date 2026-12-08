# P2: Offline-first POS ledger with gift-card protection

The central ledger for a grocery chain whose terminals work offline for hours and
upload buffered events later. It ingests sales, returns, voids, gift-card
redemptions and loyalty events delivered at least once, duplicated, out of
order and up to 48 hours late. It turns them into exact store-day totals, with
closed days frozen, a hard limit on offline gift-card overspend, and read models
that can be rebuilt from the event log.

Design: [docs/design.md](docs/design.md).

Stack: Python 3.12, FastAPI, psycopg 3 with plain SQL (no ORM), Postgres 16, and two
identical app replicas behind nginx.

## How to run

```sh
docker compose up -d --build --wait
```

This starts Postgres, `app1`, `app2` and nginx.

| Service      | Host address                                           |
|--------------|--------------------------------------------------------|
| API (nginx)  | http://localhost:18080                                 |
| Postgres     | `postgresql://ledger:ledger@localhost:55432/ledger`    |

Check it: `curl http://localhost:18080/health`. The answer names the replica that served it.

Stop it with `docker compose down`. Add `-v` to also delete the database.

## How to test

The tests run against the running stack.

```sh
make dev-deps   # once: pytest, httpx, psycopg
make test
```

Without `make` (for example on Windows):

```sh
python -m pip install -r requirements-dev.txt
python -m pytest -q tests
```

## Layout

```
app/ledger/   application code (routes in main.py, logic in the other modules)
app/sql/      schema
tests/        unit, integration and concurrency tests
harness/      generator, load, chaos and replay scripts, independent checker (never imports app/)
docs/         design document
nginx/        load balancer config
```

## Progress

**Works now**
- `docker compose up` starts Postgres (with a health check), two app replicas and nginx.
- `GET /health` on every replica checks the database and reports which replica answered.
  It returns 503 if the database cannot be reached.
- Settings come from environment variables (see `app/ledger/config.py`).

**Not built yet**
- Schema and database safety (Step 1)
- Ingest with duplicate handling (Step 2)
- Returns, voids and parking (Step 3)
- Business day, day close, adjustments and expiry (Step 4)
- Queries and rebuild (Step 5)
- Gift cards (Step 6)
- Loyalty (Step 7)
- Crash and stall safety (Step 8)
- Harness (Step 9)

## Step notes

### Step 0: Skeleton

**Built**: compose file, app image, nginx round-robin over `app1` and `app2`, `/health`,
settings from the environment, Makefile.

**Decisions**
- nginx listens on host port 18080 and Postgres on 55432, so the stack does not
  clash with a local Postgres or another service on 8080.
- Both replicas use the same image and differ only in `REPLICA_ID`. Every replica
  is identical: no leader and no special job runner.
- The app health check waits until the replica can reach the database, and nginx
  starts only after both replicas are healthy.
- nginx retries on the other replica only when it cannot connect or the connection
  times out. Retrying `POST /batches` is safe because ingest will be idempotent by
  event ID (Step 2).

**Tested** (`tests/test_health.py`)
- Health through nginx returns 200 with `db: ok`.
- 20 requests through nginx reach both `app1` and `app2`.
