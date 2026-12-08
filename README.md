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
  The schema in `app/sql/schema.sql` is applied automatically on first start.
- `GET /health` on every replica checks the database and reports which replica answered.
  It returns 503 if the database cannot be reached.
- Settings come from environment variables (see `app/ledger/config.py`).
- The database protects itself:
  - `events` and `applications` are append-only (UPDATE, DELETE and TRUNCATE are rejected by triggers).
  - a closed day's `net_sales` can never differ from its frozen `closed_total`.
  - a closed `store_days` row cannot be reopened or changed.
- Every app connection carries `idle_in_transaction_session_timeout=10s`,
  `statement_timeout=5s` and `lock_timeout=3s`. Lock or statement timeouts and an
  unreachable database become `503` with `Retry-After`.

**Schema changes**: the schema is loaded only into an empty database volume. After
changing `schema.sql`, run `docker compose down -v` (or `make reset`) and start again.

**Not built yet**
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

### Step 1: Schema and database safety

**Built**: every table in the design's data model (`app/sql/schema.sql`), database
guards, the pool with timeouts, the `transaction()` helper, and the 503 mapping.

**Decisions**
- **Guards live in the database, not only in Python.** Triggers keep `events` and
  `applications` append-only, including against `TRUNCATE`, so a bug in any code
  path cannot rewrite history.
- **`net_sales` is a generated column** (`sales - returns - voids`), so it can never
  disagree with its parts.
- **Closed-day guard compares with the frozen value.** It does not simply reject
  every write. A closed day's `net_sales` must always equal
  `store_days.closed_total`, which rejects any change after close but still lets a
  full rebuild delete and refill the same value. The trigger runs AFTER the write,
  because generated columns are computed only after BEFORE triggers.
- **Gift-card tender is outside the frozen total.** It is tender, not sales, as the
  design says.
- **Flags are columns, not a new table.** The design's data model has no flags
  table, so each flag lives on the row it describes: `applications.note`
  (`duplicate_void`, `unmatched_return`) and `cards.overspend`. Later steps add
  sale-level exception flags to `sale_keys`.
- **Timeouts are set as connection startup options.** Every pooled connection has
  them from the first statement, and nothing can forget to set them.
- **Tests never reset the database.** The log rejects TRUNCATE, so each test uses its
  own unique store, sale and event IDs.

**Tested** (`tests/test_schema.py`)
- UPDATE, DELETE and TRUNCATE on `events` and `applications` fail, and the row is unchanged.
- On a closed day, changing sales, returns or voids fails. Deleting the row and
  re-inserting a different total fails. Delete-and-refill with the same total succeeds.
  Changing gift-card tender is allowed.
- A closed `store_days` row cannot be reopened, changed or deleted.
- App connections report the three timeouts (`10s`, `5s`, `3s`).
- While another session holds a row lock, an app transaction gives up after about 3 s
  with `LockNotAvailable`, and the API turns that into `503` with `Retry-After: 1`.
- A connection that stays idle inside a transaction while holding a lock is killed
  after 10 s. The lock is free again and its uncommitted write is rolled back. This
  simulates a frozen replica.
