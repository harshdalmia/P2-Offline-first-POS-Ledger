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

Tests and the harness need the **shared test clock**: start the stack with
`CLOCK_MODE=test`. In that mode "now" lives in the database, shared by both
replicas, and `POST /test/clock` can move it. That route does not exist with the
real clock.

```sh
make dev-deps   # once: pytest, httpx, app dependencies
make up-test    # CLOCK_MODE=test docker compose up -d --build --wait
make test
```

Without `make` (for example on Windows):

```sh
python -m pip install -r requirements-dev.txt
CLOCK_MODE=test docker compose up -d --build --wait        # bash
$env:CLOCK_MODE="test"; docker compose up -d --build --wait  # PowerShell
python -m pytest -q
```

The test suite stops at once with a message if the stack is running on the real clock.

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
- `POST /batches` ingests sales idempotently on both replicas (one transaction per
  batch, at most 500 events) and books them to `totals` on their business day
  (IST, 02:00 cutoff). Each event gets a result: `applied`, `duplicate` or `conflict`.

  ```sh
  curl -X POST http://localhost:18080/batches -H 'Content-Type: application/json' -d '{"events": [
    {"event_id": "e-101", "type": "sale", "store_id": "store-12", "terminal_id": "t1",
     "occurred_at": "2026-01-05T21:00:00+05:30", "amount": 1250}]}'
  ```
- Returns and voids (`ref_sale` = the sale's event ID). A return or void whose sale has
  not arrived is parked in `parked` and applied in the same transaction as the sale
  when it arrives, even if it was sent from another store. A return books on its own
  store and business day. The first void cancels the full sale on the sale's store
  and day. Later voids book with zero effect and `note = duplicate_void`.
  `sale_keys.exception` flags a sale that has both a void and a return, or refunds
  above its amount.
- Business day and day close.
  - **Business day:** IST, 02:00 to 02:00. A terminal timestamp more than 5 minutes
    ahead of the server is replaced by the server's time and flagged `clock_corrected`.
  - **Day close:** a background job on both replicas closes every day whose 02:00
    cutoff has passed and freezes its net total.
  - **Late events:** an event for a closed day is booked into the store's current open
    day as an adjustment (`applications.adjustment_of` = original day,
    `totals.adjustments` = its net effect).
  - **Parked-return expiry:** a return still parked after 48 h is booked as an
    unmatched refund (`note = unmatched_return`).
- Test clock (`CLOCK_MODE=test`): `GET` and `POST /test/clock`.
- Queries:
  - `GET /totals?store_id=A&store_id=B`: all totals, or those stores, with close status.
  - `GET /stores/{store}/days/{day}`: one store-day.
  - `GET /stores/{store}/adjustments`: late effects and the closed day each one belongs to.
- Rebuild, run inside a replica:
  ```sh
  docker compose exec app1 python -m ledger.rebuild --check     # compare live totals with a rebuild
  docker compose exec app1 python -m ledger.rebuild --rebuild   # drop and rebuild totals
  ```
  Both print the SHA-256 of the totals table. `--check` exits 1 on any mismatch.

**Schema changes**: the schema is loaded only into an empty database volume. After
changing `schema.sql`, run `docker compose down -v` (or `make reset`) and start again.

**Not built yet**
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

### Step 2: Ingest with duplicates

**Built**
- `POST /batches` with validation and the 500-event cap (larger batches get `413`).
- Duplicate and conflict detection, with one result per event.
- The lock-order helper (`locks.py`).
- Business day and posting to `applications` and `totals` (`booking.py`).

**Decisions**
- **Duplicates are decided by the database, not by a read-then-write check.** The
  whole batch is inserted in one `INSERT ... ON CONFLICT (event_id) DO NOTHING
  RETURNING event_id`. Only the returned IDs are new, and only new events produce
  effects. If two replicas insert the same ID at once, Postgres makes the second
  wait for the first to commit and then skip it.
- **Duplicate or conflict is decided by payload hash.** The hash is SHA-256 of the
  canonical form of the validated event: sorted keys, no whitespace, `None` fields
  dropped. Key order or formatting differences are still duplicates. A different
  amount, store or time is a conflict: the original is kept, and the new payload goes
  to `rejected_events` for investigation.
- **An invalid event rejects the whole batch with `422`.** Examples: a float amount,
  a missing timezone, an unknown field. The terminal's batch is then all-or-nothing,
  like its transaction.
- **One sorted lock order, used for every write** (`locks.acquire`):
  1. the shared rebuild lock
  2. `sale_keys` rows, upserted and locked sorted by sale ID (a sale locks its own ID)
  3. store advisory locks, sorted by the lock key itself (`hashtext(store_id)`), so
     two stores whose hashes collide still keep one global order
- **Set-based SQL.** Events, applications and totals are written with one `unnest`
  statement each. Totals are aggregated per (store, day) in Python, then upserted in
  sorted key order.
- **`occurred_at` must carry a UTC offset**, and amounts must be integers. Money is
  never a float anywhere.

**Tested** (`tests/test_ingest.py`)
- The same 50-event batch sent 6 times at the same moment from threads, spread over
  both replicas: every event applied exactly once, totals counted once, 50 event rows
  and 50 application rows.
- Twelve batches with the same events and stores in different shuffled orders, sent at
  once: all return 200 with no deadlock, and each event is applied exactly once.
- A replay returns `duplicate` with totals unchanged. The same ID with a different
  amount returns `conflict`: the original is kept, the new payload is in
  `rejected_events`, and the original still replays as `duplicate`.
- Duplicates and conflicts inside one batch, and reordered JSON keys.
- 501 events return `413` and nothing is stored. 500 events are accepted.
- Invalid events (float or string amount, zero or negative amount, no timezone,
  unknown type or field) and empty batches return `422`, and nothing is stored.
- Business-day edges: 01:59:59 IST belongs to the previous day, 02:00 to the new day,
  and UTC timestamps are converted to IST.

**Test speed**: the tests share one `httpx.Client`. Creating a client per request
cost about 1 s each on Windows (a new SSL context every time).

### Step 3: Returns, voids and parking

**Built**
- `return` and `void` events, with per-type validation: a return needs an amount and
  `ref_sale`; a void needs `ref_sale` and must not carry an amount.
- Parking, and release when the sale arrives.
- Cross-store returns and voids.
- The void rules and the exception flag.

**Decisions**
- **The rules are a pure function, `booking.resolve(sales, events)`.** It decides each
  event's effect from the locked sale state, with no SQL inside. `ingest.py` only
  loads the state, releases or parks events, and writes back. Sales in a batch are
  resolved before returns and voids, so a return sent in the same batch as its sale
  applies at once.
- **Totals do not depend on arrival order.**
  - A return always books its own amount on its own store and business day.
  - Exactly one void books the full sale amount on the sale's store and day.
  - Which void is "first" can vary by order, but only its zero-effect twin's note
    differs, never the totals.
- **Real refunds are never rejected.** A return after a void, or returns above the
  sale amount, are still booked and are flagged instead.
- **The exception flag is a generated column** on `sale_keys`:
  `arrived AND ((voided AND returned > 0) OR returned > amount)`. It depends only on
  the final set of events, so it is the same in every arrival order, and nothing has
  to remember to set it.
- **Lock order with data-dependent stores.** Some stores a batch writes to are only
  known after its `sale_keys` rows are locked: the store of a parked return that a
  sale releases, and the sale's store for a void. So `locks.acquire` takes a
  `stores_for` callback that it calls after locking the rows. While those rows are
  locked, nothing can be parked or released for those sales, so the answer cannot
  change, and the lock order stays in one function.
- **Why the `sale_keys` row lock matters** (READ COMMITTED). A sale at store A and its
  return at store B take different store locks. Without a shared row lock:
  - the return's transaction sees "sale not arrived" and parks;
  - at the same time, the sale's transaction sees "nothing parked" (the park is not
    committed yet);
  - both commit, and the return is stuck forever.

  Locking the sale's `sale_keys` row in both transactions puts them in order. The
  test below shows the failure really happens when that one lock is removed.

**Tested** (`tests/test_parking.py`)
- Worked examples: void `v-7` before sale `s-40` gives a net of 0; return `r-9` before
  sale `s-55` is parked, then applied, giving a net of 700.
- A return and its sale in the same batch, with the return listed first.
- Cross-store and next-day: the return books on store B's next day, and the void
  cancels the sale on store A's sale day.
- 1 sale, 2 returns and 2 voids in all 120 arrival orders, each event in its own
  batch, all give the same:
  - totals on both days
  - sale flags (`arrived`, `voided`, `returned`, `exception`)
  - void effects (one of 1,000, one `duplicate_void` of 0)
  - nothing parked
- The over-refund flag is the same in every order: a partial return gives no flag,
  refunding exactly the sale gives no flag, refunding more is flagged.
- Cross-store race over HTTP: 100 sale/return pairs, each pair sent at the same moment
  through both replicas. Nothing is left parked, and both stores' totals are exact.
- The same race in-process, with a 200 ms slow commit so both transactions overlap,
  run twice:
  - with the `sale_keys` row lock, nothing is stuck;
  - with only that lock removed (monkeypatched), returns are stranded every run:
    about half of the 20 pairs (9–11 measured in three runs).
- Validation: a return without an amount or `ref_sale`, and a void with an amount, get `422`.

### Step 4: Business day, day close, adjustments and expiry

**Built**
- `clock.py`: the real clock, or the shared test clock.
- Future-timestamp correction.
- Day close (`booking.close_day`, the `dayclose.close_due_days` job).
- Adjustments into the current open day.
- Parked-return expiry (`dayclose.expire_parked`).
- The background job loop on both replicas (`jobs.py`, every 1 s).

**Decisions**
- **No event can land in a day after its 02:00 cutoff, however late the job is.** If
  ingest books into a day that is due but not yet closed, it first runs the same
  idempotent `close_day` under the store lock it already holds, then books the event as
  an adjustment. Otherwise whether a late event changed Monday would depend on how
  quickly the job ran after 02:00, and a store with no Monday sales would have no
  closed Monday to adjust. The job still closes days proactively, so they are reported
  without traffic.
- **One close statement:** `INSERT ... ON CONFLICT DO UPDATE ... WHERE status = 'open'`.
  It is idempotent, closes a day with no row at 0, and returns whether this call was
  the one that closed it. With the store lock held, a close and a batch for the same
  store are strictly ordered.
- **Clock correction uses the event's own `received_at`**, not the time it is applied.
  A parked event released days later gets the same day it would have got on arrival,
  so the decision does not depend on timing.
- **Every timestamp comes from `clock.now`, never from SQL `now()`.** This covers
  `received_at`, `parked_at`, `applied_at` and `closed_at`. In test mode the whole
  ledger, including expiry, follows the test clock.
- **Expiry re-checks under the locks.** The job picks candidates without locks, then
  takes the same locks as ingest (`sale_keys` row first) and deletes only rows that
  are still parked and still expired. A sale arriving at the same moment either
  released the return first, or waits and then finds nothing parked.
- **An expired return counts once, as an unmatched refund.** If its sale arrives later,
  only the sale is applied. `sale_keys.returned` does not include it, so the sale is
  not flagged.
- **Parked voids do not expire.** A void has no amount of its own, so there is nothing
  to book until its sale arrives.

**Tests changed in this step.** Three earlier tests assumed two business days could
be open at once. That stops being true once a day closes at its cutoff. Each now
moves the test clock, and checks the same rule as before:
- `test_sales_land_on_their_business_day` posts each sale while its day is still open.
- `test_return_books_on_its_own_store_and_day_void_on_the_sales` now expects the void
  of a Monday sale, made on Tuesday, as an adjustment on Tuesday linked to Monday.
- The 120-order test keeps its events within one day.

**Tested** (`tests/test_dayclose.py`)
- Worked example: a Monday 21:00 sale of 450 arrives Tuesday 09:00, after the job
  closed Monday at 1,000. Monday is unchanged, and Tuesday has +450 sales and +450
  adjustments, linked to Monday.
- A late sale for a store with no Monday row: ingest closes Monday at 0 itself and
  books an adjustment. A late return and void become negative adjustments.
- Day close during ingest:
  - 8 senders post 60 Monday batches while the clock crosses 02:00;
  - batches land on both sides;
  - Monday net + Tuesday adjustments equals every sale exactly once (600 applications);
  - Monday's frozen total stays fixed after a further late sale.
- Eight closers on the same day at once: exactly one closes it. The close job on 8
  threads plus both replicas closes 30 due days with the right totals.
- Expiry: a return is still parked at 47 h 59 min, and booked as `unmatched_return`
  at 48 h (an adjustment, since its day is closed). The sale arriving later is applied
  alone, with no return counted against it.
- Expiry racing late sales: 20 sales arrive while expiry runs on 6 threads and both
  replicas. Every return is booked exactly once, nothing stays parked, and the refund
  total is exact.
- A sale 4 minutes ahead is trusted; one 2 days ahead is booked on the server's day
  and flagged.
- `/test/clock` moves both replicas, and the route does not exist with `CLOCK_MODE=real`.
- Replica logs after the full run: no job errors and no 500s.

### Step 5: Queries and rebuild

**Built**
- Query endpoints (`queries.py`).
- `rebuild.py`: check mode, drop-and-rebuild mode, the SHA-256 of `totals`, and the
  `python -m ledger.rebuild` command.

**Decisions**
- **Totals are rebuilt from `applications` alone.** Day, `adjustment_of`, kind and
  amount were recorded when each event was applied, so a rebuild reads decisions and
  never re-decides them with a clock. Running it again gives the same rows.
- **Check mode is one REPEATABLE READ, read-only transaction.** It recomputes totals
  and compares them with the live table in the same snapshot. Since every batch
  commits its applications and totals together, the two always agree in a snapshot.
  It takes no locks, so ingest is not slowed.
- **Drop-and-rebuild takes the exclusive rebuild lock**, which every write holds in
  shared mode. In-flight batches finish, new ones wait (well inside the 3 s lock
  timeout), then it runs DELETE and refill in one transaction. No TRUNCATE or ALTER:
  readers keep seeing the old rows until commit instead of blocking.
- **Rebuilding a closed day goes through the same trigger.** The refilled `net_sales`
  must equal the frozen `closed_total`, so a rebuild that disagreed with a reported
  day would fail loudly instead of silently changing it.
- **The SHA-256 format is fixed:** rows sorted by `(store_id COLLATE "C", day)`, one
  line per row, fields
  `store|day|sales|returns|voids|net_sales|adjustments|giftcard_tender` (dates as
  `YYYY-MM-DD`, integers in decimal), lines joined by `
`. The harness can recompute
  it from `GET /totals` without app code.
- **Each query is one SQL statement**, so it reads one snapshot and can never return
  part of a batch.
- **Earlier tests now roll back their raw rows.** The Step 1 guard tests insert rows
  directly into `totals` and `applications` to attack the triggers. They now run in a
  transaction that is always rolled back, with each expected failure in a savepoint,
  so those rows never reach the read model the rebuild check compares. The assertions
  are unchanged.

**Tested** (`tests/test_rebuild.py`)
- Store-day, adjustments and totals queries return the right values and close status.
  An unknown store-day returns `404`.
- No half batch: every batch adds 50 to store A and 50 to store B. Over 150 reads of
  `/totals` while 4 senders ingest, A always equals B and is always a multiple of 50.
- The rebuild check passes in 15 snapshots taken while 4 senders ingest, and the live
  hash changes between them, so ingest really moved on.
- Drop-and-rebuild twice gives the same SHA-256 as before the rebuild, and the check
  still passes.
- Drop-and-rebuild 3 times during ingest: every batch returns 200 (paused, never
  failed), and the check passes afterwards.
- A deliberately corrupted totals row is reported by the check and repaired by a rebuild.
- The SHA-256 text format is pinned. `python -m ledger.rebuild --check` works from the
  command line.
- After the full suite, inside a replica: `--check` reports `ok` over 534 rows, and
  `--rebuild` gives the identical SHA-256.
