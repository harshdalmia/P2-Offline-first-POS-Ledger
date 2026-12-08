# P2: Offline-first POS ledger with gift-card protection



Github Link :   https://github.com/harshdalmia/P2-Offline-first-POS-Ledger


The central ledger for a grocery chain whose terminals work offline for hours and
upload buffered events later. It ingests sales, returns, voids, gift-card
redemptions and loyalty events delivered at least once, duplicated, out of order and
up to 48 hours late. It turns them into exact store-day totals, with closed days
frozen, a hard limit on offline gift-card overspend, convergent loyalty balances,
and read models that rebuild from the event log with an identical SHA-256.

- Design: [P2 Offline-first POS Ledger Design.pdf](docs/P2%20Offline-first%20POS%20Ledger%20Design.pdf).
- Stack: Python 3.12, FastAPI, psycopg 3 with plain SQL (no ORM), Postgres 16, and
  two identical app replicas behind nginx.
- Scope: Level 1, Level 2, and the first Level 3 item (convergent loyalty with a
  negative-balance policy). Snapshots for fast rebuilds at 10 million events were cut;
  see [Known limits](#known-limits).

## How to run

```sh
docker compose up -d --build --wait
```

This starts Postgres, `app1`, `app2` and nginx.

| Service      | Host address                                           |
|--------------|--------------------------------------------------------|
| API (nginx)  | http://localhost:18080                                 |
| Postgres     | `postgresql://ledger:ledger@localhost:55432/ledger`    |
| app1, app2   | http://localhost:18081, http://localhost:18082 (direct, for chaos tests and diagnosis) |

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
The crash and stall tests (`-m chaos`) kill, freeze and restart containers.
`make test-fast` skips them, and `make chaos` runs only them.

## How to run the harness

The harness lives in `harness/`. It never imports app code: it uses HTTP, `docker compose`
and read-only SQL. It needs the stack on the test clock.

```sh
make up-test
make harness                          # or: python -m harness
python -m harness --events 20000 --no-chaos   # a quicker run
```

It generates a scenario, plays it hour by hour on the shared test clock with load and
chaos running, replays 500 events, checks every invariant against its own independent
calculation, and prints a pass/fail summary. Reports are written to `harness/out/`.

Output of the full run, on a laptop with Docker Desktop on Windows:

```
run 1208204521: 100000 uploads, 300 stores, 20 outages, 40 gift cards
timeline done in 510 s (123 hourly ticks); app1 killed with SIGKILL while uploads were in flight; tick 43: app1 restarted
PASS  replaying 500 random events changes nothing               answers: ['duplicate']; identical both times: True; row counts unchanged: True; totals sha unchanged: True
PASS  store-day totals match the harness checksum               1423 store-days, sha256 98f613b9978f8a72...
PASS  late events booked only as linked adjustments             11328 adjustments
PASS  closed days never changed                                 1422 closed store-days snapshotted at 02:00, re-read at the end
PASS  every event applied exactly once                          88214 unique events in the log, 85333 effects, uploads: {'applied': 88211, 'duplicate': 12002, 'conflict': 0}
PASS  nothing left parked whose sale exists                     stuck anywhere: 0; parked in this run: 0
PASS  no false exception flags                                  0 sales flagged
PASS  gift-card overspend <= H and every overspend flagged      40 cards at 2-5 offline stores, 109 leases, 213 offline redemptions; 31 cards overspent, max 2333 (H = 2500); all flagged
PASS  loyalty balances converge, debts flagged                  946 accounts, 248 in debt
PASS  drop-and-rebuild gives the same SHA-256                   1873 totals rows; before 091e49004ea907d9..., after 091e49004ea907d9..., harness-computed 091e49004ea907d9...; check before/after: True/True
PASS  totals queried at 50/s during ingest, never half a batch  24168 reads in 483 s = 50.0/s achieved; p50 109.9 ms, p95 392.2 ms, max 2394.0 ms; 1015 probe batches; partial seen: 0; read errors: 0

ALL INVARIANTS HOLD: 11/11 passed in 528 s
```

How the counts add up:
- **The 100,000 uploads** are 88,001 unique events plus 11,999 duplicate re-sends (12%).
- **213 more events** are offline gift-card redemptions, which the runner creates from
  the leases it is granted. That makes 88,214 unique events in the log and 100,213
  answers in total.
- **Only 88,211 of the unique events were answered `applied`.** The other 3 were in a
  batch that committed just before `app1` was killed, so the acknowledgement was lost.
  The terminal's retry answered `duplicate` (11,999 + 3 = 12,002), and the checker
  confirms each was applied exactly once.
- **The load is open loop.** A read is sent every 20 ms whether or not earlier replies
  are back, using 16 reader threads. The check fails if the achieved rate is under 98%
  of 50/s.

## Layout

```
app/ledger/
  main.py        routes only: validation, HTTP status codes
  config.py      settings from environment variables
  db.py          connection pool, per-connection timeouts, transaction helper
  clock.py       real clock, or the shared test clock
  locks.py       the one lock order: rebuild, sale_keys, stores, cards, loyalty accounts
  events.py      the event model and writes to the event log
  ingest.py      batch ingest: duplicates and conflicts, parking, release
  booking.py     effect of each event, business day, closed-day adjustments, day close
  dayclose.py    the 02:00 close job and parked-return expiry
  giftcards.py   issue, online redemption, leases, settlement, void restore
  loyalty.py     offline earns and burns, online burn, negative-balance policy
  queries.py     read endpoints (one SQL statement each)
  rebuild.py     rebuild check and drop-and-rebuild, SHA-256
  jobs.py        background job loop, run on both replicas
  errors.py      the one business-rejection error type
app/sql/schema.sql   tables, indexes and the guard triggers
tests/               pytest: concurrency, ordering, money and chaos tests
harness/             generator, runner (load and chaos), replay, independent checker
docs/                design document (PDF)
nginx/nginx.conf     load balancer
```

## What it does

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
- Gift cards:
  - `POST /giftcards`: issue, written as a `giftcard_issue` event; idempotent.
  - `POST /giftcards/{card}/redeem`: exact online redemption (409 `declined` if
    balance − escrow is short).
  - `POST /giftcards/{card}/leases`: offline allowance for one of the card's last 3 stores.
  - `POST /leases/{id}/settle`: release unused escrow, after uploading.
  - `GET /giftcards/{card}` and `GET /giftcards/overspent`.

  Offline spending arrives as `giftcard_redeem` events in batches. A void of a sale
  paid by gift card restores the card exactly once.
- Loyalty: `loyalty_earn` and `loyalty_burn` events (`account_id`, integer `points`)
  from terminals always apply.
  - `POST /loyalty/{account}/burn`: exact online burn (409 if the balance is short).
  - `GET /loyalty/{account}`: balance and debt.
  - `GET /loyalty/negative`: accounts in debt.
  - `GET /loyalty/{account}/policy-log`: the negative-balance policy's audit log. One
    append-only row each time the policy acts: a debt opened, changed or cleared by an
    upload (balance before and after, and the events that moved it), or an online burn
    refused because the account was in debt.
- Crash and stall safety:
  - a replica killed with `kill -9` mid-batch commits nothing;
  - a frozen replica loses its locks after 10 s;
  - a database outage gives `503`, and both replicas recover by themselves.
- Rebuild, run inside a replica:
  ```sh
  docker compose exec app1 python -m ledger.rebuild --check     # compare live totals with a rebuild
  docker compose exec app1 python -m ledger.rebuild --rebuild   # drop and rebuild totals
  ```
  Both print the SHA-256 of the totals table. `--check` exits 1 on any mismatch.

**Schema changes**: the schema is loaded only into an empty database volume. After
changing `schema.sql`, run `docker compose down -v` (or `make reset`) and start again.

## Key decisions and trade-offs

Why each choice was made, and which choices changed while building, and why.

**Exactly-once effects**
- **The database decides duplicates.** Each batch is one transaction. Its events are
  inserted with `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING`, and only the
  IDs returned as new produce effects. No separate dedupe store can disagree with the
  ledger, because the check and the effects commit together.
- **One global lock order, under READ COMMITTED:** rebuild lock, then `sale_keys` rows,
  store locks, gift-card rows and loyalty-account rows, each level sorted. Deadlocks
  cannot form, and every lock is visible in plain SQL. Chosen over SERIALIZABLE, which
  would need retry loops on every conflict.
  - *Changed:* the design's order had no gift-card level. A batch with redemptions for
    several cards could then deadlock, so card rows became level 4 when gift cards
    were built.
- **A row lock per sale (`sale_keys`), not only store locks.** A sale at store A and its
  return at store B take different store locks. Without a shared lock, each
  transaction can miss the other's uncommitted write and the return stays parked
  forever. A test removes only this lock and shows the race strands returns every run.
- **Real refunds are never rejected.** A return after a void, or refunds above the sale
  amount, are booked as they happened at the till and flagged for finance.

**Closed days and rebuilds**
- **Booking decisions are recorded, never recomputed.** `applications` stores each
  effect's day, `adjustment_of`, kind and amount. Totals are a sum over it, so a
  rebuild needs no clock and gives the same SHA-256 every time.
- **A day closes at its 02:00 cutoff, even if the job is late.**
  - *Changed:* at first only the background job closed days. Then whether a late event
    changed Monday depended on how quickly the job ran after 02:00, and a store with no
    Monday sales had no closed Monday to adjust. Now ingest closes a due day itself
    (the same idempotent close, under the store lock) before booking into it.
- **The closed-day trigger compares with the frozen total.** It does not reject every
  write. Any change after close is rejected, but a rebuild can still delete and refill
  the same value.
- **Clock correction uses the event's `received_at`**, not the time it is applied. A
  parked event released days later gets the same day it would have got on arrival.
- **Rebuilds use DELETE, not TRUNCATE**, so readers are never blocked. The check runs
  in one REPEATABLE READ snapshot, so it does not block ingest.

**Flags depend only on final state.** The sale exception, gift-card overspend and
loyalty debt are generated columns. Every arrival order gives the same flags, and no
code path can forget to set one.

**Gift cards**
- **Leases, not a per-card offline limit.** A per-card limit alone has no bound: $30 with
  a $25 limit at 5 offline stores overspends $95. A lease splits the offline
  allowance into escrow (reserved from the balance) and overcommit (Σ ≤ H), and online
  can spend only balance − escrow, so overspend ≤ H per card.
  - *The trade-off is customer friction:* with the default escrow of 0, each of a card's
    3 lease stores can spend only about $8.33 offline. Raising `GC_ESCROW` gives more
    offline spending power, at the cost of online balance held back.
- **Online redemption is one conditional UPDATE** (`balance - escrow >= x`), so two
  concurrent redemptions can never both pass.

**Loyalty**
- **The balance is a sum of entries**, so it converges in any arrival order.
- **Offline burns are always accepted** (the customer already has the reward). A
  negative balance is a debt, flagged from the final balance.
  - *Changed:* the brief says to "apply and *log*" the policy, and the flag alone does
    not record when the policy acted. An append-only `loyalty_policy_log` now records
    each debt opened, changed or cleared, and each online burn refused because of debt.

**Scope:** Postgres only (no Kafka), and no snapshots. The risk that remains is listed
under [Known limits](#known-limits).

## Problems found and fixed

Found by checking our own work against the brief and by tests built to break the design.

- **The load was not 50 reads/s.** One reader thread waited for each reply, so at about
  80 ms per reply it reached only about 12/s, while the report said 50/s. The reader is
  now open loop (a read every 20 ms, 16 threads so slow replies overlap). The report
  shows the achieved rate (50.0/s), and the check fails below 98% of the target.
- **Duplicates were not 12%.** They were 12% on top of the unique events (10.7% of all
  uploads), and the total could come out as 100,001. Now exactly 12% of exactly 100,000
  uploads are duplicates.
- **The lock-removed race test was too weak.** Without the lock it stranded only 0–3 of
  20 returns, so it could have passed by luck. All pairs shared two stores, and the
  store locks queued them one behind another. Each pair now gets its own stores, and
  9–11 of 20 returns are stranded every run.
- **The randomized gift-card test never pushed a card past zero.** A closure bug sent the
  same store's events every time. Fixed, and the test now also asserts that some cards
  really overspend, so it cannot pass by not testing.
- **Tests assumed two business days could be open at once.** That stopped being true when
  days started closing at 02:00. The three tests were rewritten to move the test clock,
  and they check the same rules as before.
- **Guard tests left raw rows in the read model.** The tests that attack the database
  triggers committed rows that bypassed ingest, which made the global rebuild check
  fail. They now run in a transaction that is always rolled back.

## Known limits

From the design's "Deliberately left out", with the risk that remains:
- **No terminal authentication.** Any client that reaches the API can upload events for
  any store. Fix: a secret per terminal and an HMAC-SHA256 signature on every batch.
- **One Postgres instance.** If it fails, uploads stop (terminals keep buffering, so
  sales are delayed, not lost). Fix: a standby with synchronous replication.
- **No Kafka.** Postgres takes the ingest load directly; an extreme reconnect burst
  from many terminals at once is capped by its throughput. Throughput was not tuned
  or measured beyond the harness.
- **Real terminal software is simulated by the harness**, including the offline lease
  rule. The ledger cannot stop a rogue terminal from spending beyond its lease: the
  spend is recorded and flagged, but then overspend is no longer bounded by H.
- **No line voids or refund to original tender.** Line voids are sent as returns, and
  returns of card-paid sales are refunded as cash. A whole-sale void restores the gift
  card but does not reverse the gift-card tender already in totals.
- **One timezone.** All stores are on IST.
- **No snapshots.** A rebuild recomputes from the whole log, so its time grows
  linearly with the log.

Found while building:
- **Online gift-card redemptions and loyalty burns are not idempotent.** They get
  server-generated event IDs, so a client that retries after a lost reply can redeem
  twice. Fix: accept a client request ID and use it as the event ID.
- **A lease must be settled only after its holder's redemptions are uploaded.**
  Settling first releases its escrow early and weakens the bound by that escrow. The
  default escrow is 0, so the default configuration is unaffected.
- **nginx keeps routing to a frozen replica** until its 30 s read timeout fails the
  request; open-source nginx has no active health checks. Terminals retry and the
  ledger stays correct, but uploads are delayed during a freeze.
- **Parked voids never expire.** A void has no amount of its own, so nothing is booked
  until its sale arrives; a void for a sale that never arrives stays parked.
- **A return that expired as unmatched is not counted against its sale** if the sale
  arrives later, so such a sale is never flagged as over-refunded.
- **Events are stored in canonical form**, the validated event with sorted keys,
  rather than as raw request bytes.

## What I would do with another week

1. **Terminal authentication:** per-terminal secrets, an HMAC on every batch, and a
   terminal allowed to upload only for its own store.
2. **Idempotency keys for online actions:** use a client-supplied request ID as the
   event ID for online redemptions and burns.
3. **Snapshots (the remaining Level 3 item):** checkpoint each read model at an
   application sequence number, rebuild from the latest snapshot plus the tail, and
   prove it on 10 million events.
4. **Throughput under reconnect storms:** load-test 2,400 terminals reconnecting at
   once, move ingest to `COPY`, partition `events` by month, and measure where the
   store locks start to queue.
5. **Availability:** Postgres with a synchronous standby, PgBouncer, and a proxy with
   active health checks (HAProxy or Envoy) to drop a frozen replica within seconds.
6. **Lease lifecycle:** time-limited leases that store servers renew, and settlement
   enforced after the holder's last upload instead of trusted.
7. **Operations:** metrics for parked count and age, lock waits, 503 rate and day-close
   lag, and a finance report endpoint for exceptions and overspent cards.
