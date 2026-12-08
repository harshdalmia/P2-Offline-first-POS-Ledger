-- P2 offline-first POS ledger schema.
-- All money is bigint minor units. Loyalty is bigint points.
-- Groups follow docs/design.md: event log, coordination, read models.

-- ===================================================================
-- Event log: append-only, the only source of truth
-- ===================================================================

-- Every event as received: terminal uploads and server-generated online actions.
CREATE TABLE events (
    event_id      text        PRIMARY KEY,
    type          text        NOT NULL CHECK (type IN (
                      'sale', 'return', 'void',
                      'giftcard_issue', 'giftcard_redeem',
                      'loyalty_earn', 'loyalty_burn')),
    source        text        NOT NULL CHECK (source IN ('terminal', 'online')),
    store_id      text        NOT NULL,
    terminal_id   text,
    occurred_at   timestamptz NOT NULL,   -- the terminal's clock
    received_at   timestamptz NOT NULL,   -- the server's clock at ingest
    ref_sale      text,                   -- sale referenced by a return, void or gift-card redemption
    amount        bigint      CHECK (amount >= 0),
    card_id       text,
    account_id    text,
    points        bigint      CHECK (points >= 0),
    payload       jsonb       NOT NULL,   -- the event exactly as received
    payload_hash  text        NOT NULL    -- SHA-256 of the canonical payload
);
CREATE INDEX events_ref_sale ON events (ref_sale) WHERE ref_sale IS NOT NULL;
CREATE INDEX events_card ON events (card_id) WHERE card_id IS NOT NULL;
CREATE INDEX events_account ON events (account_id) WHERE account_id IS NOT NULL;

-- The booking decision for each event that affects store totals.
-- Recorded once, when the effect is applied; a rebuild reads it and never recomputes it.
CREATE TABLE applications (
    event_id       text        PRIMARY KEY REFERENCES events (event_id),
    store_id       text        NOT NULL,
    day            date        NOT NULL,  -- the business day the effect is booked to
    adjustment_of  date,                  -- the original (closed) day, when booked as an adjustment
    kind           text        NOT NULL CHECK (kind IN ('sale', 'return', 'void', 'giftcard_tender')),
    amount         bigint      NOT NULL CHECK (amount >= 0),  -- 0 for an event recorded with no effect
    note           text,                  -- duplicate_void, unmatched_return, clock_corrected
    applied_at     timestamptz NOT NULL
);
CREATE INDEX applications_store_day ON applications (store_id, day);

-- A second payload for an already-known event_id. The original is kept in events.
CREATE TABLE rejected_events (
    id            bigserial   PRIMARY KEY,
    event_id      text        NOT NULL,
    payload       jsonb       NOT NULL,
    payload_hash  text        NOT NULL,
    reason        text        NOT NULL,
    received_at   timestamptz NOT NULL
);

CREATE FUNCTION reject_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % rejected', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'restrict_violation';
END $$;

CREATE TRIGGER events_append_only
    BEFORE UPDATE OR DELETE ON events
    FOR EACH ROW EXECUTE FUNCTION reject_change();
CREATE TRIGGER events_no_truncate
    BEFORE TRUNCATE ON events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();
CREATE TRIGGER applications_append_only
    BEFORE UPDATE OR DELETE ON applications
    FOR EACH ROW EXECUTE FUNCTION reject_change();
CREATE TRIGGER applications_no_truncate
    BEFORE TRUNCATE ON applications
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();

-- ===================================================================
-- Coordination: locks and pending work
-- ===================================================================

-- One lockable row per sale ID. Ingest upserts and locks it (sorted) for a sale and
-- for every return, void or redemption that references it, so a sale and its
-- references are serialised even when they arrive at different stores.
-- It also holds what returns and voids need to know about the sale.
CREATE TABLE sale_keys (
    sale_id    text    PRIMARY KEY,
    arrived    boolean NOT NULL DEFAULT false,  -- the sale event itself has been applied
    store_id   text,                            -- the sale's store, day and amount, once arrived
    day        date,
    amount     bigint,
    voided     boolean NOT NULL DEFAULT false,  -- a void has cancelled the sale (only the first counts)
    returned   bigint  NOT NULL DEFAULT 0,      -- sum of applied returns against the sale
    -- Flag for finance. Depends only on the final set of events, never on arrival order.
    exception  boolean GENERATED ALWAYS AS
                   (arrived AND ((voided AND returned > 0) OR returned > amount)) STORED
);
CREATE INDEX sale_keys_exception ON sale_keys (sale_id) WHERE exception;

-- Returns and voids waiting for their sale. Deleted when released or expired.
CREATE TABLE parked (
    event_id   text        PRIMARY KEY REFERENCES events (event_id),
    ref_sale   text        NOT NULL,
    store_id   text        NOT NULL,
    parked_at  timestamptz NOT NULL
);
CREATE INDEX parked_ref_sale ON parked (ref_sale);
CREATE INDEX parked_parked_at ON parked (parked_at);

-- Business days per store. Closing freezes the day's net total.
CREATE TABLE store_days (
    store_id      text        NOT NULL,
    day           date        NOT NULL,
    status        text        NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
    closed_total  bigint,                 -- frozen net_sales, set when closed
    closed_at     timestamptz,
    PRIMARY KEY (store_id, day),
    CHECK ((status = 'open'   AND closed_total IS NULL     AND closed_at IS NULL)
        OR (status = 'closed' AND closed_total IS NOT NULL AND closed_at IS NOT NULL))
);

-- A closed day can never be reopened or have its frozen total changed.
CREATE FUNCTION store_days_frozen() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = 'closed' THEN
        RAISE EXCEPTION 'store day %/% is closed', OLD.store_id, OLD.day
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE INDEX store_days_open ON store_days (day) WHERE status = 'open';

CREATE TRIGGER store_days_closed_guard
    BEFORE UPDATE OR DELETE ON store_days
    FOR EACH ROW EXECUTE FUNCTION store_days_frozen();

-- Offline gift-card allowance held by a store (or terminal) for one card.
-- escrow is reserved from the card's balance; overcommit is the part beyond it.
-- Invariants: sum(escrow) <= available balance; sum(overcommit) <= H, per card.
CREATE TABLE leases (
    lease_id     bigserial   PRIMARY KEY,
    card_id      text        NOT NULL,
    store_id     text        NOT NULL,        -- the store the holder belongs to
    holder       text        NOT NULL,        -- the store, or a terminal (GC_LEASE_HOLDER)
    escrow       bigint      NOT NULL CHECK (escrow >= 0),
    overcommit   bigint      NOT NULL CHECK (overcommit >= 0),
    status       text        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'settled')),
    granted_at   timestamptz NOT NULL,
    settled_at   timestamptz
);
CREATE UNIQUE INDEX leases_one_active ON leases (card_id, holder) WHERE status = 'active';
CREATE INDEX leases_active_card ON leases (card_id) WHERE status = 'active';

-- ===================================================================
-- Read models: rebuilt from the log
-- ===================================================================

-- Store-day totals. net_sales is derived so it can never disagree with its parts.
-- Adjustments booked into a day are included in its columns and also shown separately.
CREATE TABLE totals (
    store_id         text   NOT NULL,
    day              date   NOT NULL,
    sales            bigint NOT NULL DEFAULT 0,
    returns          bigint NOT NULL DEFAULT 0,
    voids            bigint NOT NULL DEFAULT 0,
    net_sales        bigint GENERATED ALWAYS AS (sales - returns - voids) STORED,
    adjustments      bigint NOT NULL DEFAULT 0,  -- net effect of adjustments booked into this day
    giftcard_tender  bigint NOT NULL DEFAULT 0,  -- tender, not part of net_sales
    PRIMARY KEY (store_id, day)
);

-- A closed day's net_sales must always equal its frozen closed_total. This rejects
-- any change after close, but still allows a rebuild to delete and refill the same value.
-- AFTER trigger: the generated net_sales is only computed after BEFORE triggers run.
CREATE FUNCTION totals_closed_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    frozen bigint;
BEGIN
    SELECT closed_total INTO frozen
      FROM store_days
     WHERE store_id = NEW.store_id AND day = NEW.day AND status = 'closed';
    IF FOUND AND NEW.net_sales <> frozen THEN
        RAISE EXCEPTION 'store day %/% is closed: net_sales % <> closed total %',
            NEW.store_id, NEW.day, NEW.net_sales, frozen
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER totals_closed_day_guard
    AFTER INSERT OR UPDATE ON totals
    FOR EACH ROW EXECUTE FUNCTION totals_closed_guard();

-- Gift cards. balance = sum of card_entries. escrow = sum of active lease escrow,
-- kept here so online redemption is one conditional update on one row.
CREATE TABLE cards (
    card_id     text   PRIMARY KEY,
    balance     bigint NOT NULL DEFAULT 0,
    escrow      bigint NOT NULL DEFAULT 0 CHECK (escrow >= 0),
    -- The overspend flag: how far offline spending took the card below zero. Derived
    -- from the final balance only, so it is the same in every arrival order.
    overspend   bigint GENERATED ALWAYS AS (GREATEST(-balance, 0)) STORED
);
CREATE INDEX cards_overspent ON cards (card_id) WHERE overspend > 0;

CREATE TABLE card_entries (
    entry_id    text        PRIMARY KEY,  -- event_id, or <redemption_id>:restore
    card_id     text        NOT NULL,
    event_id    text        NOT NULL REFERENCES events (event_id),
    amount      bigint      NOT NULL      -- signed: + issue/restore, - redemption
);
CREATE INDEX card_entries_card ON card_entries (card_id);

-- Loyalty. balance = sum of loyalty_entries, updated in the same transaction.
-- Negative-balance policy: offline burns are always accepted, so a balance may go
-- below zero. The debt is flagged here, derived from the final balance only (never
-- from an intermediate state), so it is the same in every arrival order. Later earns
-- pay it off first; online burns are refused while balance < points.
CREATE TABLE loyalty_accounts (
    account_id  text   PRIMARY KEY,
    balance     bigint NOT NULL DEFAULT 0,
    debt        bigint GENERATED ALWAYS AS (GREATEST(-balance, 0)) STORED
);
CREATE INDEX loyalty_in_debt ON loyalty_accounts (account_id) WHERE debt > 0;

-- Audit log of the negative-balance policy acting: when an upload opened, changed or
-- cleared a debt, and when an online burn was refused because the account was in debt.
-- History in arrival order (like applications), so append-only and never rebuilt; the
-- debt flag itself is the generated column above, from the final balance only.
CREATE TABLE loyalty_policy_log (
    id              bigserial   PRIMARY KEY,
    account_id      text        NOT NULL,
    action          text        NOT NULL CHECK (action IN
                        ('debt_opened', 'debt_changed', 'debt_cleared', 'online_burn_refused')),
    balance_before  bigint      NOT NULL,
    balance_after   bigint      NOT NULL,
    points          bigint,                       -- the refused burn, for online_burn_refused
    event_ids       text[]      NOT NULL DEFAULT '{}',  -- the entries that moved the balance
    logged_at       timestamptz NOT NULL
);
CREATE INDEX loyalty_policy_log_account ON loyalty_policy_log (account_id, id);
CREATE TRIGGER loyalty_policy_log_append_only
    BEFORE UPDATE OR DELETE ON loyalty_policy_log
    FOR EACH ROW EXECUTE FUNCTION reject_change();
CREATE TRIGGER loyalty_policy_log_no_truncate
    BEFORE TRUNCATE ON loyalty_policy_log
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();

CREATE TABLE loyalty_entries (
    entry_id    text   PRIMARY KEY REFERENCES events (event_id),  -- the event_id
    account_id  text   NOT NULL,
    points      bigint NOT NULL                                   -- signed: + earn, - burn
);
CREATE INDEX loyalty_entries_account ON loyalty_entries (account_id);

-- ===================================================================
-- Test support: used only when CLOCK_MODE=test
-- ===================================================================

-- The shared "now" for both replicas in test mode. One row, moved by the harness.
CREATE TABLE test_clock (
    id   boolean     PRIMARY KEY DEFAULT true CHECK (id),
    now  timestamptz NOT NULL
);
INSERT INTO test_clock (now) VALUES ('2026-01-05 23:00:00+05:30');
