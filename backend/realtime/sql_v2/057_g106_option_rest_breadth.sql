-- G106 RB (docs/g106/G106_REST_BREADTH_DESIGN_20261124.md): REST as a first-class detector input beside the stream.
--
-- The stream carries ~600 of ~28,000 in-scope contracts (Nov 24: 80-84 % of 5-minute chain volume traded outside the
-- bound set). Four relations make the REST path reproducible:
--
-- rt.option_breadth_observations  versioned chain observations. rt.option_breadth_current keeps one row per contract,
--     replaced at each capture, so a 5-minute change could only be worked out in memory. Here one row is appended per
--     contract and capture when the contract's day block changed (day volume or day.last_updated) or the contract is
--     first seen in the session; an unchanged contract's state at a later capture is its newest earlier row. The quote
--     on a row is the quote at that capture.
-- rt.option_rest_trade_batches    one row per targeted REST trade pass, written once, when the pass commits. A reader
--     may only use batches with committed_at at or before its own freeze time; a later batch never changes an earlier
--     one (late arrivals produce a later activity revision).
-- rt.option_rest_trades           raw provider executions as received (replay evidence). The key is the provider's own
--     execution identity plus price, size and correction, independent of the batch that fetched it: a repeated
--     delivery is not stored twice; two different bodies for one identity are both kept and neither is aggregated.
--     first_batch_sequence is the first batch that saw the row, so a batch's aggregates can be rebuilt exactly.
-- rt.option_contract_activity     one row per batch and candidate contract: why it is a candidate, its data
--     capabilities, the interval the batch covered and how completely, the all-trade aggregates (before any large-print
--     retention filter), and the chain's day volume / open interest / quote kept as separate measurements with their
--     own timestamps. Missing coverage is stated, never zero.
--
-- rt.option_activity_selections   the batches one window's evaluation selected, written once at its first assembly
--     (an empty selection is a row too). Every later assembly of the window and every replay read the batches by
--     these ids, so a batch that becomes visible later can never change what the window saw.
--
-- Retention: all five relations are partitioned by session_date, one partition per day, class HOT_TTL, 14 calendar
-- days (rt.partition_policies; the ordinary retention worker drops whole expired partitions, the maintenance loop
-- creates them ahead, and the scheduler asks for the session's partitions before its first write of a session). No foreign key
-- points at them, so a partition can always be detached.
--
-- No grant here: the registry and the hardening routine grant SELECT/INSERT to the app role and SELECT to the API role.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

CREATE TABLE rt.option_breadth_observations (
    session_date date NOT NULL,
    contract_ticker varchar(40) NOT NULL,
    observed_at timestamptz NOT NULL,
    capture_id uuid NOT NULL,
    capture_state varchar(16) NOT NULL,
    equity_cutoff timestamptz NOT NULL,
    underlying varchar(16) NOT NULL,
    contract_type varchar(4) NOT NULL,
    expiration_date date NOT NULL,
    strike_price numeric(20,8) NOT NULL,
    day_volume bigint,
    day_vwap numeric(20,8),
    day_last_updated timestamptz,
    open_interest bigint,
    last_trade_price numeric(20,8),
    last_trade_at timestamptz,
    bid numeric(20,8),
    ask numeric(20,8),
    quote_at timestamptz,
    underlying_price numeric(20,8),
    received_at timestamptz NOT NULL,
    -- The provider's delta and implied volatility at this capture (NULL when it sent none): the relative-activity
    -- baseline buckets contracts by |delta|. Not part of the day block; a row is stored when the day block changes.
    delta numeric(12,8),
    implied_volatility numeric(14,8),
    PRIMARY KEY (session_date, contract_ticker, observed_at),
    CHECK (btrim(contract_ticker) <> '' AND btrim(underlying) <> ''),
    CHECK (contract_type IN ('call', 'put')),
    CHECK (capture_state IN ('COMPLETE', 'PARTIAL')),
    CHECK (strike_price > 0),
    CHECK (day_volume IS NULL OR day_volume >= 0),
    CHECK (day_vwap IS NULL OR day_vwap >= 0),
    CHECK (open_interest IS NULL OR open_interest >= 0),
    CHECK (received_at >= observed_at - interval '1 minute'),
    CHECK (delta IS NULL OR (delta >= -1.001 AND delta <= 1.001)),
    CHECK (implied_volatility IS NULL OR implied_volatility >= 0)
) PARTITION BY RANGE (session_date);

CREATE INDEX idx_rt_option_breadth_observations_capture
    ON rt.option_breadth_observations (session_date, underlying, observed_at);

CREATE TRIGGER trg_rt_option_breadth_observations_immutable
    BEFORE UPDATE OR DELETE ON rt.option_breadth_observations
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_option_breadth_observations_no_truncate
    BEFORE TRUNCATE ON rt.option_breadth_observations
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();

CREATE TABLE rt.option_rest_trade_batches (
    batch_id uuid NOT NULL,
    session_date date NOT NULL,
    batch_sequence integer NOT NULL,
    equity_cutoff timestamptz NOT NULL,
    window_id uuid,
    state varchar(16) NOT NULL,
    started_at timestamptz NOT NULL,
    fetch_to timestamptz NOT NULL,
    complete_through timestamptz NOT NULL,
    committed_at timestamptz NOT NULL,
    candidates integer NOT NULL,
    requests integer NOT NULL,
    trades_received integer NOT NULL,
    trades_new integer NOT NULL,
    late_arrivals integer NOT NULL,
    policy_sha256 char(64) NOT NULL,
    feature_revision varchar(48) NOT NULL,
    detail jsonb NOT NULL,
    PRIMARY KEY (session_date, batch_id),
    UNIQUE (session_date, batch_sequence),
    CHECK (batch_sequence >= 1),
    CHECK (state IN ('COMMITTED', 'PARTIAL')),
    CHECK (candidates >= 0 AND requests >= 0 AND trades_received >= 0 AND trades_new >= 0 AND late_arrivals >= 0),
    CHECK (trades_new <= trades_received),
    CHECK (complete_through <= fetch_to AND committed_at >= started_at),
    CHECK (btrim(feature_revision) <> '')
) PARTITION BY RANGE (session_date);

CREATE INDEX idx_rt_option_rest_trade_batches_committed
    ON rt.option_rest_trade_batches (session_date, committed_at);

CREATE TRIGGER trg_rt_option_rest_trade_batches_immutable
    BEFORE UPDATE OR DELETE ON rt.option_rest_trade_batches
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_option_rest_trade_batches_no_truncate
    BEFORE TRUNCATE ON rt.option_rest_trade_batches
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();

CREATE TABLE rt.option_rest_trades (
    session_date date NOT NULL,
    contract_ticker varchar(40) NOT NULL,
    sip_timestamp_ns bigint NOT NULL,
    sequence_number bigint NOT NULL,
    exchange integer NOT NULL,
    price numeric(20,8) NOT NULL,
    size integer NOT NULL,
    correction integer NOT NULL,
    conditions integer[] NOT NULL,
    participant_timestamp_ns bigint,
    treatment varchar(16) NOT NULL,
    -- The execution's identity is (contract, sip timestamp, sequence number, exchange). body_hash covers everything
    -- else the provider sent (price, size, correction, conditions in ascending order, participant timestamp): a
    -- second delivery with any of them changed is a second row, and an identity with two rows is not aggregated.
    body_hash uuid NOT NULL,
    first_batch_sequence integer NOT NULL,
    first_batch_id uuid NOT NULL,
    received_at timestamptz NOT NULL,
    PRIMARY KEY (session_date, contract_ticker, sip_timestamp_ns, sequence_number, exchange, body_hash),
    CHECK (btrim(contract_ticker) <> ''),
    CHECK (sip_timestamp_ns > 0 AND sequence_number >= 0),
    CHECK (price > 0 AND size > 0),
    CHECK (treatment IN ('INCLUDED', 'EXCLUDED', 'CANCELED', 'UNKNOWN')),
    CHECK (first_batch_sequence >= 1)
) PARTITION BY RANGE (session_date);

CREATE INDEX idx_rt_option_rest_trades_batch
    ON rt.option_rest_trades (session_date, first_batch_sequence);

CREATE TRIGGER trg_rt_option_rest_trades_immutable
    BEFORE UPDATE OR DELETE ON rt.option_rest_trades
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_option_rest_trades_no_truncate
    BEFORE TRUNCATE ON rt.option_rest_trades
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();

CREATE TABLE rt.option_contract_activity (
    -- The batch (rt.option_rest_trade_batches) of the same session_date; no foreign key, see Retention above.
    batch_id uuid NOT NULL,
    contract_ticker varchar(40) NOT NULL,
    session_date date NOT NULL,
    batch_sequence integer NOT NULL,
    underlying varchar(16) NOT NULL,
    contract_type varchar(4) NOT NULL,
    expiration_date date NOT NULL,
    strike_price numeric(20,8) NOT NULL,
    -- Why the contract is a candidate (BROAD_JUMP, UNUSUAL_PARTICIPATION, STOCK_SIGNAL, MONITORED, QUOTE_ONLY_TOP_UP,
    -- RETAINED) and what data exists for it (STREAM_TRADES, STREAM_QUOTES, REST_TRADES, CHAIN_SNAPSHOT). A REST-served
    -- contract never gets a stream membership it does not have.
    sources text[] NOT NULL,
    capabilities text[] NOT NULL,
    -- The interval this batch's trades cover for the contract and how completely.
    coverage_state varchar(24) NOT NULL,
    covered_from timestamptz,
    covered_to timestamptz,
    -- All eligible trades (before any retention filter) in the 5 / 10 / 30 minutes ending at window_end, the batch's
    -- settled boundary (fetch_to minus the settle time). A window is reported only when the covered interval holds
    -- both its start and its end and no rejected provider row falls in it. NULL = not covered, never zero. Trades
    -- after window_end are provisional and kept apart (detail.provisional_tail).
    window_end timestamptz NOT NULL,
    window_5m_volume bigint,
    window_5m_trades integer,
    window_5m_premium numeric(24,4),
    window_10m_volume bigint,
    window_10m_trades integer,
    window_10m_premium numeric(24,4),
    window_30m_volume bigint,
    window_30m_trades integer,
    window_30m_premium numeric(24,4),
    latest_trade_at timestamptz,
    -- Direction evidence. REST trades are unclassified until a quote from the trade's own time classifies them.
    ask_premium numeric(24,4),
    bid_premium numeric(24,4),
    inside_premium numeric(24,4),
    unclassified_premium numeric(24,4),
    classified_fraction double precision,
    -- The chain snapshot's day block: a separate measurement, never summed with the trade windows.
    day_volume bigint,
    day_volume_state varchar(24) NOT NULL,
    day_volume_as_of timestamptz,
    day_volume_observed_at timestamptz,
    open_interest bigint,
    open_interest_reference_date date,
    bid numeric(20,8),
    ask numeric(20,8),
    quote_at timestamptz,
    detail jsonb NOT NULL,
    PRIMARY KEY (session_date, batch_id, contract_ticker),
    CHECK (btrim(contract_ticker) <> '' AND btrim(underlying) <> ''),
    CHECK (contract_type IN ('call', 'put')),
    CHECK (batch_sequence >= 1),
    CHECK (cardinality(sources) >= 1 AND cardinality(capabilities) >= 1),
    CHECK (coverage_state IN ('COMPLETE', 'DATA_REJECTED', 'PARTIAL', 'FAILED', 'NOT_FETCHED_NO_CHANGE',
                              'NOT_FETCHED_BUDGET', 'NOT_FETCHED_DEADLINE')),
    CHECK (day_volume_state IN ('SNAPSHOT', 'STALE_PRIOR_SESSION', 'UNKNOWN')),
    CHECK (covered_from IS NULL OR covered_to IS NULL OR covered_to >= covered_from),
    CHECK (classified_fraction IS NULL OR (classified_fraction >= 0 AND classified_fraction <= 1))
) PARTITION BY RANGE (session_date);

CREATE INDEX idx_rt_option_contract_activity_contract
    ON rt.option_contract_activity (session_date, contract_ticker, batch_sequence DESC);

CREATE TRIGGER trg_rt_option_contract_activity_immutable
    BEFORE UPDATE OR DELETE ON rt.option_contract_activity
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_option_contract_activity_no_truncate
    BEFORE TRUNCATE ON rt.option_contract_activity
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();

CREATE TABLE rt.option_activity_selections (
    session_date date NOT NULL,
    cohort_id uuid NOT NULL,
    cutoff timestamptz NOT NULL,
    consumer varchar(32) NOT NULL,
    batch_ids uuid[] NOT NULL,
    newest_sequence integer,
    newest_fetch_to timestamptz,
    freeze_at timestamptz NOT NULL,
    policy_sha256 char(64) NOT NULL,
    selected_at timestamptz NOT NULL,
    PRIMARY KEY (session_date, cohort_id, cutoff, consumer),
    CHECK (btrim(consumer) <> ''),
    CHECK ((cardinality(batch_ids) = 0) = (newest_sequence IS NULL)),
    CHECK (freeze_at <= cutoff)
) PARTITION BY RANGE (session_date);

CREATE TRIGGER trg_rt_option_activity_selections_immutable
    BEFORE UPDATE OR DELETE ON rt.option_activity_selections
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_option_activity_selections_no_truncate
    BEFORE TRUNCATE ON rt.option_activity_selections
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();

INSERT INTO rt.partition_policies
    (relation_name, scheme, key_column, key_type, retention_class, window_kind, window_value,
     pre_create_days, lookback_days, requires_archive, archive_kinds, catalog_relation)
VALUES
    ('rt.option_breadth_observations', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14, 14, 3, false, ARRAY[]::text[], NULL),
    ('rt.option_rest_trade_batches', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14, 14, 3, false, ARRAY[]::text[], NULL),
    ('rt.option_rest_trades', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14, 14, 3, false, ARRAY[]::text[], NULL),
    ('rt.option_contract_activity', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14, 14, 3, false, ARRAY[]::text[], NULL),
    ('rt.option_activity_selections', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14, 14, 3, false, ARRAY[]::text[], NULL);

-- The first partitions (3 days back, 14 ahead: the policies' lookback and pre-create horizon), created here by the
-- role that applies the migration. rt.ensure_partitions cannot be used yet: it runs as its owner (the admin role),
-- which owns these relations only after the hardening routine has run. Names follow its convention.
DO $partitions$
DECLARE
    relation text;
    day date;
BEGIN
    FOREACH relation IN ARRAY ARRAY['option_breadth_observations', 'option_rest_trade_batches', 'option_rest_trades',
                                    'option_contract_activity', 'option_activity_selections'] LOOP
        FOR day IN SELECT generate_series(CURRENT_DATE - 3, CURRENT_DATE + 14, interval '1 day')::date LOOP
            EXECUTE format('CREATE TABLE rt.%I PARTITION OF rt.%I FOR VALUES FROM (%L) TO (%L)',
                           relation || '_p' || to_char(day, 'YYYYMMDD'), relation, day::text, (day + 1)::text);
        END LOOP;
    END LOOP;
END
$partitions$;
