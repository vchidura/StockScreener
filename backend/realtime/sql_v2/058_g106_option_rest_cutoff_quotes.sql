-- G106 X5 / RB10 (docs/g106/G106_REST_MARKS_AND_SUBSCRIBE_20261126.md section 2): bounded, persisted and pinned REST
-- "as-of-cutoff" option quotes for contracts the stream does not carry.
--
-- Realtime sequence 058 (this directory, rt.schema_migrations version "058_g106_option_rest_cutoff_quotes"). Not to be
-- confused with backend/migrations/058_option_detector_management_status.sql: that is the older, separate application
-- schema sequence with its own runner and its own version table; the two sequences never share a version string.
--
-- A window's cutoff mark is a streamed NBBO at or before its Options cutoff K and no more than 1 s old. A contract
-- outside the bound set has none. The window role (the only process that knows which contracts its live signals would
-- need, and the only one that runs after K and before its own inputs freeze) asks the provider for the newest quote at or
-- before K (GET /v3/quotes/{contract}?timestamp.lte=K&order=desc&limit=1) for a small, capped set of contracts, stores
-- every outcome here and pins the window's selection once.
--
-- rt.option_rest_cutoff_quotes            one row per contract and fetch of a window: the quote's market time (sip
--     timestamp, <= K for an OK row), bid / ask / sizes / exchanges, when it was asked for and received, the ledger
--     request ids of every attempt (retries included) and the outcome (OK, EMPTY, TIMEOUT, HTTP_nnn, ...). A contract the
--     window could not fetch (budget, deadline, a 429, a late start) has a row too, with no request. Append-only.
-- rt.option_rest_cutoff_quote_selections  one row per session, cohort, cutoff and consumer, written once, in the same
--     transaction as its quote rows: the quote ids the window selected (one per promotion contract, missing and failed
--     outcomes included), the policy, the promotion set it was built from, and the declared quote-evidence freeze (every
--     selected quote was received at or before it). Every later assembly, restart and replay read the quotes by these
--     ids, so a fetch that lands later (another process, a retry, a replay) can never change what the window used.
--
-- Retention: both relations are partitioned by session_date, one partition per day, class HOT_TTL, 14 calendar days
-- (rt.partition_policies; the ordinary retention worker drops whole expired partitions). No foreign key points at them,
-- so a partition can always be detached.
--
-- No grant here: the registry and the hardening routine grant SELECT/INSERT to the app role and SELECT to the API role.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

CREATE TABLE rt.option_rest_cutoff_quotes (
    session_date date NOT NULL,
    quote_id uuid NOT NULL,
    cohort_id uuid NOT NULL,
    cutoff timestamptz NOT NULL,
    window_id uuid,
    contract_ticker varchar(40) NOT NULL,
    -- Why the contract was asked for: MONITORED (a leg of an active package), NEEDS_STREAM_PROMOTION (RB5), CHAIN_ONLY
    -- (RB9). A REST quote never gives the contract a stream membership it does not have.
    sources text[] NOT NULL,
    status varchar(32) NOT NULL,
    attempts smallint NOT NULL,
    -- Every attempt's rt.provider_request_ledger row (retries included); the last one answered this row.
    ledger_request_ids uuid[] NOT NULL,
    provider_request_id varchar(64),
    http_status smallint,
    -- The quote's market time: the provider's SIP timestamp in nanoseconds, and the same instant as a timestamp.
    sip_timestamp_ns bigint,
    quote_at timestamptz,
    sequence_number bigint,
    bid numeric(20,8),
    ask numeric(20,8),
    bid_size bigint,
    ask_size bigint,
    bid_exchange integer,
    ask_exchange integer,
    requested_at timestamptz,
    received_at timestamptz,
    response_bytes integer,
    policy_sha256 char(64) NOT NULL,
    detail jsonb NOT NULL,
    PRIMARY KEY (session_date, quote_id),
    CHECK (btrim(contract_ticker) <> ''),
    CHECK (cardinality(sources) >= 1),
    CHECK (status IN ('OK', 'EMPTY', 'REJECTED_AFTER_CUTOFF', 'INVALID', 'TIMEOUT', 'ERROR', 'NOT_FETCHED_BUDGET',
                      'NOT_FETCHED_DEADLINE', 'NOT_FETCHED_RATE_LIMIT', 'NOT_FETCHED_LATE_START')
           OR status ~ '^HTTP_[0-9]{3}$'),
    CHECK (attempts >= 0 AND attempts = cardinality(ledger_request_ids)),
    -- Not fetched: no request, no receipt. Fetched: a request and its receipt.
    CHECK ((status LIKE 'NOT_FETCHED_%') = (attempts = 0)),
    CHECK (attempts = 0 OR (requested_at IS NOT NULL AND received_at IS NOT NULL AND received_at >= requested_at)),
    -- An OK row is a quote at or before the cutoff (historical market time <= K; quote_at is the SIP time truncated to
    -- the microsecond, so the nanosecond comparison is made by the writer and stated by the status).
    CHECK (status <> 'OK' OR (sip_timestamp_ns IS NOT NULL AND quote_at IS NOT NULL AND quote_at <= cutoff)),
    CHECK (status <> 'REJECTED_AFTER_CUTOFF' OR (sip_timestamp_ns IS NOT NULL AND quote_at IS NOT NULL)),
    CHECK (sip_timestamp_ns IS NULL OR sip_timestamp_ns > 0),
    CHECK (received_at IS NULL OR received_at >= cutoff),
    CHECK (response_bytes IS NULL OR response_bytes >= 0)
) PARTITION BY RANGE (session_date);

CREATE INDEX idx_rt_option_rest_cutoff_quotes_window
    ON rt.option_rest_cutoff_quotes (session_date, cohort_id, cutoff);

CREATE TRIGGER trg_rt_option_rest_cutoff_quotes_immutable
    BEFORE UPDATE OR DELETE ON rt.option_rest_cutoff_quotes
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_option_rest_cutoff_quotes_no_truncate
    BEFORE TRUNCATE ON rt.option_rest_cutoff_quotes
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();

CREATE TABLE rt.option_rest_cutoff_quote_selections (
    session_date date NOT NULL,
    cohort_id uuid NOT NULL,
    cutoff timestamptz NOT NULL,
    consumer varchar(32) NOT NULL,
    window_id uuid,
    policy_sha256 char(64) NOT NULL,
    -- One quote row per promotion contract, in the same order as contract_tickers (an empty selection is a row too).
    quote_ids uuid[] NOT NULL,
    contract_tickers text[] NOT NULL,
    -- The canonical sha256 of (session, cohort, cutoff, consumer, policy, contracts, quote ids): what an evidence
    -- identity names.
    selection_sha256 char(64) NOT NULL,
    -- The declared quote-evidence freeze: every selected quote was received at or before it; nothing after it can join.
    freeze_at timestamptz NOT NULL,
    selected_at timestamptz NOT NULL,
    -- The promotion set the selection came from: the requests by source, what the unique-contract cap left out, the
    -- fetch's budget and stop reason.
    detail jsonb NOT NULL,
    PRIMARY KEY (session_date, cohort_id, cutoff, consumer),
    CHECK (btrim(consumer) <> ''),
    CHECK (cardinality(quote_ids) = cardinality(contract_tickers)),
    CHECK (selection_sha256 ~ '^[0-9a-f]{64}$'),
    -- The quotes are fetched after the cutoff; the freeze cannot precede it.
    CHECK (freeze_at >= cutoff)
) PARTITION BY RANGE (session_date);

CREATE TRIGGER trg_rt_option_rest_cutoff_quote_selections_immutable
    BEFORE UPDATE OR DELETE ON rt.option_rest_cutoff_quote_selections
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_option_rest_cutoff_quote_selections_no_truncate
    BEFORE TRUNCATE ON rt.option_rest_cutoff_quote_selections
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();

INSERT INTO rt.partition_policies
    (relation_name, scheme, key_column, key_type, retention_class, window_kind, window_value,
     pre_create_days, lookback_days, requires_archive, archive_kinds, catalog_relation)
VALUES
    ('rt.option_rest_cutoff_quotes', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14, 14, 3, false, ARRAY[]::text[], NULL),
    ('rt.option_rest_cutoff_quote_selections', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14, 14, 3, false, ARRAY[]::text[], NULL);

-- The first partitions (3 days back, 14 ahead: the policies' lookback and pre-create horizon), created here by the
-- role that applies the migration, as 057 does (rt.ensure_partitions runs as its owner, the admin role, which owns these
-- relations only after the hardening routine has run). Names follow its convention.
DO $partitions$
DECLARE
    relation text;
    day date;
BEGIN
    FOREACH relation IN ARRAY ARRAY['option_rest_cutoff_quotes', 'option_rest_cutoff_quote_selections'] LOOP
        FOR day IN SELECT generate_series(CURRENT_DATE - 3, CURRENT_DATE + 14, interval '1 day')::date LOOP
            EXECUTE format('CREATE TABLE rt.%I PARTITION OF rt.%I FOR VALUES FROM (%L) TO (%L)',
                           relation || '_p' || to_char(day, 'YYYYMMDD'), relation, day::text, (day + 1)::text);
        END LOOP;
    END LOOP;
END
$partitions$;
