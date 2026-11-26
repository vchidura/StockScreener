-- Stocks Research (Nov 26, user): the strategy history of every tracked ticker, one compact row per session, ticker
-- and strategy.
--
-- The daily strategies release keeps the six scanners' full output of one session (several MB); five sessions were a
-- 32 MB release and most of the daily job, so the portal kept the latest session only (REALTIME_V2_DAILY_STRATEGY_SESSIONS=1)
-- and the Persistence page showed one session of five. Research over many sessions needs only a few facts of each:
-- the side the strategy pointed to, whether that was a setup or only context, a short description, and a handful of
-- native numbers. About six rows per ticker and session (some 900 a day at 150 tickers).
--
-- Columns:
--   bar_interval      '1d' (the daily scanners; hourly is not recorded);
--   rule_version      the reduction that produced the row (realtime/strategy_session_facts.py RULE_VERSION). A changed
--                     rule is written under a new version beside the old rows, so a history never mixes definitions;
--   strategy          gaps, fvg, ma, momentum, bearish, fibonacci;
--   direction         1 long, -1 short, 0 none;
--   strength          2 an active setup, 1 context only, 0 evaluated with nothing to show. A ticker the scanner could not
--                     evaluate that session has no row;
--   state             the short description shown on the page;
--   detail            the scanner's native numbers of the row (and, for gaps and fair value gaps, the open zones);
--   provenance        STORED (reduced from that session's own daily strategies release) or RECONSTRUCTED (re-evaluated
--                     later from the stored bars by the backfill tool: research, not an on-time decision);
--   source_reference  the release's snapshot id, or the tool and its run.
-- Rows are evidence: append-only, like the other append relations (no grant here; the registry and the hardening
-- routine grant SELECT/INSERT to the app role and SELECT to the API role).
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

CREATE TABLE rt.strategy_session_facts (
    session_date date NOT NULL,
    bar_interval varchar(4) NOT NULL,
    rule_version varchar(32) NOT NULL,
    ticker varchar(16) NOT NULL,
    strategy varchar(16) NOT NULL,
    direction smallint NOT NULL,
    strength smallint NOT NULL,
    state varchar(120) NOT NULL,
    detail jsonb,
    provenance varchar(16) NOT NULL,
    source_reference varchar(160) NOT NULL,
    recorded_at timestamptz NOT NULL,
    PRIMARY KEY (bar_interval, rule_version, session_date, ticker, strategy),
    CHECK (bar_interval IN ('1d')),
    CHECK (btrim(rule_version) <> '' AND btrim(ticker) <> ''),
    CHECK (strategy IN ('gaps', 'fvg', 'ma', 'momentum', 'bearish', 'fibonacci')),
    CHECK (direction IN (-1, 0, 1)),
    CHECK (strength IN (0, 1, 2)),
    CHECK (strength > 0 OR direction = 0),
    CHECK (btrim(state) <> ''),
    CHECK (provenance IN ('STORED', 'RECONSTRUCTED')),
    CHECK (btrim(source_reference) <> '')
);

-- One ticker across sessions. The primary key serves the read of every ticker over a session range.
CREATE INDEX idx_rt_strategy_session_facts_ticker
    ON rt.strategy_session_facts (bar_interval, rule_version, ticker, session_date);

CREATE TRIGGER trg_rt_strategy_session_facts_immutable
    BEFORE UPDATE OR DELETE ON rt.strategy_session_facts
    FOR EACH ROW EXECUTE FUNCTION rt.reject_immutable_change();
CREATE TRIGGER trg_rt_strategy_session_facts_no_truncate
    BEFORE TRUNCATE ON rt.strategy_session_facts
    FOR EACH STATEMENT EXECUTE FUNCTION rt.reject_immutable_change();
