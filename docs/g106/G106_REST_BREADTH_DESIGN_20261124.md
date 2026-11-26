# G106 RB: REST as a detector input (design and build state)

Written Nov 25 2026 by the build session (stockscreener-b5) that took the review feedback on
`backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/evidence/record-eval-20261124/DETECTORS_REST.md`.
That document's measurements stand. Several of its section 5 recommendations do not; section 2 lists each one and what
replaces it. Updated Nov 25 to describe **r184**, the tree the user chose and that is committed on main (`a4be63c3`).

**State:** built, gated and committed. Everything is default OFF in the code. **Deployed Nov 25 2026 before the
session:** migration 057 applied on the VM at 11:23 UTC; Options scheduler on r184 with the broad scan and trade pass in
RECORD and selector V2; Options window on r184 with the OS input ON (the user's choice, so the alerts show on the page
for validation). First live results: matrix section 15.

| Image | What | State |
|---|---|---|
| r182 | r177 package + RB1-RB5 (b5) | superseded; its 057 must never be applied |
| r183 | r182 + eight review fixes (stockscreener-76) | superseded by r184; its 057 lacks two columns |
| **r184** | r183 + selector v2 + delta and IV on the observations (76, from b5's handover) | **current**: `alpha-research-realtime-v3:stable-nov5-r184-941bec45e5d214c6` |

Gates, with every result: `rollout/rest-breadth-selector-20261125/GATES-r184.md`, `rollout/rest-breadth-review-20261125/GATES-r183.md`
and, for the first rehearsal, `rollout/rest-breadth-20261125/GATES-r182.md` (all under
`backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/`). Where this document and the r184 gates differ,
the gates are right.

The user's decisions on Nov 25: r184; 14-day retention; the two new selector routes start in RECORD.

## 1. The problem and the shape of the answer

The stream carries about 600 of about 28,000 in-scope contracts. On Nov 24, 80-84 % of the chain's 5-minute volume
traded outside them, and the participation lanes (O1, OS, O3) read only individually stored stream prints.

REST can give the lanes breadth, but only as its own detector input. It must not be written into
`rt.option_flow_events` as if it were stream data.

| Stage | Covers | Does | Built |
|---|---|---|---|
| Broad discovery | every contract in the chain capture (25 names, 0-60 DTE, strikes within 20 %) | finds activity changes, names candidates | yes (RB1, RB2; selector v2 behind its own switch) |
| Targeted verification | ranked candidates, retained candidates, bound contracts without streamed trades | fetches their trades, records coverage, writes activity rows | yes (RB3, RB4) |
| Detector inputs | every candidate with enough evidence | lanes read activity rows with explicit freshness and coverage | OS1 / OS2 built (RB5); O3, O1 not |
| Streaming confirmation | a bounded set chosen by need | timely quotes, aggressor evidence, monitoring | designed (RB6) |

"Broad" means the configured underlyings and bounds, not the whole options market.

## 2. What changed against DETECTORS_REST.md section 5

| Original item | Problem | What is built or planned instead |
|---|---|---|
| 2: let rows through with `ingest_source='REST' AND event_time<=cutoff` | A window's result would change whenever another REST batch arrived. Event time says which interval a trade belongs to; it does not say whether a decision was allowed to see it. | Trades arrive in **committed batches**. A reader takes the batches committed before its freeze time and records their ids. A replay passes the same ids. A late arrival appears in a later batch's row; earlier rows never change. |
| 3: `max(print book, chain day volume)`; snapshot coverage by time | The maximum hides missing coverage and keeps an overcount after a correction. Time-based coverage needs the snapshot's inclusion boundary, which the provider does not give. | Chain day volume and trade-window volume are **separate measurements**, each with its own timestamp and state. Nothing sums them. A window the coverage does not reach is NULL, not zero. |
| 3: keep T slot members for REST-served contracts | Manufactured memberships for contracts that are not streamed. | A candidate carries **capabilities** (`CHAIN_SNAPSHOT`, `STREAM_QUOTES`, `STREAM_TRADES`, `REST_TRADES`). No stream membership is created. |
| 10: dedupe on the engine's `_event_id` | That id includes `source_flow_id` or the cohort, so two transports give two ids for one execution. | The REST store's key is the provider's own identity: contract, SIP timestamp (ns), sequence number, exchange, plus price, size and correction. **REST and stream are not merged**: whether REST `sequence_number` equals the stream's `q` is unverified (section 7). |
| 7: broad picks go to sweeps and Tide first | Their evidence is direction, which is weakest without quotes from the trade's time. | OS participation and O3 data eligibility first, then O1's participation part. Sweeps, G-SQUEEZE, F0DTE and Tide keep their stream evidence. |
| 4: stream T for 0-2 DTE, REST for 5-60 DTE | A fixed split by DTE ignores which contracts a detector needs now. | Allocation by need with residence times and hysteresis (RB6, not built). |
| 4.2: "catches every $250k burst" | The 66-69 % capture was measured before any cap, on two quiet 5-minute samples. Premium is an estimate. | Every window logs the outside volume and premium, the share triggered and the share **still selected after the caps**. |
| 5: marks at 15-60 s age | Classifying a past trade needs a quote from that trade's time. Publishing a candidate needs a quote that is fresh at publication. One relaxed age rule serves neither. | Not changed here. To be tested as two separate policies (section 6). |

Also corrected: the doc's prose says premium = change in volume x day VWAP. The script computes the difference of
cumulative volume x VWAP. The build uses the script's form and labels the basis on every row.

One finding of this build changes the doc's picture of the bound set: in the database **every bound contract has both a
T and a Q membership**. Which contracts stream trades under the subscription cap is known only inside the gateway
process (the trade-order setting is uncommitted code in three worktrees). So "quote-only" cannot be read from the slot
set. The build infers it each window: a bound contract whose newest streamed print is missing, or more than 120 s
behind the chain's last trade for it. That also catches a contract the stream stopped printing after a trade-order
change or a restart. The exact set should come from the acquisition once it publishes it; until then each window
logs the inferred counts next to it.

## 3. What is built

Files (all under `backend/`):

| File | Content |
|---|---|
| `realtime/sql_v2/057_g106_option_rest_breadth.sql` | five append-only relations in daily partitions (below) |
| `realtime/options_broad_scan.py` | RB1 versioned observations, the first selector, the scheduler recorder |
| `realtime/options_broad_selector.py` | selector v2: profiles, routes, pools, the relative-activity baseline |
| `options/policies/options_broad_selector_v2.json`, `options/policies/rb_relative_baseline_legacy_v1.json` | the selector's numbers and c6's baseline (pinned by the hash of its content) |
| `realtime/options_rest_trades.py` | RB3 targeted trade pass, RB4 activity rows, shadow gate counts |
| `realtime/advanced_options_activity_input.py` | RB5: OS participation reads activity; the per-window selection of batches |
| `realtime/advanced_options_breadth.py` | the chain row keeps `day.vwap` and `day.last_updated`; the capture takes an optional observer |
| `realtime/advanced_options_continuous_scheduler.py`, `scripts/run_advanced_options_v3_scheduler.py`, `realtime/advanced_options_native_loader.py`, `realtime/advanced_options_p8_window.py`, `scripts/run_advanced_options_v3_production.py` | wiring; start-time validation of the switches |
| `realtime/relation_registry.py`, `realtime/equity_live024_compatibility.py` | the relations registered (app SELECT / INSERT, API SELECT) |

### 3.1 Relations (migration 057)

| Relation | One row per | Purpose |
|---|---|---|
| `rt.option_breadth_observations` | contract and capture, when the day block changed or the contract is first seen | reproducible changes, and the trailing 15 minutes; carries the provider's `delta` and `implied_volatility` |
| `rt.option_rest_trade_batches` | targeted pass | the unit a reader selects |
| `rt.option_rest_trades` | provider execution, as received | replay evidence and durable dedupe; the key ends in a hash of the body |
| `rt.option_contract_activity` | batch and candidate | the detector input; also carries the coverage a restart reads back |
| `rt.option_activity_selections` | session, cohort and window cutoff | the batch ids a window's first assembly selected; every later assembly and replay reads by them |

- All five are partitioned by `session_date`, one partition per day, kept **14 calendar days**. The Options scheduler
  creates each session's partitions (3 days back, 14 ahead).
- **Expired partitions are dropped only when the VM's retention service runs r184 and the five relations are added to
  its two relation lists.** Nothing falls due before 14 days after the first session with the capture on.
- About 28,000 observation rows at the first capture, then only changed contracts (about 3,800 traded per 5 minutes on
  Nov 24 afternoon).

### 3.2 Broad selector (RB2)

**Nov 25 filter proposal:** [class and detector-specific criteria](G106_FILTER_PROPOSAL_20261125.md) reviews the user's
2,000/$500k ETF-0DTE, 1,000/$250k other-ETF and 250/$150k stock burst seeds. It adds stock-0DTE treatment,
relative-activity and signal-request routes, separate execution-quality gates and budget accounting. It is a proposed
RECORD comparison, not a statement that the thresholds below have been replaced. The user's two Nov 24 afternoon
samples do not establish opening-hour calibration or tradable-strike quality.

No second chain fetch. The existing capture hands its rows to the recorder.

- **Change per contract:** day-volume difference between two observations. Estimated premium = (volume x VWAP now -
  volume x VWAP before) x 100, else the change at the quote midpoint, else at the last trade. The basis is on the row.
- **Unknown stays unknown:** first sight, more than 450 s between observations, a volume decrease, or an undated day
  block give no change and no trigger. A day block dated before the session (the provider keeps yesterday's until the
  first trade) counts as zero volume today.
- **The open and a restart are not blind:** in the session's first capture, within 450 s of 09:30 New York, a first
  sight is a change from zero. After a scheduler restart the history is seeded from the stored observations.
- **Sources:**
  - `BROAD_JUMP`: outside the bound set, change of at least 500 contracts or $250k estimated premium.
  - `UNUSUAL_PARTICIPATION`: outside the bound set, open interest at least 500, day volume at least 3 x open
    interest, and at least 100 contracts or $25k estimated premium this interval.
  - `MONITORED`: legs of packages created this session.
  - `QUOTE_ONLY_TOP_UP`: bound contracts whose trades the stream is not delivering (inferred, section 2).
  - `RETAINED`: a broad candidate, kept 6 windows after its last trigger.
  - `STOCK_SIGNAL`: accepted by the selector, not wired. OS1 / OS2 signals exist only inside the window computation.
- **Rank and caps:** inside each underlying and DTE group (0, 1-2, 3-4, 5-21, 22-60): suitable quote first, then
  estimated premium, volume, ticker. Caps outside 0DTE: 3 per group, 8 per underlying, 60 overall. 0DTE has its own:
  7 per underlying, 20 overall. DTE 3-4 is a group like the others.
- Quote suitability (two-sided, spread at most 25 % of mid, quote at most 120 s old, open interest at least 100) orders
  candidates. It does not exclude them.

### 3.2.1 Selector v2 (`REALTIME_V3_OPTIONS_BROAD_SELECTOR=V2`)

The first selector above stays the default. V2 implements the selection criteria of
`G106_FILTER_PROPOSAL_20261125.md` (sections 1, 2, 5, 6), corrected by c6's baseline findings
(`evidence/rb-baseline-20261125/README.md`). A selection is a reason to fetch trades, never evidence for an alert.

- **Four profiles:** broad ETF (SPY, QQQ, IWM, DIA) and stock, each 0DTE (expiry = session date) or other.
- **Routes** (one candidate per contract, every matching reason kept):

| Route | Rule | Mode shipped |
|---|---|---|
| `BROAD_JUMP` | 5-minute volume or estimated premium: ETF 0DTE 2,000 or $500k; ETF other 1,000 or $250k; stock other 250 or $150k; stock 0DTE 1,500 or $500k. A premium-only pass also needs 100 / 50 / 25 contracts | ON |
| `UNUSUAL_PARTICIPATION` | open interest >= 250, day volume >= 500, day volume >= 3 x open interest, and activity now. Off for 0DTE | ON |
| `LARGE_DAY` | day volume >= 10,000 (ETF other) / 5,000 (stock other) and activity now. Off for 0DTE | RECORD |
| `RELATIVE_ACTIVITY` | activity now, and the trailing 15 minutes at or above the baseline bucket's 99th percentile | RECORD |

- A route in RECORD is computed and listed on the line; it adds no candidate and no request.
- **Pools** for fresh discoveries: 20 ETF 0DTE / 20 ETF other / 40 stock (stock 0DTE at most 12); per name 8 (ETF) or
  6 (stock); round-robin by name; unused slots borrowed after the first pass; at most 8 relative-only contracts.
  Monitored legs, quote-only top-ups and retained candidates are additional.
- **Relative activity** compares the trailing 15 minutes at every 5-minute capture. The baseline's 15-minute
  percentiles are never divided by three: a 5-minute 99th percentile is higher than a third of a 15-minute one.
- **Baseline:** c6's legacy file (28 sessions Sep 8 - Oct 29, 12 of today's 25 Options names). Lookup by delta bucket,
  else moneyness bucket, else the pooled row scaled by the name's own volume. A name without history is
  `BASELINE_UNAVAILABLE`, counted, never zero. RB's own baseline needs 10-20 sessions of observations first.
- **Numbers live in the policy file**, read once per process, its hash on every scan line. A change is a new version.

On the Nov 24 captures: the first selector selects 60 / 52 contracts (47.1 % / 45.8 % of outside volume); v2 as shipped
80 / 78 (49.7 % / 50.2 %), for about 20-35 more trade requests per window. The pools fill in every variant, so the new
routes change which contracts are selected more than how many. Volume share is not trade quality.

### 3.3 Targeted trade pass (RB3)

- **First fetch** of a candidate covers 31 minutes, so the first batch already holds a whole 30-minute window.
- **Later fetches** start at the contract's settled time: the latest time that was fetched at least 60 s after it
  happened. Trades newer than that are provisional and are fetched again.
- A candidate whose chain day volume did not change is skipped **only when its tail is settled**; otherwise it gets one
  more fetch (kind `TAIL`). An unchanged snapshot never extends coverage.
- Every page is followed. At most 6 requests are in flight; each answer is parsed as it arrives and trades are stored
  in chunks of 20,000 rows. A 5xx is retried once. A 429 stops scheduling at once.
- Per pass: 400 requests (first pages may use 340), 300,000 rows, 300 MB of responses; fetching ends 40 s into a 60 s
  pass.
- Coverage per contract and batch: `COMPLETE`, `PARTIAL`, `FAILED`, `DATA_REJECTED` (pages read but rows unusable; no
  window overlapping them is reported), `NOT_FETCHED_NO_CHANGE`, `NOT_FETCHED_BUDGET`, `NOT_FETCHED_DEADLINE`.
- Every request, page and retry is reserved in `rt.provider_request_ledger` under its own session scope (default
  30,000, env `REALTIME_V3_OPTIONS_REST_TRADES_SESSION_REQUEST_CEILING`) and counts against the shared 64,000.
- The trade pass keeps one HTTP session per worker thread for the pass (section 7.1).
- **Not aggregated, but stored:** a trade whose condition is not volume-eligible, a trade with a correction code other
  than 0, and every body when one identity (contract, SIP timestamp, sequence, exchange) arrives with two bodies.
- After a scheduler restart the coverage and the resident candidates are read back from the store.

### 3.4 Activity row (RB4)

| Group | Fields |
|---|---|
| Candidate | sources, capabilities, rank, DTE group, change and its basis |
| Coverage | state, covered from / to |
| Trade windows | 5 / 10 / 30 minute volume, trade count, premium ending at the batch's fetch time; latest eligible trade time |
| Direction | ask / bid / inside / unclassified premium and the classified fraction |
| Chain | day volume with state (`SNAPSHOT`, `STALE_PRIOR_SESSION`, `UNKNOWN`), `day.last_updated`, capture time; open interest; bid, ask, quote time |

- All eligible trades are aggregated, before any large-print retention filter.
- Windows end 60 s before the fetch time. A window is reported only when the covered interval holds both its start
  and its end, the coverage is `COMPLETE` and no rejected row lies in it; otherwise NULL with the reason. A contract
  not fetched in a batch has NULL windows in it; its latest trade time and the chain's day volume and open interest
  are still there, which is what OS participation reads.
- **All REST premium is unclassified** (classified fraction 0). It never becomes directional flow.

### 3.5 Switches

| Service | Switch | Values | Effect |
|---|---|---|---|
| Options scheduler | `REALTIME_V3_OPTIONS_BROAD_SCAN` | OFF (default), RECORD, ON | observations stored, one `OPTIONS_BROAD_SCAN_RECORD` line per window |
| Options scheduler | `REALTIME_V3_OPTIONS_REST_TRADES` | OFF (default), RECORD, ON | one pass and one `OPTIONS_REST_TRADES_RECORD` line per window. Needs the broad scan on |
| Options scheduler | `REALTIME_V3_OPTIONS_BROAD_SELECTOR` | unset / V1 (default), V2 | which selector names the candidates (section 3.2.1) |
| Options window | `REALTIME_V3_OS_ACTIVITY_INPUT` | OFF (default), RECORD, ON | section 3.7 |

- RECORD and ON run the same capture on the scheduler; ON only says a lane reads it.
- Any invalid value, a broken policy file or a baseline that is not the pinned one stops the service at start.
- OFF: no observer on the capture, no SQL, no line, no key in the cycle result. With every switch unset the tree
  behaves as r177.
- With the capture on and migration 057 missing: one `OPTIONS_BROAD_SCAN_UNAVAILABLE` line, then nothing.
- No recorder can fail a window or a cycle.

The trade pass line also carries **shadow gate counts**: how many candidate rows would pass the data gates of O1
participation, OS participation and O3 leg activity, with unknown kept apart from fail. These are estimates for
review, not lane results. Since r183 the line also carries the pass's load (response bytes, requests in flight, peak
buffered rows, store and ledger seconds, peak memory).

### 3.7 Detector input: OS participation reads activity (RB5, built Nov 25)

File `realtime/advanced_options_activity_input.py`, hooked into the OS participation assembly
(`advanced_options_native_loader._apply_os_participation`), with one line per window from the window role.

| Switch (Options window role) | Values | Effect |
|---|---|---|
| `REALTIME_V3_OS_ACTIVITY_INPUT` | OFF (default), RECORD, ON | RECORD: read and compare, lanes unchanged. ON: OS1 / OS2 evaluate on the merged rows |

It only acts when `REALTIME_V3_OS_PARTICIPATION` is RECORD or ON (live: ON).

- **What an activity row gives a lane:** the newest eligible REST trade as the last print time, the chain's day
  volume (state SNAPSHOT only) and the chain's open interest. That is what the participation rule needs: day
  volume at least 3 x open interest, the liquidity floor, a print in the last 30 minutes.
- **It is direction-free.** Its volume counts as unclassified; ask and bid volume and premium are zero. It cannot
  satisfy the ask-side alternative or FLOW20.
- **A contract the stream also printed** keeps the stream row's side evidence. The activity row replaces the time,
  day volume and open interest only when its trade is newer than the stream's newest stored print. This is the
  Nov 24 case: contracts the stream stopped printing kept an old cumulative volume.
- **What a window may read is stored.** The window role writes the batch ids its first assembly selected into
  `rt.option_activity_selections`, once per session, cohort and cutoff (an empty selection is a row too). Every
  later assembly, in any process, and every replay read by those ids. No stored row = status `NOT_PINNED` and the
  lanes stay on stream rows. The newest selected batch must have fetched within 15 minutes of the cutoff. With ON
  the selection's identity joins the lane's input identity. (r182 used a 5-second margin on the batch's own clock
  and an in-memory memo; the review showed that was not a guarantee.)
- **Never blocks a lane.** No batch, a stale batch or a failed read leave the lanes on today's stream rows, with the
  reason on the `OS_ACTIVITY_INPUT_RECORD` line.
- **Only bound contracts reach the lanes** (section 6.1).

### 3.6 Review by session c6 (Nov 25, read-only, on the Nov 24 chain files)

The first version of the selector was replayed on the three 19:02-19:12 chain captures:

| Measure | 19:02-19:07 | 19:07-19:12 |
|---|---|---|
| Jumps triggered (matches DETECTORS_REST) | 72, 69.3 % of outside volume | 58, 65.8 % |
| Unusual-only contracts added (minimum change 1) | 252 | 240 |
| Selected after the first caps | 69, 30 % of outside volume | 68, 32 % |
| Jumps kept after the first caps | 30 of 72 | 22 of 58 |

The first caps kept 3 per underlying and DTE group, so SPY and QQQ kept 3 of 20-27 0DTE jumps each, and one-lot
prints on unusual contracts took slots from jumps. Changed in the build after the review: the unusual source needs
100 contracts or $25k in the interval; 0DTE has its own caps; the opening capture and a restart are no longer
blind; the trade-streaming inference compares the stream with the chain.

Re-measured by c6 on the same files with the changed selector:

| Measure | 19:02-19:07 | 19:07-19:12 |
|---|---|---|
| Triggered | 153, 76.5 % of outside volume, 55.3 % of premium | 131, 74.3 %, 47.0 % |
| Selected after caps | 60 (20 0DTE + 40 other), 47.1 % of volume, 45.8 % of premium | 52 (20 + 32), 45.8 %, 39.0 % |
| Jumps kept | 42 of 72, 45.2 % of volume | 33 of 58, 43.5 % |
| Unusual, not jumps | 81 | 73 |

The 0DTE overall cap of 20 is now the binding one (43 / 40 0DTE jumps per interval, mostly SPY and QQQ); the cap of
60 on the rest no longer binds. Raising the 0DTE cap to about 30 would capture more and cost more requests, because
first fetches of SPY / QQQ 0DTE contracts need several pages more often. Not changed: decide it from RECORD.

Limits of this measurement: two quiet late-session intervals, no opening, captures without `day.last_updated` or
quote times (so no suitability ranking). Replay script:
`backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/evidence/record-eval-20261124/detector-rest/rb_selector_replay.py`.

## 4. Tests and gates

| Gate (r184) | Result |
|---|---|
| Selector v2 tests (the filter proposal's regression cases) | 34 pass |
| RB tests of r183, partition and registry tests on the r184 tree | 234 pass with the selector tests |
| DB tests on a disposable hardened database as the app role | 10 pass |
| In-image suite on r184, the r177 gate list + the RB, review and selector files | 3,569 passed, 25 failed in a run that shared the PC with two rehearsals: the 20 known failures of r177, and 5 timing tests that pass when rerun alone (57 pass, 1 known failure) |
| Migration 057 from r184 on a copy of the Nov 24 database | applied; hardening 11 checks pass |
| Selector switch unset: r184 against r183 on the copy | identical (chain capture hashes, candidates, requests, 24 OS confirmations) |
| Chain capture, switches off: r177 against r182 on the copy | stored rows identical (27,100 rows, same hash) |
| Rehearsal on three real Nov 24 chain captures and the real trade sample, restart before the third | recorded and committed; section 3.2.1 and the gates |
| OS participation with and without activity (real evaluation code, Nov 24 stored prints, 50 synthetic signals) | 24 confirmations gained, each on a bound contract; `needs_stream_promotion` 0 in this sample |

**Not tested anywhere:** a real provider response; the scheduler or window container running as a service; the open
(no capture of it exists); the delta buckets on real captures (the Nov 24 captures carry no delta); a full window-role
replay on the journal.

**Read before switching the OS input ON:** almost all gained confirmations are on 1 DTE contracts, where day volume
passes 3 x open interest routinely by the afternoon. That ratio was never calibrated for 1 DTE. With the input ON,
most live OS signals on these names would confirm in the afternoon. The 50 signals are synthetic; Nov 24 had 401 real
OS2 signal-windows and 8 confirmations.

## 5. Budget

Rehearsal on the Nov 24 captures, 25 Options names: 212-293 trade requests per window with the first selector (about
17,000-23,000 over 78 windows), and about 20-35 more per window with selector v2. The chain capture adds about 126
pages per window (already spent today). Together that is under the pass's 30,000 session scope and the shared 64,000,
before any growth of the bound set.

Not in those figures: the opening hour (unmeasured), first fetches on heavily traded 0DTE contracts that need several
pages, quote history, preparation and the scheduler's own snapshots. All are charged to the same account ceiling.

### 5.1 Nov 25 measured, and what changed Nov 26

**Measured on the first live day:**
- 76 passes, 340 first pages each (the cap bound every pass), 25,934 requests;
- pass time p50 12 s / p90 31 s / max 32 s, never over its 40 s fetch or 60 s pass limit;
- the account used 42,735 requests in all.

**The afternoon slowdown was ours, not the provider's.** Median pass 7 s at 14:00-16:00 UTC, 31 s at 20:00, nearly
all of it ledger time: every reservation counted the whole session ledger twice under the account-wide advisory lock
(one count ~185 ms on 43,000 rows). A rehearsal on the Nov 25 copy (rolled back, six workers) took 12.9 s for 340
reservations with that code and 0.47 s with running counts.
- 67 of 75 windows still read their own cycle's batch; 8 afternoon windows missed it by up to 21 s.

**Nov 26 changes** (user: the data package sets no API request limit; in the r190 package):
- Account ceiling 64,000 -> 1,000,000 requests (512 GiB -> 4 TiB accounted bytes): a runaway guard, not a budget.
- This lane's session ceiling 30,000 -> 100,000 (max 500,000).
- Running ledger counts (`REALTIME_V2_PROVIDER_BUDGET_COUNT_MODE`, EXACT restores the old counting).
- The per-window first-page cap as a setting (`REALTIME_V3_OPTIONS_REST_TRADES_FIRST_PAGE_CAP`, unset = 340). It is
  raised only after a VM rehearsal shows passes inside the time limits.

An adaptive cap (back off on 429 / slow passes, recover on clean ones) is planned for the next package (matrix RB11).

**Provider-side limits** (Nov 26 research): no request limit is documented for paid asset classes, but the Terms of
Service allow limits "at any time". A 429 comes without Retry-After or rate-limit headers. Pages are at most 50,000
rows. The pass therefore keeps stopping at the first 429, and the combined REST rate is self-capped at about 100 requests
per second. Sources: `G106_COMBINED_RELEASE_GATE_20261126.md` section B.

**Implemented and live since Nov 26** (r191 on the Options scheduler and window, deployed 06:01-06:07 UTC, outside a
session):
- **Pacing.** `REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND=100` gives evenly spaced request starts across
  the six workers, so there are no bursts. The rate is part of the policy sha256 (813d50c8), and each record line
  carries `pacing`.
  - Unpaced, the pass burst at 200-233 req/s.
  - Paced, the VM probe measured 94-98 req/s, at most 100 starts in any second, 3.5-3.6 s for 340 first pages.
  - A full window needs 4-6.6 s of the 40 s fetch limit.
- **X5 RECORD.** The window holds the provider key; the P8 guard allows it only while X5 is RECORD.
- First-page cap still unset (340). Commits: r190 + f57 = 250f1a64, r191 = 4586ecee.

### 5.2 Where the REST data reaches the portal (Nov 26)

| REST source | Feeds | Not shown on |
|---|---|---|
| Chain snapshot (every window; ~27,000 contracts) | Options Research gamma / delta (`rt.option_breadth_current`); the Flow and Activity pages' per-strike / expiry volume and open interest (`rt.option_breadth_daily`) | - |
| Targeted trade pass (RB3 / RB4; 3.47 M trades on 2,192 contracts on Nov 25) | the OS detector input (RB5, ON) and the RECORD shadows (RB5b, RB9, RB3c) | every page: no portal API reads the RB tables |
| Options tide (Market Conditions, Market Board) | stream prints only (`rt.option_flow_events`, ~300 trade-subscribed contracts) | REST trades carry no side, and the tide nets bought at the ask minus sold at the bid. Classifying them is RB12; a REST activity table is RB13 (parked, section 5.3) |

### 5.3 Portal view of REST activity (RB13): PARKED, design kept for later (Nov 26)

**Status:** parked by the user on Nov 26 2026, for implementation as needed. Nothing is built; this section records the
design agreed in discussion so the work can start from it.

**What it would show** (from `rt.option_contract_activity`, one row per contract and window batch):
- 5-, 10- and 30-minute traded volume and trade count;
- 30-minute premium;
- the newest trade time and the coverage state;
- the data is about 1-6 minutes behind (60 s settle plus the 5-minute cadence).

**Why it is worth showing** (Nov 25, from the local copy of the close):

| | Contracts |
|---|---|
| Streamed (all the Flow page and the tide see) | 268 |
| Covered by the REST pass | 2,273 |
| Covered by REST, not streamed | 2,005 |
| Reached >= $250k premium in some 30-minute window | 1,365 |
| ... of those, not streamed (never visible on the portal today) | 1,305 |

**Limits the view must state:**
- **No buy / sell side.** 0 of 46,254 rows are side-classified until RB12.
- **Partial coverage.** Only 56 % of rows (25,839) fully cover their window. The rest show as partial, never as zero.
- **Selective.** Only contracts the selector picked are covered, so a missing contract does not mean it was quiet.

**Placement decided: a separate section on Options Research, not inside the gamma strike x expiry heatmap.**
- **Merging the values was rejected:**
  - The heatmap shows positioning (OI or OI + day volume x greek, from the stored chain). REST is the last 5-30 minutes:
    two time scales in one cell.
  - The cells would be mostly empty. On Nov 25 the SPY grid had ~4,280 strike x expiry cells against 209 REST-covered
    SPY contracts; QQQ had ~4,560 cells against 265. A blank would read as quiet.
  - A heatmap cell nets calls and puts; REST trades belong to one contract.
  - The heatmap colours mean dealer long / short gamma, which unsigned volume cannot share.
- **A third weight was rejected too** ("OI + recent REST volume"): it would lift only the selected contracts, so walls
  and flip would move with the selection instead of the market.
- **The section: "Recent trading (REST)",** below the heatmap, for the page's selected underlying and expiry scope.
  - Rows: expiry, strike, call / put, 5 / 30-minute volume, trades, 30-minute premium, newest trade, coverage.
  - Sorted by 30-minute premium.
  - Each row also shows that strike's OI and gamma exposure from the same chain capture, so fresh trading on a wall is
    visible.
  - The header states: side unknown, selected contracts only, lag.
- **Optional phase 2:** a thin outline on heatmap cells whose contracts had large recent REST premium, with the figures
  in the tooltip. Cell values stay unchanged.

**Build plan, when taken up:**
- A new portal API read per underlying: the latest batch per contract, frozen to recorded batch ids the way
  `load_contract_activity_cursor` does. That is a new backend image on the API service only.
- The section in the frontend, as the next frontend image.
- Validate both on a local copy of a recent close: response shape, missing coverage shown as null rather than zero,
  response time on the full day, and figures checked against SQL for a few contracts. The copy cannot show in-session
  refresh; that is first seen in a live session.
- Deploy with the other held portal changes on the user's go.
- RB12 (side) is the later step that lets these contracts count in the tide and on the Flow page.

## 6. Not built

### 6.1 The limit to expect in live (recorded every window)

**A broad contract outside the bound set can show that a signal has participation, but it cannot be alerted.** An
alert is packaged at a cutoff mark, and a cutoff mark comes from streamed quotes, which only bound contracts have.
Turning such a contract into an alert needs its quotes on the stream within the session. The gateway cannot do
that yet: it subscribes once at connect (RB6).

What the live run does about it:

- **The lanes are given bound contracts only.** Stream rows plus the activity rows of bound contracts. Live has the
  expression refill ON, which tries at most 5 confirming contracts in ratio order for one with a mark. Broad
  contracts with high ratios would use up those tries ahead of a bound contract that can be alerted.
- **Every window records what was missed.** Each live signal is also evaluated with the broad rows included. A
  signal the lanes do not confirm but a broad contract would is listed under `needs_stream_promotion` on the
  `OS_ACTIVITY_INPUT_RECORD` line (contract, ratio, open interest, day volume, last trade age, reason
  `NOT_BOUND_NO_CUTOFF_MARK`) and counted in `needs_stream_promotion_count`. Nothing acts on it.
- **That count is the case for RB6.** It measures, per window, how many alerts stream promotion would add.

Tests (`tests/realtime/test_os_activity_input_rb5.py`): a signal only a broad contract would confirm stays
unconfirmed in the lane and is recorded with the contract; six broad contracts with higher ratios do not hide a
bound contract from the refill; the lane assembly itself confirms and packages a bound quote-only contract.

### 6.2 Lanes not yet reading activity

**O3 and O1 (stage 3, remaining).** OS participation is built (section 3.7). For the others the integration points are mapped:
- Hook: `assemble_advanced_options_native_inputs_cursor`, next to `attach_os_chain_verticals`
  (`advanced_options_native_loader.py:2128-2133`). One guarded read (savepoint, own statement timeout), memoised per
  cohort and cutoff so the three assemblies of a window see the same rows.
- First as a RECORD shadow that feeds the existing pure functions: `evaluate_os_participation` with
  `ContractParticipation` built from activity rows; `detect_option_participation` plus the floor for O1;
  `price_credit_vertical` with substituted leg volumes for O3 (inside `assemble_o3_inputs`, which runs before the
  preflight).
- A lane integration must not add an evidence row: any unavailable evidence row other than Equity context or O3 accepted inputs blocks
  the whole plan (`native_loader.py:2190-2203`). The batch ids and their hash go on the log line first, later into the
  plan identity as an optional field included only when non-empty, like `unmarked_instrument_ids`.
- Gaps in the activity row for OS: it has side premiums but no per-side volumes, no side-confidence split, and no
  20-minute window (FLOW20). These are needed only for the alternative confirmation and FLOW20, both of which need
  classified direction and stay on stream evidence.
- O1's print quality, aggressor, package and package evidence need individual prints. Package evidence refuses a
  package that binds no stored flow event; the OS v2 exception is the precedent for a non-print event.

**RB6, streaming allocation (stage 4).** No in-place subscribe or unsubscribe exists on main (the gateway subscribes
once at connect). AL10 phases 2 and 3 are the path. Rule to build: favour 0-2 DTE candidates, active setups and
monitored legs, let strong longer-dated candidates compete, with minimum residence and promotion / demotion hysteresis.

**Timing and tradability.**
- The 20-25 s REST lag is an observation. The pass records `late_arrivals` and the largest lateness per batch, which
  measures it every window.
- A 5-minute discovery cadence means a newly active contract can wait almost 5 minutes plus the fetch. REST names it
  for a later evaluation; it cannot recover an entry that has passed.
- Aggressor classification of REST trades (journal quotes at the trade's time for bound contracts, `/v3/quotes` for a
  few large prints) is not built. Until it is, REST premium stays unclassified.

## 7. Open checks

| Check | Why | How |
|---|---|---|
| REST `sequence_number` = stream `q`, and SIP ms = stream `t` | needed before any stream / REST merge or handoff | re-fetch Nov 24 trades for the 20 streamed control contracts (20-260 requests) and match against the Nov 24 journal copy. Local evidence cannot answer it: the per-trade REST sample covers only quote-only contracts |
| values of the REST `correction` field | the build excludes any non-zero code without knowing the codes | the Nov 24 sample did not store the field; RECORD stores it |
| REST conditions | the sample had exactly one code on every trade, none empty | holds on 57,396 trades; RECORD counts `not_included` |
| provider limit vs our budget | the provider documents 1,000 contracts for options quotes and wildcard trade subscriptions; our 900 = 599 Q + 301 T is our measured cap, not the provider's formula | verify the account's restriction and our transport budget separately. This design works under the stricter reading |
| capture after caps at the open | the caps were set on two quiet samples | the per-window measurement in RECORD |

From the Nov 24 sample (c6, local files): only the sequence number separates 1,552 groups of otherwise identical
executions, so a key without it would merge real trades. The store's key includes it.

## 7.1 From the provider's Python client (github.com/massive-com/client-python, commit 0998686, Nov 23 2026)

Read on Nov 25 for anything this design should use. Nothing here was called against the provider.

| Finding in the client | Use here | State |
|---|---|---|
| Its REST client keeps connections per host (pool size 10), with the comment that threaded clients otherwise redo the TLS handshake for most requests | our single-attempt transport opened a new session per request, up to 400 per window | **applied**: the trade pass keeps one session per worker thread for the pass |
| `GET /options/v1/unusual-trades`: trades the provider flags as unusual from real-time OPRA data, filterable by contract list and SIP time, each with `sequence_number` and `flags` | a possible further discovery source, market-wide in one paged call, and a second view of the sequence numbers | open: entitlement on our plan, the meaning of `flags` and the latency are unknown. Needs a provider probe (the user's yes) |
| `GET /options/v1/open-interest`: daily open interest per contract with an explicit `date` | the activity row's open interest reference date is assumed to be the session; this endpoint states it | open: same probe |
| `GET /options/v1/analytics/underlying`, `/expiration`, `/strike`: daily gamma and delta exposure, call and put walls, gamma flip, max pain | a cross-check for our own levels lanes (D15, I-LEVEL), not for RB | noted for the levels work |
| The websocket client sends `subscribe` and `unsubscribe` actions on a live connection and reconciles the two sets | RB6 needs in-place changes; the protocol supports them, our gateway subscribes once at connect | supports the RB6 design; not built |
| It logs every status other than `connected`, `auth_success`, `success`, naming `error`, `max_connections`, `slow_consumer`, `force_disconnect`, and notes the server can send one error per channel when it rejects subscriptions | our gateway handles `max_connections`; no handling of `slow_consumer` or `force_disconnect` was found in `advanced_gateway.py` on main | suggestion for the gateway (other worktrees own it; not changed here) |
| REST trade model: `conditions`, `correction`, `exchange`, `id`, `participant_timestamp`, `price`, `sequence_number`, `sip_timestamp`, `size` (a float), `decimal_size` | our parser reads the same fields and accepts a whole-number float size | no change. The client carries no table of correction codes, so that check stays open |
| `/v3/trades` page limit: default 5,000, maximum 50,000 | we use 5,000 under a 2 MB response ceiling | no change |
| Its retry set: 413, 429, 499, 500, 502, 503, 504 with backoff | we retry 5xx once and stop the pass on 429 | kept: stopping on 429 protects the shared account budget |
| Pagination follows `next_url` by path and query only | we also require an approved host and path | no change |

## 8. Before a deploy

- **Order.** The deploy validator requires the database's newest migration to equal the newest one the image carries.
  1. r177 first, validated against the database at 056.
  2. The deploy tool's migrate step with r184: plan (exactly 057 pending), apply, **harden**, verify.
  3. Options scheduler onto r184 with its switches, before the session's first Options window.
  4. Options window onto r184 with `REALTIME_V3_OS_ACTIVITY_INPUT`.
  5. Every other service stays on r177.
- **After 057, harden only with r184 or later.** A hardening run from an image that does not know the five relations
  passes its own audit and removes the app and API grants on them. The trade pass then fails every window (the cycle
  itself goes on) and the window reports `NOT_PINNED`. One hardening run from r184 restores the grants.
- **Only r184's 057.** r182's and r183's files have the same number and other contents. Whichever is applied first
  fixes the schema; the others then fail on the checksum.
- **Retention:** section 3.1.
- **Undo:** the switches off and the two services back to r177. The relations stay; nothing reads them.
- **Local disk.** A 17 GB rehearsal restore filled C: and stopped local Docker on Nov 25. Check free space first.

## 8.1 Still needs the user's yes

1. ~~Apply migration 057 on the VM and deploy r184 with the switches~~ done Nov 25 (OS input ON).
2. A provider probe for the open checks of section 7 (the sequence check, the two endpoints of section 7.1).
3. A push. The commit is local.

## 9. Release criteria for any lane reading activity

- A replay from recorded batch ids reproduces the evaluation.
- No duplicate aggregate contribution across a REST / stream handoff (needs the section 7 sequence check).
- Incomplete coverage is explicit on every row a lane uses.
- Capture measured after the caps, including openings and quiet periods.
- More actionable candidates than today, not just more candidates.

Three to five RECORD sessions are a starting sample. Elapsed sessions alone do not decide readiness.
