# G106 target design: Options platform for a 50-ticker universe (full chains, streamed contracts, detectors)

G106 (opened Nov 12 2026 at the user's request) is the Options expansion track, separate from G102, which completes the
work planned through last week (V3-1 runtime, O3 night 2, OA1/OA2, portal rows). Tracker: `G106_IMPLEMENTATION_MATRIX.md`;
plan: `G106_PLAN.md`; evidence: `G106_EVIDENCE.md`; first-day note: `G106_PLAN_20261112.md`. Draft of Nov 12.

User, Nov 12 ~17:35 UTC: a deep analysis of how the platform uses the provider's full option chains and streamed
contracts, and a strategy for a 50-ticker universe covering the scanners and detectors of
`docs/OPTION_PACKAGE_STRUCTURE_AND_STRATEGY_EVALUATION.md`, with more detectors across structures and objectives/styles;
questions welcome. This is a design draft for the user's decisions (section 9). Nothing changes live from it.
Companion: `G106_PLAN_20261112.md` (V4, O1 diversity, evaluation of the two earlier docs).

**Principle: scan wide, watch narrow, confirm with the stock.** Full chains find what is unusual on every contract of
every name; streamed contracts prove how it traded; the stock stream says whether the move supports it. Tradable alerts
need all three; anything less is an observation.

## 1. What the provider gives us (and what to verify)

| Capability | What it is | Limit | Status for us |
|---|---|---|---|
| Options **quotes** stream | Every NBBO change per subscribed contract, real time | **1,000 contracts per connection** (provider docs); one Options connection (a second fails) | Using 72 |
| Options **trades** stream | Every trade per subscribed contract (size, price, exchange, conditions) | Not stated in the docs we hold | Subscribed with quotes for the same 72 |
| **Chain snapshot** (REST) | Per contract: day volume, prior-settlement OI, last trade, NBBO, IV, Greeks; ~250 contracts per request | Our own ceiling 64,000 requests/day (`MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING`) | Every 5 min, 0-60 DTE, +/-20% strikes |
| Per-contract trades / quotes history (REST) | Recent trades and quotes of one contract | Request budget | **Not used; entitlement to verify** |
| Contract reference, aggregates | Listings, expiries; minute/day bars per contract | Request budget | Listings used at preparation |
| Stocks stream + REST | All equities' trades/quotes/bars; short interest, float, fundamentals | Stocks entitlement | Live for the Equity universe (25) |
| Index values (VIX, VVIX) | Index feed | **Entitlement unknown** | Not used |

To verify read-only before the design is final (Q5): whether a trades-only subscription can cover more contracts than
the 1,000 quote limit, the per-contract trades/quotes REST entitlement, index entitlement, and whether a second Options
connection can be bought.

## 2. The two data paths today, measured (Nov 12)

| | Full chains (breadth) | Streamed contracts (depth) |
|---|---|---|
| Contracts | 17,827 per window across 9 names (SPY 5,054, QQQ 5,379, IWM 2,381, MSFT 1,236, TSLA 1,115, AAPL 877, AMZN 728, NVDA 657, NFLX 400) | 72, fixed at preparation (C6 v2) |
| Cadence | One snapshot per 5-minute window | Every trade and quote change, real time |
| Cost | ~78 requests and ~17 MB per window; 1.5-14 s per name (sequential); ~2,900 requests by 17:33 | Market-state ~16% of a core (after V3-1.6), flow ~6-8%; journal ~3.4 GB by 17:13 (~8 GB/day) |
| Stored | `rt.option_breadth_current`: one row per contract, overwritten each window (no intraday history) | Raw: journal file on disk. Database: retained flow events, marks, detector evaluations, packages, alerts, checkpoints |
| Knows | Volume, OI, NBBO, IV/Greeks at the snapshot | Each trade's size, time, side (at ask / at bid / inside), sweeps, blocks, clusters |
| Cannot know | Who bought or sold, when inside the 5 minutes, sweeps | Anything about the other ~17,750 contracts |
| Feeds | Options Flow, Activity, Screener, Unusual-activity screens | Options Alerts (O1, OS1, OS2; O3 soon), marks, trade tape |

## 3. Target architecture for 50 names

```text
Layer C  Stock stream (all 50)  -> trend, levels, setups, earnings calendar, HV, short interest
Layer A  Chain scan (all 50, every 5 min, 0-60 DTE +/-20%)
           -> unusual volume/OI, premium leaders, IV surface (term, skew), OI walls / dealer gamma, expected move
           -> OBSERVATIONS (screens, Alerts "observations" section)  +  PROMOTION FLAGS
Layer B  Stream (one connection, 1,000 quote slots)
           core set   ~600  chosen at preparation from yesterday's + pre-open chain activity (V4 buckets, ~12/name)
           promotion  ~250  filled each window from Layer A flags (warm-up, evict quietest, never an alert leg)
           reserve    ~150  second legs of packages, open alerts' legs, confirmations
           -> trade-level evidence: aggression side, sweeps, blocks, clusters, repeat buying
Layer D  Detectors (registry; each declares inputs A/B/C/H, objective, structures, cadence)
           -> candidates -> package builder (structures) -> evaluation ladder -> ranking + caps
           -> TRADABLE ALERTS (needs B evidence + package + direction/range context from C)
              [Nov 19 QR9: replaced by the per-detector information-set contract, section 13.1]
Layer H  History (new): daily close chain snapshot per contract; IV per name/tenor; OI day-over-day
           -> IV rank/percentile, OI change (opening confirmation), outcome research
```

The promotion pool is the key new capability: today the streamed set cannot change during the session, so activity on
any of the other contracts can never become a tradable alert. With promotion, Layer A finds the NVDA-like contract on
any name within one window and Layer B starts proving it from the next.

## 4. Capacity for 50 names (estimates; gates measured on a copy)

HISTORICAL (Nov 12 estimates, kept for the record; QR9 Nov 19). The live universe and budgets are in the G102/G106 matrices and the effective-policy matrix (section 13.5), not in this table.

| Item | 9 names today | 50 names (estimate) | Gate / mitigation |
|---|---|---|---|
| Chain contracts per window | 17.8k | ~45-55k (3 big index ETFs ~13k, ~10 sector ETFs ~8k, ~37 stocks ~30k) | List of 50 (Q1) fixes the number |
| Chain requests | ~78 / window, ~6k / day | ~200-230 / window, ~16-18k / day | Under the 64k/day ceiling; no raise needed |
| Chain capture time | ~50 s sequential | ~3 min sequential | Parallel pages (4-6 workers) to finish in ~60 s; per-name degrade on failure (exists) |
| Chain storage | 18k current rows | ~50k current + ~50k/day close history (~20 MB/day) | New history table (Layer H) |
| Streamed contracts | 72 | 600 core + 250 promotion + 150 reserve = 1,000 | Provider ceiling; more needs a second connection (Q5) |
| Market-state / flow CPU | ~16% / ~7% of a core | messages grow ~8-12x (estimate) -> 1.5-2 cores | V3-1.6b (18:13 today), then V3-1.4 shards across processes; V3-1.3 replay at 3x first |
| Journal | ~8 GB/day | ~60-90 GB/day raw | Retention days for raw journals (Q6), compressed archive, quote conflation for promotion-pool contracts |
| Options window run time | 13-37% of 300 s | must stay under ~50% | Per-detector budgets; window profile (hash/JSON of package evidence is today's largest cost) |

## 5. Detector and scanner catalog

Objectives/styles: **D** directional, **I** income (sell premium, defined risk), **V** volatility, **E** event,
**P** positioning context. Inputs: A chain, B stream, C stock, H history. Output: OBS observation, PKG tradable package.

| Id | Detector / scanner | Style | Inputs | Output and structures | Status | Phase |
|---|---|---|---|---|---|---|
| O1 | Volume/OI participation (day vol >= 3x prior OI + print rules) | D | B (+A for promotion) | PKG long call/put | Live, 72 contracts; cap missing (O1D) | P0 cap, P1 promotion |
| OS1 / OS2 | Stock-led signal -> option package | D | C + B | PKG long call/put | Live | P1 debit-spread variant |
| O3 | Range locator: credit vertical from OI concentration + trend | I | A + B + C | PKG put/call credit vertical | Night 2 tonight (R44) | P0-P1 |
| O2 | IV smile distortion | V | B (A later) | OBS | Running, model not accepted | P3 after calibration |
| U-SCAN | Unusual activity (vol/OI >= 3, prior OI >= 500, tier minimums) | D/P | A | OBS + promotion flag | Screens live | P1 observations section |
| F-SWEEP | Multi-exchange sweep cluster, short-dated | D | B | PKG long option / debit vertical | Flow profile S exists, no detector | P2 |
| F-BLOCK | Large single prints at/through the ask or bid | D | B | PKG / OBS | Profile B exists | P2 |
| F-ACCUM | Same-side buying in one contract across windows | D | B (+H) | PKG swing debit vertical | Profile A exists | P2 |
| F-0DTE | Index 0DTE gamma activity | D | B + C | PKG long option (0DTE) | G101 | P2 with V4 0DTE buckets |
| V-TERM | Term-structure inversion (front IV / back IV > 1.3) | V/E | A | OBS; later calendar spread | New | P1 (cheap) |
| V-SKEW | 25-delta put/call skew extreme vs own history | V/D | A + H | OBS; later risk reversal / vertical | New | P1 obs, P3 with history |
| V-RICH | IV well above HV20/HV30 (variance premium) | I/V | A + C | PKG credit vertical / iron condor (with O3 locator) | New | P2 |
| V-CHEAP | IV below HV or low IV rank | D/V | A + C + H | PKG long option / debit vertical / calendar | Needs ~20+ sessions of history for rank | P3 |
| E-EARN | Earnings: expected move (ATM straddle) vs history, IV crush after | E/I | A + C (calendar) | OBS before; PKG condor/credit after the event | New (calendar live) | P2 |
| P-WALL | OI walls and dealer gamma by strike (pin/magnet levels) | P | A | OBS; feeds O3 and stock targets | New | P1 |
| P-OICHG | Day-over-day OI change confirming opening flow | P | H | Confirms/refutes yesterday's O1 alerts | New (needs Layer H) | P1 start storing, P2 use |
| R-REGIME | Universe put/call volume ratio, average skew, (VIX/VVIX if entitled) | P | A (+index) | Regime filter for all detectors | New | P2 |
| I-WHEEL | Cash-secured put on a name at support with rich IV | I | A + C | PKG cash-secured put (research) | Family registered, no detector | P3 |
| Parked | Put-call parity deviation; silent LEAP accumulation; dark-pool convergence; <50 ms gamma squeeze | - | - | - | Low value or data we lack | Revisit after P3 |

Structures by objective (what the package builder must cover): directional = long call/put, debit verticals; income =
credit verticals, iron condor, cash-secured put; volatility = long straddle/strangle, calendar/diagonal; event = condor
or credit spread after the event, straddle observation before it. Every package keeps the existing rules: exact legs,
signed economics recomputed, execution false, the evaluation ladder (OBSERVATION / INDICATIVE / QUOTE_PAPER /
EXECUTION).

## 6. Alert policy across 50 names

- Two products: **observations** (Layer A; up to 3 per name and 20 per window, ranked by premium) and **tradable alerts**
  (Layer B evidence + package + context; at most 3 new per name per run and 20 per run; one row per contract and side).
- Ranking (flow policy order): complete evidence, aggression confidence and consistency, premium and size, cluster
  strength and exchange diversity, volume/OI, freshness; plus a confirmation bonus when two independent detectors agree
  (O1 + OS2, F-SWEEP + stock breakout).
- Promotion pool priority: contracts flagged by U-SCAN with the highest premium per name, round-robin across names so
  one name cannot take the pool; a promoted contract stays at least 3 windows; open alerts' legs are never evicted.
- Every detector reports its lane state each window (as today), so a silent detector is visible.

## 7. Data model additions

| Addition | Purpose | Size |
|---|---|---|
| `option_breadth_daily` (close snapshot per contract) | IV rank/percentile, OI change, skew history, outcome research | ~50k rows/day |
| IV summary per name/tenor per window (ATM IV 7/30/60 DTE, 25-delta skew, expected move) | V-TERM, V-SKEW, E-EARN, regime; cheap to read | ~50 x 78 rows/day |
| Promotion ledger (contract, window promoted/evicted, reason, slot) | Coverage accounting; replay of what was watched when | ~1-2k rows/day |
| Detector registry rows (inputs, cadence, caps, policy hash) | One place to turn detectors on/off per session | small |

Start Layer H now: history has value only once it has accumulated, so the daily close snapshot should be the first
thing built.

## 8. Phased roadmap

| Phase | Scope | Gate |
|---|---|---|
| P0 (this week) | O1D.1 per-name cap; Layer H daily close snapshot; O3 night 2; V4.1 profile + V4.2 capacity replay (V3-1.3) | Replays on Nov 10-12 data |
| P1 (next week, 9 names) | V4 depth; observations section (U-SCAN, V-TERM, P-WALL); promotion pool design + copy rehearsal with a replayed day; IV summary table | Promotion keeps Options run under 50%, no eviction of alert legs |
| P2 (25 names = the Equity universe) | Chain scan 25 (parallel pages), stream 25 x ~16 + promotion; F-SWEEP/F-BLOCK/F-ACCUM, V-RICH, E-EARN, R-REGIME; market-state shards (V3-1.4); journal retention | CPU and window time on a copy at 25; user's universe yes |
| P3 (50 names) | Chain scan 50, stream 600/250/150; V-CHEAP, V-SKEW with history, I-WHEEL; O2 acceptance | 20+ sessions of Layer H; capacity on a copy at 50 |
| P4 (continuous) | Outcome research per detector in the Model Lab from archived data (hit rate, move after the alert by structure, calibration; no live paper P/L, user Nov 12); retire weak detectors; accept models | Out-of-sample evidence |

## 9. Decisions needed from the user (answered Nov 12, section 10)

1. **The 50 names**: which tickers (the 25 Equity members plus which 25)? How many index/sector ETFs? This sets the
   chain size (about 45-55k contracts per window) and the per-name stream share.
2. **Objective priority**: rank directional intraday (0-2 DTE), directional swing (1-3 weeks), income (defined-risk
   premium selling), volatility/event. This orders P1-P3 and the stream buckets.
3. **Alert volume**: roughly how many tradable alerts per day you want to review (for example 10-30), and whether
   observations should sit on the Alerts page or only in the Screener.
4. **0DTE**: index ETFs only, or every name with daily expiries?
5. **Provider checks**: may I run read-only calls to verify trades-only wide subscription, per-contract trades/quotes
   REST, index entitlement, and the price of a second Options connection?
6. **Storage**: how many days of raw journals to keep at ~60-90 GB/day (disk: C: 368 GB free, Docker volume 852 GB),
   and archive or drop after?
7. **Paper tracking**: should every tradable alert get quote-paper P/L tracking to grade detectors (needed for P4)?
8. **Request budget**: keep the 64,000/day ceiling (enough for 50 names at ~18k/day), or reserve headroom for
   promotion-pool REST trades checks?

## 10. User decisions (Nov 12 ~18:00 UTC) and what they change

| # | Decision | Effect on the plan |
|---|---|---|
| 1 | The 50 names are not chosen yet | Not needed before P3. Design every budget as a per-name formula (chain pages, stream share, promotion share); only the ETF/stock mix moves the estimates (big index ETFs carry ~5k contracts each, single stocks ~400-1,200) |
| 2 | Objective order: directional intraday, directional swing, income, volatility/event | Phases follow it: P1-P2 intraday (O1 + promotion, F-SWEEP, F-BLOCK, F-0DTE), then swing (F-ACCUM, OS1/OS2 debit spreads, P-OICHG), then income (O3, V-RICH, I-WHEEL), then volatility/event (V-TERM, E-EARN, V-SKEW, V-CHEAP) |
| 3 | No alert count limits, but alerts must cover the universe, not concentrate on one name | Fairness instead of totals: at most 3 new alerts per name per run, names served round-robin by rank, a promotion pool shared round-robin; a coverage metric per session (names with an alert or observation per hour) reported by the watcher |
| 4 | 0DTE: indexes yes; stocks on their weekly expiry day | V4 buckets: index ETFs keep the daily 0DTE bucket; single stocks get a 0DTE bucket only on the day one of their expiries ends (Fridays, and other listed weekdays where they exist) |
| 5 | Read-only provider checks allowed; REST calls are unlimited | REST checks after the close (per-contract trades/quotes, index snapshot, rate behaviour). Stream checks (trades-only beyond 1,000, a second connection) never during a session: a second Options connection can disconnect the live one; run them on a weekend with the stream stopped, or ask the provider. Unlimited REST makes the "fetch trades on demand" route cheap: recent trades + quotes of each flagged contract every window give side and urgency without a stream slot |
| 6 | Journals: my recommendation; needed for the Model Lab and backtests? | Yes (see 10.1) |
| 7 | No paper P/L tracking | Detector grading is offline in the Model Lab from archived data (10.1), not live paper positions; P4 changes accordingly |
| 8 | Request headroom: my recommendation | Keep a self-imposed guard against runaway loops, sized well above need: ~30k/day expected at 50 names (chains ~18k, preparation ~6k, on-demand trade checks ~4-6k) -> guard 150k/day plus a per-minute limiter; applying it is a ceiling change at the build that needs it |

### 10.1 Raw journals and research data (recommendation)

The raw journal is the only complete record of every trade with the NBBO it traded against, which is what side
classification, sweeps and every flow detector need; backtesting a new detector means replaying it (as the V3-1.6b
proof replayed Nov 11). Keep three tiers:

| Tier | What | Retention | Size (72 contracts today / ~1,000 at 50 names) |
|---|---|---|---|
| Hot | Raw journal files on the journal volume | 10 sessions | ~8 GB/day / ~60-90 GB/day |
| Archive | The same files compressed (zstd) on an archive disk | 12 months, then review | ~1-2 GB/day / ~10-15 GB/day (~3-4 TB/year at 50 names) |
| Research datasets (Model Lab) | Built nightly from the journal and chains: every trade with its NBBO at trade time and side; 1-minute NBBO bars per contract; every 5-minute chain snapshot (all contracts) and the daily close | Permanent | ~0.3-0.6 GB/day at 50 names (Parquet) |

The research datasets are what backtests read day to day; the archive is for rebuilding them when a detector needs
something new. The per-window chain snapshots (not only the daily close) are worth keeping permanently: they let chain
detectors (U-SCAN, V-TERM, P-WALL, GEX) and the promotion pool be replayed exactly.

## 11. Existing analytics to reuse (not in the live realtime path today)

`backend/options/analytics` already implements most chain analytics; only the older developer ("forward") pipeline
uses them (`realtime/forward_ingestion.py` -> `OptionAnalysisEngine`; gamma profiles were stored in
`option_gamma_profiles`, migration 021, in that pipeline's database, not in the live realtime database). The advanced
realtime path uses only `greeks`, `marks`, `alert_selection`, `eligible_chain_projection`, `flow_projection`,
`contract_filters` and parts of `chain_analysis`.

| Module | What it computes | Where it goes in this plan |
|---|---|---|
| `gamma_exposure` | Per-strike gamma exposure (GEX), dealer-sign convention kept separate as a hypothesis, gamma flip point, gamma walls | Layer A per name per window from breadth rows (OI + our local IV); feeds P-WALL, O3's range locator, 0DTE pin risk (F-0DTE), regime (negative dealer gamma -> trend-day risk for intraday alerts), and target/stop levels next to stock levels on the ticker page |
| `oi_walls` | OI concentration clusters | P-WALL, O3 |
| `open_interest_change` | OI build/unwind classified with volume confirmation, ranked builds | P-OICHG (needs the daily close history, 10.1): confirms yesterday's O1 alerts as opening |
| `iv_context`, `iv_comparability` | Current comparable IV against its lookback (relative IV / IV rank inputs), with comparability rules | V-CHEAP, V-RICH, E-EARN, alert context ("IV at 85th percentile") once history exists |
| `volatility_risk_premium`, `realized_volatility` | Matched-maturity ATM IV vs realized volatility (variance risk premium) | V-RICH / V-CHEAP from day one (needs no IV history: HV comes from stock bars) |
| `smile`, `surface_followup` | Smile residuals, surface follow-up | O2 (running, not accepted), V-SKEW |
| `options/strategies` (`engine`, `gates`, `payoff`, `scenarios`, `registry`) | Strategy gates incl. gamma walls, payoff and scenarios per structure | The package builder for debit/credit verticals, condors, cash-secured puts |

User, Nov 12 18:10: the legacy forward pipeline does not run from this code base, so these modules can be copied
into the realtime path and updated directly; no compatibility with the old pipeline is needed. Wiring them to the breadth rows is mostly adapters (inputs: strike, type, expiry, OI, local IV, rate, dividend), so
GEX, OI walls and the variance risk premium can be P1 observations for all 9 names, before V4.

## 12. Further questions to sharpen the plan

1. **Intraday exits**: should intraday alerts carry a model target and stop (OA2) and expire at the session close?
2. **Liquidity floor for alerts**: minimum OI / day volume / bid-ask spread (for example spread under 10% of mid)?
3. **Price floor**: skip very cheap contracts (for example under $0.20) as lottery tickets, or keep them?
4. **Income structures**: defined risk only (credit verticals, condors), or cash-secured puts too?
5. **Earnings**: suppress directional alerts that span an earnings date, or label them?
6. **Delivery**: portal only, or later phone/e-mail notifications for chosen detectors?
7. **Archive disk**: where should the journal archive live (a second internal disk, external drive, NAS, cloud)?
8. **Model Lab**: run detector backtests nightly on this machine after the close, or on demand?

## 13. Detector quality review changes (QR9, Nov 19 EOD; `G106_DETECTOR_QUALITY_REVIEW_20261118.md`, matrix section 8)

### 13.1 Per-detector information-set contract
The rule "a tradable alert needs streamed (Layer B) evidence" is replaced. Each detector declares the information it needs to
decide (required) and what only adds context. An alert carries an evidence identity for exactly that set. A missing required
input is UNAVAILABLE for that lane, never a silent pass.

**Implementation distinction, Nov 21:** this table describes the information-set design and Nov 19 observations,
not a complete list of active gates. OS RATIO still requires qualifying watched-contract participation; the stock-only
arm is RECORD in the latest mode table. O3 currently uses watched pairs, accepts dated activity from either leg, and
requires its trend assessment. F0DTE also checks side confidence, delta, spread and other policy constraints. O1's
aggressor gate is mode-dependent; its independently confirming direction gate is now implemented but remains RECORD
under section 12 of the matrix. See the [resumed review](G106_DETECTOR_QUALITY_REVIEW_20261121.md) and matrix DQ1–DQ6
for current-cutoff setup validity, broader expression selection and outcome requirements. These follow-ups do not
change the current policies or their hashes.

| Detector | Required to decide | Context only | Evidence identity | Nov 19 note |
|---|---|---|---|---|
| O1 | Watched contract: day volume / prior OI (ratio), liquidity floor, 0DTE gate, recent aggressor side | Stock thesis (QR6), FLOW20 | The contract's stored prints | 130 alerts, 33 published; the stock thesis opposed 59 of 76 detected (QR6) |
| OS1 / OS2 | Stock signal (5m bars) and an expression contract with a usable cutoff mark | Contract participation (vol/OI, FLOW20), bounded stock-arm pick | Its own evaluation (QR13): the signal plus one leg; prints only if stored | All 6 confirmations were one 0DTE put chosen by vol/OI; QR14 gates 0DTE |
| O3 | Chain pair, dated activity per leg, leg marks, structural levels | OI walls, trend | The pair's legs and their marks | 0 structural passes; dated-activity source unavailable 585 times |
| F0DTE | 0DTE contract volume threshold inside the entry time | Index trend | Today: a stored flow row (QR11 removes this prerequisite) | 0 triggers (618 below the volume threshold) |
| REST enrichment (B4) | Not a detector: per-window classification of chain candidates | - | Its record lines | Coverage median 0.354 |

### 13.2 B4 on-demand enrichment ahead of B3 promotion
On-demand REST enrichment of chain candidates (B4) comes before promoting more contracts into the stream (B3). Nov 19 measured, as a RECORD side process:
- 77 windows, 19,619 requests (median 236, max 560 per window), 0 rate-limit responses.
- p95 latency at most 1.2 s; median close 55 s.
- Classified coverage median 0.354 (0.10-0.76); 45.6% of verdicts UNKNOWN.

B4 gives every chain candidate a side verdict without a stream slot. B3 promotion waits until B4 coverage says which contracts are worth a slot. Before B4 informs any decision it needs:
- a coverage floor (seed: classified share >= 0.25 per window; Nov 19: 61 of 75 windows);
- a close-time bound (seed: < 60 s; 11 windows exceeded it).

### 13.3 AL11: a preregistered gate on usable expression coverage
AL11 changes from "O1-ready legs" to the share of decided signals that have a usable expression:
- a contract or package with a usable cutoff mark;
- within the detector's role band (13.4);
- not 0DTE unless the detector is F0DTE.

AL11 is measured per lane from LANE_FUNNEL_RECORD (QR5) and the stock arm (QR7). Nov 19 baseline:

| Lane | Usable expression |
|---|---|
| OS1 | 3 of 5 confirmed packageable, all on one 0DTE contract, so 0 under the gate |
| OS2 | 1 of 1 |
| OS stock arm | TOP 44 of 416 signal-windows (10.6%) |
| O1 | 351 packaged of 788 past the aggressor stage |
| O3 | 0 |
| F0DTE | 0 |

- **Preregistered seed:** a lane may go ON only with usable-expression coverage >= 50% of its decided signals over 3 consecutive sessions in RECORD.
- **Scope:** this changes how AL11's go/no-go is scored from its next version on. AL11 v3 slot selection (scored GO on Nov 19, ON for Nov 20 by the live session) is not affected.
- **Outcome scoring:** the package horizon (QR8).
- These seeds are uncalibrated and are fixed before the data is seen.

### 13.4 Role-specific delta bands
AL9's single band (|delta| 0.25-0.70) is replaced by bands per leg role (seeds, |delta|):

| Role | |delta| band | DTE |
|---|---|---|
| Long single (O1, OS expression) | 0.30-0.60 (QR7) | 1-45 |
| Debit vertical, long leg | 0.40-0.65 | - |
| Debit vertical, short leg | 0.20-0.40 | - |
| Credit vertical, short leg (O3) | 0.15-0.35 | - |
| Wings (condor CR3, butterfly BF1) | 0.05-0.20 | - |
| F0DTE | its own policy | 0 only |

### 13.5 Effective-policy / capability matrix generated from code
- One generated table per window service start: every switch, its value, the policy version and hash, and which lanes it changes.
- Generated from the code (switch readers and policy documents), not maintained by hand. It supersedes the hand-kept lists in this document and the handovers.
- The generator follows QR5, whose LANE_FUNNEL_RECORD already names each lane's policies.

### 13.6 Evidence from Nov 19 that changes the plan
- **OS v2:**
  - vol/OI on an expiring contract is high by construction, so v2 confirmed only a 0DTE deep-ITM put (QR14 gate, RECORD then ON).
  - The bounded stock arm (QR7) found no eligible contract for any confirmation, because the window has no chain read. That makes B4 (13.2) the next dependency of OS, not more v2 thresholds.
- **O3:** the refill cannot help while the decision and the dated-activity source reject every pair. The activity source availability comes first.
- **O1:** most picks run against the stock thesis (QR6). QR10 (activity baselines by time, underlying, side, DTE and moneyness) replaces the universal vol/OI ranking after about 5 sessions of chain copies.

### 13.7 O1 has no direction model (Nov 18-19 evidence; live session EOD analysis `evidence/eod-20261119/EOD_ANALYSIS.md`, `EOD_O1_F0DTE.md`)
**Evidence:**
- O1 takes its direction from the contract type that shows participation. On Nov 19 that meant 38 alerts, all bullish calls or call debit verticals, on a day when all 11 names fell about 3%.
- 324 of the 327 packages were calls.
- Close outcome -33.5% (6 of 35 positive). Nov 18: 16 bullish alerts, -18.2%.
- The stock thesis agreed with 0 of the 38 (QR6). The flow-BULLISH alerts did worst (-66%, n = 5).
- The STRICT aggressor rule (RECORD) would have kept 12 (-24.1%): fewer losers, still no direction.
- Day volume / prior OI on calls into a falling market is dip-buying or closing activity as often as it is directional intent. The ratio cannot tell which.

**Design change (O1 and QR12):**
1. **Direction comes from a thesis independent of the contract type**: the stock thesis (QR6 O1_STOCK_CONFIRMED: trend / VWAP / momentum on the 5m bars) or a name-level flow verdict with coverage. Participation on a contract only says where the activity is.
2. **Unconfirmed is not tradable:** an O1 event whose direction is not confirmed (UNKNOWN or CONFLICT) becomes an observation, not a tradable alert. Confirmed and opposed events are recorded with their outcome.
   - Replay on Nov 19: 0 of 38 confirmed, so 0 tradable O1 alerts instead of 38 at -33.5%.
   - Before any ON, the same replay on Nov 18 and every RECORD day after it.
3. **Watched-set side balance (AL8)**, so that puts can participate at all. On Nov 19 the packages were 324 calls to 3 puts. Without balance, a direction rule can only remove alerts on down days, never express them.
4. **QR12 reversal lane:** activity against the stock trend (calls bought into a selloff) is a reversal hypothesis. It is judged only after a confirmed reversal on the stock: a higher low and a reclaim of VWAP or an opening-range level. Until then it is never a trend-following O1 alert.

**Preregistered measurements** (RECORD, from QR6 lines and the package horizon QR8): the outcome at the horizon by identity state (CONFIRMED / OPPOSED / UNKNOWN / CONFLICT) and by market direction of the day, over at least 5 sessions including up days.
- **ON condition (seed):** CONFIRMED beats all-O1 at the horizon on both up and down days, with n >= 30 confirmed alerts.

## 14. Published research basis and the consolidated plan (Nov 20 2026; `G106_FLOW_STUDY_REVIEW_20261120.md`, matrix section 10)

User, Nov 20: choose the strategies from the flow policy and published option research, not from assumption. Eleven
studies were checked at abstract level. They measure stock returns over days to weeks; none proves an intraday option
package on our names, so every item below is replayed and recorded before it can alert.

### 14.1 What the research supports

| Supported | Not supported |
|---|---|
| Signed option volume per underlying, calls against puts, from buyer-initiated opening trades (Pan and Poteshman 2006; Ge, Lin and Pearson 2016) | One contract's day volume against its open interest as a direction |
| The same score from the first 30 minutes, for the rest of the day (Bergsma, Fodor, Singal and Tayal 2020) | A per-contract alert in the first minute from that ratio |
| Chain-only measures at a horizon of days: call-put implied-volatility gap, smirk, option-to-stock volume (Cremers and Weinbaum 2010; Xing, Zhang and Zhao 2010; Johnson and So 2012) | Small prints as institutional evidence: trades of up to 10 contracts are a retail measure, and retail loses on average (Bryzgalova, Pavlova and Sikorskaya 2023) |
| Abnormal volume in short-dated out-of-the-money calls before events (Augustin, Brenner and Subrahmanyam 2019) | Reading the side of every trade from quotes: the quote rule is right about 80% of the time at best (Savickas and Wilson 2003) |

Limits that follow: we have no opening / closing flag (volume above prior open interest is a proxy and fails on 0DTE);
about 31% of stored premium has a usable side.

### 14.2 Institutional evidence (a label, not a trade signal)

A print or cluster carries the label when it is single-leg; is at least 100 contracts or meets the flow policy's Block
or Ultra-short floor for its tier, or belongs to a FINAL Sweep or Accumulation cluster; has its side at HIGH or MEDIUM
confidence at or through the ask or bid; and states its opening proxy (never on 0DTE).

### 14.3 One plan: the study candidates folded into the existing rows

The study adds no separate track. Each candidate sharpens rows that already exist.

| Candidate | What it is | Existing rows it belongs to |
|---|---|---|
| S1 opening flow score | Signed premium per name in the first 30 minutes; the contract is chosen separately | Direction model 13.7 and QR6 (O1), QR3 / FLOW20 (OS), B4 enrichment for unstreamed contracts, OP2 for where the volume is |
| S2 institutional label | 14.2 on O1 and chain-scan records | OP3 (multi-leg), OP4 and D3 / D4 (clusters), D17 U-SCAN |
| S3-S5 chain measures | Implied-volatility gap, smirk, option-to-stock volume, daily | D12 V-SKEW, H1 history; the parity deviation leaves "Parked" in section 5 and becomes an observation |
| S6 pre-event activity | Abnormal volume in short-dated OTM calls, observation | D17 U-SCAN, OP2, D13 E-EARN (calendar) |
| Drop | Contract volume / OI as direction; small-print profile rows as institutional; ratio alerts on 0DTE | 13.7 and QR10 (direction and baselines), S2, AL6 and QR14 (0DTE gates, already ON) |

### 14.4 Maintained S1 and SP6 research tools (Nov 22 2026)

Branch `g106-s1-sp6-research` promotes S1 from the one-off ops runner into
`backend/research/options_opening_flow.py` with the offline CLI
`backend/scripts/evaluate_options_opening_flow.py`. The versioned observation keeps acquisition-start coverage
separate from score qualification, records bullish/bearish classified premium and its share, and compares the score
with the stock's own opening-window momentum on the same name-days. No contract is selected and
`execution_permission` is false. On the retained Nov 10-19 exports the maintained default cell produced 93 name-days
and 11 research candidates; flow-signed mean returns were -0.35% at +60 minutes and the close, while the same-row
momentum control was +0.71% and +0.46%. All opening captures were partial. This confirms the earlier negative reading;
it does not qualify S1.

The same branch adds SP6 in `backend/research/f0dte_baselines.py` and
`backend/scripts/evaluate_f0dte_baselines.py`. For each stored F0DTE alert it compares the actual cutoff contract with
a causal same-direction 0DTE alternative in a preferred <= 0.05 or acceptable <= 0.10 absolute-delta-distance tier,
then records the stock's completed five-minute direction. Option outcomes reuse DQ6 ask-in/bid-out pricing, fees,
capital at risk and missingness. The retained Nov 20 run valued all three F0DTE alerts; one had an acceptable-tier
matched contract and two had no eligible match. One session and one pair cannot decide F0DTE's mode. Both tools are
offline only: no database writes, provider calls, runtime switches, alerts or execution permission.

S1-FB (Nov 23, uncommitted on this branch) adds false-breakout labels: `backend/research/options_false_breakouts.py`
with the offline CLI `backend/scripts/evaluate_options_false_breakouts.py`. Per name-day it labels the first 5m close
beyond the 15- and 30-minute opening range and beyond the OS band (prior close +/- 0.5 ATR14), whether a later close is
back inside within 30 / 60 minutes (FALSE) or beyond the opposite side (REVERSAL), the S1 signed premium known at the
breakout bar's end (all DTE and without 0DTE), the path after the fade, and candidate alert-guard rules as exits against
holding. On Jun 30 - Nov 20 (102 sessions, 16 names) 58-59% of breakouts at every level were back inside within 30
minutes; 30 minutes after the fade the stock was beyond the opposite side 5% (OR15), 1.5% (OR30) and 0.2% (OS band),
and holding instead of exiting at the fade changed the result by -9 to +8 bp (only OR15 to the close, -9 bp, excluded
zero). The opening flow did not separate false from true breakouts on Nov 10-19 (false within 30 minutes, flow agreeing
vs disagreeing: OR15 51% vs 56%, OR30 48% vs 54%, OS 54% vs 67%). Evidence and the recommended guard statuses:
`research/false-breakout-20261123/RESULT.md` in the recovery folder. Stock returns stand in for long premium;
`execution_permission` is false.
