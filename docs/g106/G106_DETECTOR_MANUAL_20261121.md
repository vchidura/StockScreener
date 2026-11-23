# Options detectors manual: what is built and what is planned (Nov 21 2026)

A plain-language guide to every Options detector, scanner and planned model. Rules and numbers are read from the code
on `main` at `4edd770`; modes come from `backend/.env.live-switches` (the Nov 20 images, still live) and from matrix
section 12 (the Nov 23 plan, image r158, not deployed yet). The tracker stays
[`G106_IMPLEMENTATION_MATRIX.md`](G106_IMPLEMENTATION_MATRIX.md); this manual does not replace it. A review of whether
the strategies make sense in rising and falling markets is in
[`G106_STRATEGY_REVIEW_20261121.md`](G106_STRATEGY_REVIEW_20261121.md).

## 1. Words used here

| Word | Meaning |
|---|---|
| Lane | One detector's path through an Options window (O1, OS1, OS2, O3, F0DTE, O2) |
| Window | One Options run, about every 5 minutes during the session |
| Watched contract | One of 24 contracts per name (384 for 16 names) whose trades and quotes are streamed. Alerts can only be built on these today |
| Chain | Every listed contract of a name (about 23,700 for 16 names), read as a snapshot about every 5 minutes: volume, open interest, quotes, IV. No individual trades |
| Vol/OI ratio | A contract's volume today divided by its open interest at yesterday's settlement |
| Package | The exact trade an alert proposes: legs, entry price, risk. Nothing is ever sent to a broker |
| OFF / RECORD / ON | OFF: not running. RECORD: runs and writes a log line of what it would do; changes nothing. ON: changes alerts |
| Bullish / bearish | Bullish = profits if the stock rises (long call, call debit spread, put credit spread). Bearish = the mirror |

## 2. The whole system on one page

**Detectors that can raise a tradable alert**

| Lane | Idea in one line | Trades it proposes | Live now | Nov 23 plan |
|---|---|---|---|---|
| O1 | A watched contract trades at least 3x its open interest today | Long call or put; call or put debit spread | ON | ON, with print quality ON and the 5 s mark tolerance ON |
| OS1 | The stock breaks out of a band around yesterday's close; an option then confirms | Long call or put | ON (v2) | ON, plus setup revalidation in RECORD |
| OS2 | The stock breaks out, pulls back, and resumes; an option then confirms | Long call or put | ON (v2) | Same as OS1 |
| O3 | Sell a credit spread in the direction of the 30-minute trend, on strikes that show activity | Put or call credit spread | ON; has never produced an alert | ON (unchanged) |
| F0DTE | A same-day contract is bought hard in one 5-minute window | Long call or put expiring today | ON; 3 alerts so far, all on Nov 20 | ON (unchanged, flagged as weak) |
| O2 | An odd point on the implied-volatility curve | None (observation) | Not available: model not accepted | Same |

**Scanners and context (RECORD only, no alert)**: U-SCAN, V-TERM, V-SKEW, gamma levels, regime label, open-interest
change, slot rotation (section 6).

**Planned, not built**: sweep, block and accumulation flow lanes, V-RICH, V-CHEAP, E-EARN, I-WHEEL, reversal lane,
iron condor and butterfly, the observations page, promotion of chain contracts into the stream (section 8).

## 3. How data reaches a detector

1. **Before the open** each name gets 24 watched contracts. Rule now ON (AL11 v3): 1-45 days to expiry, |delta|
   0.25-0.70, ranked by yesterday's volume, then open interest. Index ETFs keep same-day (0DTE) contracts.
2. **During the session** the stream stores every trade and quote of the watched contracts. Each trade gets a side:
   bought (at the ask), sold (at the bid), or unclear. About 31% of premium gets a usable side.
3. **Every 5 minutes** the chain snapshot refreshes all contracts of all 16 names.
4. **Each window** runs the lanes on the watched contracts, the stock's 5-minute bars and stored reference data.
5. Options data starts late: the stream connects about 14:37-14:38 UTC, the first window is about 14:40, and the
   first O1 alerts came at 15:08 (Nov 19) and 15:19 (Nov 18). r158 (Nov 23) brings the start forward (OP5).

## 4. Detectors that can alert

### 4.1 O1: unusual volume against open interest

**Trigger.** A stored trade on a watched contract in the last 10 minutes, where the contract's volume today is at
least 3x yesterday's open interest. The detection is valid for 30 minutes.

**Direction.** The contract type: a call alert is bullish, a put alert is bearish. Nothing else sets it today.

**Gates, in the order the code runs them**

| # | Gate | Rule | Live now | Nov 23 |
|---|---|---|---|---|
| 1 | Liquidity floor | Open interest >= 100 and volume today >= 500 | ON | ON |
| 2 | 0DTE gate | Not expiring today | ON | ON |
| 3 | Print quality (OP3) | The triggering trade is not part of a multi-leg order | RECORD | **ON** |
| 4 | Aggressor side (AL7) | Bought = ask premium at least 2x bid premium and >= $25k. Sold is the mirror. Policy "contradiction only": only Sold loses its package | RECORD | RECORD |
| 5 | Episodes | One alert chain per name and direction; a repeat needs 60 minutes, 2x the first premium, at most 2 alerts; cancelled if the stock moves 1.5% against it | RECORD | RECORD |
| 6 | Direction gate (OP9) | Keep the alert only if the stock agrees with it; otherwise it becomes an observation | Not in the live image | RECORD (new in r158) |

**The stock check used by gate 6 (and recorded today as "identity").** From 5-minute bars: bullish when the price is
at least 0.10% above the session VWAP and at least 0.15% above its level 30 minutes ago. Bearish is the exact mirror.
Not available in the first ~35 minutes or when the last bar is more than 15 minutes old.

**Trades proposed**
- **Single leg**: buy the contract at the mid price of the triggering trade's quote.
- **Debit spread (AL2, ON)**: buy the contract and sell the nearest watched strike further out of the money, same
  expiry. Width 0.5-10% of the stock price; reward at least equal to risk; each leg open interest >= 250 and volume
  >= 100; both legs priced within 1 second (5 seconds from Nov 23). Put debit spreads use the same code.

**Exit.** The package ends at the session close. No stop or target is stored. The portal shows a model target
(one expected move in favour) and stop (half an expected move against) for single legs only.

**When the direction gate could go ON** (fixed in advance): at least 5 recorded sessions including an up day, at least
30 kept alerts, kept alerts must beat all O1 alerts on both up days and down days, and a decision on call/put balance
of the watched set. State on Nov 20: 2 sessions, no up day, 1 kept alert.

### 4.2 OS1 and OS2: the stock moves first, an option confirms

**The stock signal** (5-minute closes only; no VWAP, volume or time-of-day rule)
- Band = yesterday's close plus or minus half of the 14-day average true range (ATR).
- **OS1, breakout**: the previous 5-minute close is inside the band and the latest close is above it (bullish) or
  below it (bearish).
- **OS2, pullback and resume**: three closes in a row: beyond the band; a pullback that stays on the same side of
  yesterday's close; then further out again and beyond the band.
- **Stop** = yesterday's close. **Target** = the same distance beyond the trigger price (1 to 1). Valid 30 minutes.
- Bullish and bearish use identical numbers.

**The option confirmation (v2, ON)**
- A bullish signal looks at watched calls, a bearish signal at watched puts.
- **RATIO (in use)**: a contract with a trade in the last 30 minutes, vol/OI ratio >= 3, and the liquidity floor
  (100 / 500). The highest ratio wins.
- **0DTE gate (ON)**: contracts expiring today cannot confirm.
- **Refill (ON)**: if the best contract cannot be priced, try the next ones, at most 5.
- The trade is one long call or put at the window's quote. It ends at the session close; the option has no stop or
  target of its own.

**Other ways to choose the contract (RECORD only)**

| Arm | What it does |
|---|---|
| FLOW20 | Counts bought and sold premium on all the name's watched contracts over the last 20 minutes; confirms when the net agrees with the signal |
| Stock-only arm (QR7) | Needs no unusual activity: a liquid watched contract, 1-45 days, \|delta\| 0.30-0.60, spread <= 10%, price >= $0.25 |
| OS debit spread (D7) | The O1 debit-spread rule applied to the OS contract |
| Setup revalidation (DQ1) | Before choosing a contract, checks that the stock has not already hit its stop or target. In r158, RECORD on Nov 23 |

### 4.3 O3: credit spread with the trend

- **Idea**: collect premium by selling a spread that the stock should stay away from.
- **Candidates**: two neighbouring watched strikes, same expiry, 7-30 days out, at most 2% of the stock price apart;
  each leg open interest >= 500 and volume >= 50. The two best per name by credit against width go forward (the refill,
  ON, walks up to 8).
- **Must also have**: recent O1-type activity (ratio >= 3) on one leg; quotes for both legs; the 30-minute trend
  (slope of the 50-bar average) pointing the spread's way; the short strike beyond the level that would prove the idea
  wrong.
- **Direction**: trend up -> sell a put spread below the price (bullish). Trend down -> sell a call spread above
  (bearish). Same numbers both ways.
- **Exit**: the package ends at the same day's close. No stop or target is applied live.
- **Result so far**: no alert on any session. On Nov 19, of 1,694 pairs built, 53 had a confirmed trend and none passed
  the structure checks.

### 4.4 F0DTE: same-day options bought hard

- **Scope**: watched contracts expiring today (index ETFs daily; single stocks on their weekly expiry day), from 15
  minutes after the open until 90 minutes before the close.
- **Trigger, one 5-minute window**: volume at least 3x the contract's average window today, and at least 500 (index)
  or 200 (stock); premium >= $100k (index) or $50k (stock); bought premium >= $50k or $25k; price $0.20-$10; spread
  <= 15%; |delta| 0.20-0.60; bought at least 2x sold.
- **Direction**: bought call = bullish, bought put = bearish. Sold or unclear flow never alerts. The stock's own
  5-minute move is recorded but does not decide.
- **Trade**: buy one contract at the ask. Target +50%, stop -35%, time exit after 45 minutes. At most 2 alerts per
  name per hour and 6 per window. This is the only lane with managed exits.
- **Result so far**: no alert on Nov 18-19. Three on Nov 20, all calls on a day every name fell: -41.7%, no result
  (no quote), +0.7%.

### 4.5 O2: implied-volatility curve distortion

Finds a strike whose implied volatility sits far from a smooth curve through its neighbours. It has no direction and
proposes no trade. In the live path it reports "model not accepted" every window. Acceptance is planned late (P3).

## 5. Rules that sit in front of every lane

| Rule | What it does | Live now |
|---|---|---|
| Watched-set profile V4 | 24 contracts per name in expiry buckets | ON |
| Pre-open selection (AL11 v3) | Picks the 24 by yesterday's volume | ON |
| Call/put balance (AL8) | Without it, calls in the 0-5 day bucket rank ahead of every put. With it, each side gets at most half a bucket | RECORD |
| Same-day admission fix (AL12) | Applies spread and distance limits to 0DTE picks | RECORD |
| Single-stock same-day bucket (D5-SSD) | Adds 0DTE contracts for stocks on Monday and Wednesday expiries | RECORD |
| Stale volume fix (OP11) | Ignores "volume today" that is really yesterday's number until the contract trades | Built (r154); RECORD planned Nov 23 |

## 6. Scanners and context: RECORD only, they never alert

| Name | What it records each window | Notes |
|---|---|---|
| U-SCAN | Chain contracts with volume >= 3x open interest, open interest >= 500, plus size minimums per tier; ranked by premium | About 135 per window on Nov 19, 116 of them not watched |
| V-TERM | 7-day against 30-day implied volatility per name; "inverted" above 1.3 | NVDA inverted late on Nov 20 |
| V-SKEW | 25-delta put IV minus call IV, against up to 20 sessions of history | Flags "high" almost everywhere with 9 sessions of history; not useful yet |
| Gamma levels (D15) | Dealer gamma, flip level, call wall, put wall per name | Shown on the Options Overview page. Study Nov 9-17: walls behaved like any other strike |
| Regime label (D16) | CALM / NEUTRAL / FRAGILE / STRESS from SPY and QQQ gamma and term structure | STRESS in 70 of 77 windows on Nov 19. Nothing reads it. Its "inverted" starts at 1.0, not V-TERM's 1.3 |
| Open-interest change (D8) | Once a day: contracts whose open interest rose or fell by >= 1,000 and >= 25% | Meant as next-day confirmation that yesterday's volume opened positions |
| Slot rotation (AL10 phase 1) | Which chain contracts it would swap into the watched set | Judged no-go: bursts last about one window |
| Lane funnel, package horizon, mark tolerance | Counts per stage; what each package is worth at target, stop and time exit; how many more spreads a looser quote age would build | Measurement only |

**Offline tools (run after the close)**: research datasets (H2), alert outcomes (AO1), executable outcomes with
bid/ask and fees (DQ6), opening scan (OP2), opening flow score (S1), institutional label (S2).

## 7. Built, waiting to deploy

| Item | What it changes | State |
|---|---|---|
| r158 package | Earlier Options start (OP5), print quality ON, direction gate RECORD, setup revalidation RECORD | Committed on local main; deploy at the Nov 23 pre-open |
| DQ1b revalidation v2 | Two gaps in the stop check: missing bars counted as valid; a broken setup can come back before the next bar | In build; Monday only if gated by Sunday 18:00 UTC |
| DQ2 / DQ3 expression catalog | For an OS signal, choose the option from the whole chain (0-45 days, within 15% of the price) by cost first, not by tiny delta differences | RECORD patch gated; next package after r158 |
| DQ5 O3 geometry | Build credit spreads from the invalidation level outward, including wider wings | RECORD patch gated; next package |
| DQ6 execution labels | Outcomes at ask-in / bid-out with fees, return on money at risk | Built, offline |

## 8. Planned, not built

**New detectors**

| Id | Idea | Style | Waits for |
|---|---|---|---|
| F-SWEEP (D3) | A burst of trades across exchanges on a short-dated contract | Directional, intraday | Observation from stored clusters first (W2) |
| F-BLOCK (D4) | One large trade through the ask or bid | Directional, intraday | Same |
| F-ACCUM (D6) | The same side buying one contract across many windows | Directional, swing | 5+ sessions of research data |
| Reversal lane (QR12) | Calls bought into a selloff count only after the stock itself turns (higher low, back above VWAP) | Reversal | Evidence from the identity records |
| Stock-first credit spread (CR2) | O3 without the activity requirement | Income | DQ5 results |
| V-RICH (D9) | IV well above realized volatility -> sell a credit spread or iron condor | Income | A realized-volatility forecast |
| V-CHEAP (D14) | IV low against its own history -> buy options, debit spreads, calendars | Volatility | 20+ sessions of history |
| E-EARN (D13) | Expected move into earnings; IV drop after | Event | Earnings handling decision |
| I-WHEEL (D10) | Cash-secured put at support with rich IV | Income | Income-structure decision |
| Iron condor (CR3), butterfly (BF1) | Neutral structures for range days | Neutral | After O3 is judged |
| O2 acceptance (D18) | Make the IV-curve detector usable | Volatility | Calibration |

**New rules for existing lanes**

| Item | Idea |
|---|---|
| Activity baselines (QR10) | Judge "unusual" against the same time of day, name, side, expiry and moneyness, instead of one 3x rule |
| Opening flow score (S1) | Net bought premium per name in the first 30 minutes as a direction input |
| F0DTE follow-the-price set (OP12) | The 0DTE contracts are fixed at the opening strikes; let them follow the price |
| F0DTE own evidence (QR11) | Re-check the quote at alert time |

**Platform**

| Item | Idea |
|---|---|
| Observations page (A4) | Show U-SCAN, V-TERM and V-SKEW results in the portal |
| REST enrichment (B4), then promotion (B3) | Get trade side for unwatched chain contracts on demand; later move the best into the stream |
| Fairness (AL1) | At most 3 new alerts per name per run, coverage metric |
| Model Lab grading (AL3) | Hit rate and outcome per detector from the research data |
| Universe 25, then 50 names | Parallel chain reads, 1,000 streamed contracts |

## 9. Where to find things

| Subject | File |
|---|---|
| Status of every row | [`G106_IMPLEMENTATION_MATRIX.md`](G106_IMPLEMENTATION_MATRIX.md) |
| Target design and research basis | [`G106_TARGET_DESIGN.md`](G106_TARGET_DESIGN.md), [`G106_FLOW_STUDY_REVIEW_20261120.md`](G106_FLOW_STUDY_REVIEW_20261120.md) |
| Rules against market condition (Nov 17 study) | [`G106_DETECTOR_RESEARCH.md`](G106_DETECTOR_RESEARCH.md) |
| Quality reviews | [`G106_DETECTOR_QUALITY_REVIEW_20261118.md`](G106_DETECTOR_QUALITY_REVIEW_20261118.md), [`G106_DETECTOR_QUALITY_REVIEW_20261121.md`](G106_DETECTOR_QUALITY_REVIEW_20261121.md) |
| O1 trigger and floor | `backend/options/dual_origin.py`, `backend/realtime/advanced_options_o1_gates.py` |
| O1 direction gate, stock check | `backend/realtime/advanced_options_o1_direction_gate.py`, `advanced_options_o1_identity.py` |
| O1 debit spread | `backend/realtime/advanced_options_o1_debit_vertical.py`, `backend/options/policies/o1_debit_vertical_v1.json` |
| OS stock signal | `backend/options/stock_bar_detection.py` |
| OS confirmation, revalidation, stock arm | `backend/realtime/advanced_options_os_participation.py`, `advanced_options_os_setup_revalidation.py`, `advanced_options_os_stock_arm.py` |
| O3 | `backend/realtime/advanced_options_o3_inputs.py`, `advanced_options_o3_producer.py`, `backend/options/credit_detection.py` |
| F0DTE | `backend/realtime/advanced_options_f0dte.py` |
| Watched-set selection | `backend/realtime/advanced_options_slot_selection.py`, `advanced_options_slot_side_balance.py`, `advanced_options_activity_momentum_c6.py` |
| Live switch values | `backend/.env.live-switches` |
