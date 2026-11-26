# G106 RB: correction codes, a cutoff mark for unbound contracts, in-session subscribe (Nov 26 2026)

Written by build session stockscreener-ee from a local, read-only copy of the Nov 25 close dump
(`stocks_realtime_v2-20261125T211841Z`, sha256 `bb8878a0...`, restored into the throwaway container `ee1125-pg`).
Nothing here changed live, the VM or a switch. Rows: G106 matrix section 15 (RB3c, RB10, RB6).

Review addendum (Nov 25 client date; this artifact uses the Nov 26 planning name): implementation and acceptance
details are reconciled in the [Persona Strategy Detector Implementation Plan](../PERSONA_STRATEGY_DETECTOR_IMPLEMENTATION_PLAN.md).
Main already contains `058_option_detector_management_status.sql`; stored REST quotes must use a new, unused
migration identifier. No runtime change or provider probe was performed by this documentation review.

## 1. REST correction codes (RB open check, section 7 of the RB design)

**Data, Nov 25 (`rt.option_rest_trades`):** 3,470,511 trades on 2,192 contracts.

- **`correction`:** 0 on every trade. Nothing to interpret yet; the build's rule (exclude any non-zero code) stays.
- **Busts and corrections arrive as condition codes.** Our treatment follows the provider's own `update_rules` (pinned
  file `massive_options_trade_conditions_20261019.json`):

| Code | Meaning | Provider updates volume | Our treatment | Nov 25 |
|---|---|---|---|---|
| 201 | Canceled | no | CANCELED | part of 25 trades, 92,917 contracts |
| 203 | Last and Canceled | no | CANCELED | (in the 25 above) |
| 202 | Late and Out of Sequence | no | EXCLUDED | part of 3 trades, 21,000 contracts |
| 204 | Late | no | EXCLUDED | (in the 3 above) |
| 248 | Extended Hours Trade | yes | INCLUDED | 862 trades on 137 contracts before 14:30 UTC |

**Defect found (new row RB3c): a cancel is not netted against the print it cancels.**
- QQQ 261130 P610: the original 24,000-lot print (15:51:07, condition 235) is stored INCLUDED. Its cancel (201,
  15:53:30, same size and price) is a separate row, followed by a 10,000-lot late print (202, EXCLUDED).
- NVDA 270115 C145 shows the same pattern: 20,000 lots INCLUDED at 16:48, cancelled (203) at 16:56.
- Activity rows therefore keep the busted volume in their trade-window volume, and the busted print's time can serve as
  the "newest trade".
- The participation ratio is not affected: it uses the chain's own day volume.
- The stream recorded none of these four contracts, so no stream flow event or alert came from them.

**Fix (small, Options scheduler, no migration):** when an activity row is built, match each CANCELED trade to the latest
earlier INCLUDED trade of the same contract, exchange, price and size not already matched, and remove both from the
trade-window volume and from the newest-trade time. Count the matches and any cancel left unmatched on the
`OPTIONS_REST_TRADES_RECORD` line.

Matching by these fields is a heuristic unless provider cancellation identity is established. Expose ambiguous and
unmatched cases; test duplicate cancels, cross-window originals and later-arriving cancels. Recompute newest-trade
time from surviving eligible prints as well as removing their volume. Respect the batch's knowledge boundary:
later-known cancels create later revisions and must not rewrite pinned historical decisions.

## 2. A cutoff mark for contracts the stream does not carry (new row RB10)

**Why it matters.** A package needs a cutoff mark: a streamed NBBO at or before the window cutoff K and no more than
**1 s** old (`ADVANCED_NBBO_MAXIMUM_AGE_SECONDS = 1`). Contracts outside the stream have none. So REST activity can
confirm a signal on them, but they cannot be alerted.
- Nov 25: 294 `needs_stream_promotion` rows on 18 contracts.
- RB9 ON will add more, labelled `CHAIN_ONLY`.

**Measured on Nov 25** (451,077 chain observations with a two-sided quote, joined to each window's Options cutoff):
- The chain capture runs **39 / 92 / 176 s** (p10 / p50 / p90) **before** K, not after it.
- So a chain-snapshot quote is **43 / 98 / 186 s** old at K. Share within 1 s of K: **0.0000**; within 15 s:
  **0.0000**.
- Timeline per window: Equity cutoff -> scheduler capture + REST trade pass (~2-3 min later) -> window release at K
  (~1.5 min after that) -> the window's first assembly (seconds to ~2 min) -> COMPLETE.

**Options:**

| Option | How | Cost | Verdict |
|---|---|---|---|
| M1 chain-snapshot quote | use `rt.option_breadth_observations` bid / ask | none | not viable: ~98 s old at K, 0% within 15 s |
| M2 REST quote as of K, fetched by the window at release | `GET /v3/quotes/{contract}?timestamp.lte=K&order=desc&limit=1` for <= ~20 unique promotion/leg contracts (this window's `needs_stream_promotion` + RB9's `CHAIN_ONLY` picks), 6 in flight, estimated ~1-4 s pending measurement; stored and pinned like the activity selection so replays read the same quote | 20 x 78 = 1,560 base requests/session, plus retries/refreshes; separate quote budget charged to the shared account ceiling 64,000; provider access and key in the window role; **new unused migration identifier (058 is occupied)** | bounded quote capability before RB6 |
| M2-RECORD | the same fetch, nothing stored, only a line: per promotion contract the as-of-K quote, its age, spread, and whether a 1 s / 5 s / 15 s rule would mark it | the same requests; **no migration** (nothing acts on it, so nothing needs replay) | **recommended first step**: measures coverage before any policy or schema decision |
| M3 mark at publication | price the alert at its publication time, not at K | changes entry semantics for every alert | not recommended now |
| RB6 stream them | in-session subscribe (section 3) | large | the long-term answer; M2 stays as a fallback |

**Decisions for the user:**
1. Provider calls from the Options window role (M2-RECORD): yes or no, and the request budget (~1,600 / session).
2. Mark age for a REST mark, before any ON:
   - the same 1 s as the stream (strict; coverage measured by M2-RECORD); or
   - a separate, labelled REST-mark policy (seed 5 s).
   - Entry at K and freshness at publication stay separate questions (RB design section 2, row 5).
3. Stored REST quote migration: only when M2 goes beyond the non-decision RECORD probe; allocate an unused number.

**Integration acceptance:** historical quote market time must be <= K and receipt must precede a declared freeze.
Persist the selected IDs, policy, failures and missing results once, then reuse them across assemblies/replay. A late
fetch must not silently revise a completed window. Every required package leg counts toward the unique-contract cap;
20 contracts are not 20 two-leg packages. Charge retries too, and stop on budget/deadline/rate-limit exhaustion.
Keep the current 1 s gate until a separately evaluated policy is enabled. REST evidence must traverse catalog,
lane admission, package qualification and marks without manufacturing stream membership. Cutoff qualification,
publication freshness and monitoring availability remain separate requirements.

## 3. In-session subscribe (RB6 = AL10 phases 2-3), explained

**Today:**
- The acquisition gateway opens one connection after the open (~14:32 UTC), sends `subscribe` for the session's set
  (cap 900 = ~599 quote + ~301 trade subscriptions), then streams all day (`advanced_gateway.py`: subscriptions are sent
  once, in the SUBSCRIBING state).
- The provider counts quotes and trades together: 900 is accepted, 1,000 was refused as a whole batch (Nov 24).
- The set is chosen before the open by the Options lifecycle (capacity shards, AL11 slot selection, AL12 same-day
  admission).
- AL10 phase 1 (r135, RECORD) already computes, every window, which slots a rotation policy *would* swap. Nothing swaps.

**What it costs not to have it:**
- The set drifts as spot moves (OP12).
- A contract that becomes active can't be streamed.
- Unbound contracts can't be marked or alerted (section 2).
- 298 bound contracts get quotes only (no trades) because of the cap.

**What in-session subscribe means:**
- **Phase 2:** the gateway sends `unsubscribe` and `subscribe` on the live connection, a few contracts per window. The
  protocol supports it (the provider's own client reconciles subscription sets).
- **Phase 3:** every role downstream understands that membership changes during the day.

**Rules it needs:**
- **Cap safety:** one writer on the existing connection; unsubscribe and acknowledge released capacity before subscribing.
  Never exceed 900 quote-plus-trade subscriptions, including uncertain reservations. Track desired, pending, active and
  unknown state. A refused subscribe after a successful unsubscribe leaves a smaller acknowledged set; restoring the
  prior set requires another acknowledged operation, not a local rollback. Timeout, partial acknowledgement and
  reconnect require reconciliation before more capacity is spent. Preserve the remaining subscriptions on refusal.
- **Choice by need:**
  - RB9 signal contracts, RB5 `needs_stream_promotion` contracts, monitored legs of live alerts.
  - Hysteresis: a minimum residence (e.g. 15-30 min), promote / demote thresholds, a swap cap per window (e.g. <= 10-20).
  - 0-2 DTE favoured.
- **Membership epochs downstream:**
  - Market-state, flow, marks and the window evidence must treat a contract as streamed only from its subscription
    acknowledgement time.
  - A window's input identity includes the membership epoch.
  - Prints before the subscription do not exist: the same class of problem as the Nov 25 first-window finalizer defect,
    solved the same way (coverage starts at the acknowledgement).
- **Testing:**
  - Never during a session (a second connection can drop the live one, C2).
  - A rehearsal needs a weekend or holiday with the stream stopped, or the provider's test feed.
  - The AL10 phase 1 RECORD lines give the swap plan to replay.

**Size:** large, across four roles (gateway / acquisition, lifecycle, market-state + flow, window). Build phase 2 command
handling and phase 3 downstream epochs together, rehearse offline, then enable a small swap cap. A RECORD planner may
log intended commands; actual swaps must not precede downstream epoch support. Protect monitored package legs and
test warmup gaps and REST/stream overlap ownership. Build duration remains an estimate pending integration.

## 4. Local copy for portal checks and rehearsals

`ee1125-*` (own names, local Docker; scratchpad script `ee1125.sh`):
- `ee1125-pg`: the Nov 25 close dump; hardened (11 / 11 checks), migration 057, last Equity cutoff 21:00, 22 GB.
- `ee1125-api`: the live API image r170 with the live API switches, API login, read only; clock pinned to Nov 25 21:30
  UTC.
- `ee1125-frontend`: f56 at `http://127.0.0.1:15173`.

No provider-connected service runs; nothing writes. `ee1125.sh clean` removes all of it (frees ~32 GB of the Docker
disk).
