# Combined release gate: everything built Nov 25-26 in one image set (Nov 26 2026)

Written by build session stockscreener-ee for the user's review item "validate the combined deployment: branch tests do
not establish capacity with everything enabled on the 8-vCPU VM". Branch suites passing is not a release check. This
gate defines what the combined build is, and how it is checked:

- locally (stage A)
- on the VM in a real session (stage B)
- for retention (stage C)
- for the deploy itself (stage D)

The persona / strategy detector plan (`docs/PERSONA_STRATEGY_DETECTOR_IMPLEMENTATION_PLAN.md`) is a separate, later
iteration, after this set is validated.

## 0. Contents

| Item | Role | Switch (default) | State Nov 26 | Owner |
|---|---|---|---|---|
| r189: 25 switches made permanent (on r188) | API, window, flow / market-state, Options scheduler, lifecycle, acquisition | none: code always runs | built, wide gate running | 79 |
| R114 NOT_ALIGNED record | Options window | `REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD` (OFF) | in r187 / r188 | ee |
| c6 log-line parts | Options window, scheduler | none (logging) | in r187 / r188 | c6 |
| A2 expression by horizon + review fixes (calendar checkpoints, volume vs OI, scorer quote age / skew) | Options window, offline scorer | `REALTIME_V3_OS_HORIZON_EXPRESSION` (OFF) | r188; fixes in progress (`a2-horizon-v3`) | 79 |
| A3 holiday-week product recognition | Options lifecycle | none | in r188 | 79 |
| RB9 STOCK_SIGNAL route | Options scheduler | `REALTIME_V3_OPTIONS_SIGNAL_ROUTE` (OFF) | built, gated | ee |
| RB5b O1 / O3 activity shadow | Options window | `REALTIME_V3_O1_O3_ACTIVITY_SHADOW` (OFF) | built, gated | ee |
| RB3c cancel netting | Options scheduler | proposed `REALTIME_V3_OPTIONS_REST_CANCEL_NETTING` (OFF) | building | ee |
| X5 REST cutoff quotes (+ a new realtime migration) | Options window or scheduler (being decided) | `REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES` (OFF) | building | ee |
| R115 portal freshness | API | `REALTIME_V2_TICKER_PUBLICATION_GRACE_SECONDS` (unset) | built, gated | ee |
| f57: freshness wording + nav (Market Board, Options Research) | frontend | none | built, gated | ee |
| Provider ceilings raised (user Nov 26: the data package sets no API request limit): account 64,000 -> 1,000,000 requests and 512 GiB -> 4 TiB accounted bytes per session date (runaway guards only); REST trades lane default 30,000 -> 100,000, max 40,000 -> 500,000; breadth lane max 32,000 -> 500,000 (default 12,000, live 18,000 unchanged); a raised account ceiling is accepted over rows stamped lower in the same session date, a lower one is still refused | every role that reserves provider requests account-wide (`provider_budget.py` + the two lane modules) | none | built; 34 budget-related test files: 361 passed, the same 3 failures as main (pre-existing); worktree `provider-ceiling` | ee |

**Not in this set:**
- **X4 / RB6 in-session subscribe.** Its design requires acknowledgement-driven capacity, and downstream membership
  epochs built together with the gateway change. It follows X5 as its own build and rehearsal.
- **Anything from the persona plan.**

## A. Combined tree (local, before any image goes to the VM)

1. **One tree, one owner of the merge.**
   - Base = 79's r189 tree.
   - Apply in order: A2 fixes, RB9, RB5b, RB3c, X5, R115.
   - Every overlap is resolved by hand and listed with its file and function (known overlaps: native loader,
     `advanced_options_p8_window.py`, `run_advanced_options_v3_production.py`, the Options scheduler files, the API read
     modules).
   - A hook that r189 made permanent must not swallow an experimental switch: OFF / RECORD isolation stays exactly as
     built.
2. **In-image suite on the combined image.**
   - Pass = the same 20 known failures as r186 / r188 (list `rollout/summary-running-close-20261125/inimage/failed-r186-gate.txt`)
     and no new failure.
   - The passed count >= r189's count + every branch's new tests.
3. **Switch matrix on the combined tree** (tests, no provider). For every new switch:
   - OFF byte-identity re-run (each branch's OFF test);
   - RECORD leaves lanes / evidence / hashes unchanged;
   - an unsupported ON is refused at service start;
   - every service kind starts with the planned switch sheet as far as the provider boundary
     (the `_docker_service_main` ... `PROVIDER_REACHED` pattern).
4. **Migration rehearsal on the Nov 25 close copy** (`ee1125-pg`, local; never the VM database):
   - plan = exactly the new migration from the combined image; apply; harden from the combined image (all checks PASS;
     app / API grants on the new relations);
   - each image currently live starts its preflight against the new schema (as done for 057 on Nov 25).
5. **Pinned evidence replay.**
   - For the RB5 selection, the X5 quote pin and RB3c revisions: assemble the same window twice, and once after a later
     batch / late fetch arrives. The identity must be unchanged and the late data must not appear.
   - Unit-level in the branches; repeat on the combined tree.
6. **Portal on the copy.**
   - The combined API image + f57 against `ee1125-pg`, with the clock both in session and after the close.
   - Check market-board / market-conditions status, the banner after a :00 / :30 boundary, Options pages, and nav labels.

### A. Results (Nov 26 2026, local, stockscreener-ee)

**Tree** `StockScreener.worktrees/combined-r190b` (branch `combined-r190-20261126`) = main `9b770cbd` + 79's
`r189-on-9b770cbd.patch` + the patches below. Merge conflicts were only start-check blocks that r189 removed (O3 refill,
R102, R110) next to the new RB5b / X5 blocks, plus `options_rest_trades.py` (effective cap sha + RB3c feature revision)
and the scheduler start checks; resolved by keeping both and dropping the removed readers (79 cross-checked: every r189
line kept).

| Patch | Item |
|---|---|
| `a2-horizon-v3-on-r188` | A2 horizon fixes |
| RB9, RB5b, RB3c | detector work |
| `provider-ceiling` | ceilings + running counts + first-page cap setting |
| X5 | REST cutoff quotes |
| portal freshness, portal nav | API and frontend |

**Images:**
- **r190** `alpha-research-realtime-v3:stable-nov5-r190-004f67e2c2513f0f` sha256 `263205e1d8b5...`. The builder checked
  1,085 code files: image == tree. Its candidates line is held in `rollout/r190-package-20261126/r190/candidate-line-pending.txt`
  until the image is on the VM.
- **f57** `alpha-research-realtime-v2-frontend:stable-nov5-f57` sha256 `ef14c627dbe9...`. In-image frontend tests 385 /
  340 passed / 40 failed: the same 40 failures as f56 by name, plus 3 new tests passing.

| Check | Result |
|---|---|
| Suite: r189's 278 files + every new test file, compared by test id with r189's gate (`failed-r189-gate.txt`) | First run: 15 failures outside r189's set, all in 2 test files and all from intended changes (row below); 10 of r189's failures pass here (repo-file tests that depend on the worktree). Both files pass after the update (122 / 122). **Full rerun after the update: 6,239 passed, 34 failed, 12 skipped (26 min); all 34 are in r189's failed set, 0 new; 13 of r189's 47 pass here** |
| The two updated tests | OP5 digests re-pinned: the budget scope hash includes the raised ceiling; with the old ceilings patched in, the old pins pass 56 / 56. X5's "OS participation OFF" refusal removed: OS participation is permanent since r189 |
| Migration 058 on the Nov 25 close copy (`ee1125-pg`, the deploy validator in the r190 image) | plan = exactly `058_g106_option_rest_cutoff_quotes`; apply 1 s; harden PASS; backfill 0 inserted; bar-head verify clean; verify-live 058 = 058, security PASS |
| Portal on the migrated copy: r190 API (grace 240) + f57, clock 21:30 UTC Nov 25 | every route 200 with the same data as r170: market board / Market Conditions READY for Nov 25, SPY workspace from the Nov 25 cohort, Options flow / exposure / tide, screening, session bars (28 s cold) |
| Portal at an in-session clock | not possible on a post-close copy (later releases are "from the future" and skipped); the grace itself is covered by R115's tests |
| Ledger rehearsal (Nov 25 copy, rolled back, six workers) | 340 reservations 12.9 s old code / 0.47 s new; 600: 23.2 s / 0.95 s |

## B. Capacity on the VM (Standard_F8as_v7, 8 vCPU, 31 GiB)

**When.** The first full session with the combined image and every new switch at RECORD (RB3c per its own decision).
Prefer a full day (Mon Nov 30) over the Nov 27 early close (18:00 UTC): opening load and a long afternoon are part of
the test.

**Sampling.**
- `runner/azure/capacity_sampler.sh <dir> 2110 10` from before the open:
  - every `stock-screener-*` container's CPU and memory;
  - host MemAvailable, swap in/out, CPU user / system / iowait, load;
  - every 10th sample: /data and / free, WAL size.
- The live session's usual role-log saves.
- After the close: `runner/azure/release_gate_checks.sql` (read only) for deadlines, provider ledger, DB growth,
  partitions, schema version.

**Baseline (Nov 25, r184 + r185 / r186, from the Nov 25 close copy and the live log):**

| Measure | Nov 25 |
|---|---|
| Options windows release -> done | p50 20.0 s, p95 22.5 s, max 73.9 s; min headroom 226 s of 300; 75 COMPLETE, 1 lost (E:17:40, NOT_ALIGNED) |
| Equity windows release -> done | p50 43.9 s, p95 98.4 s, max 164.6 s (cold windows after restarts); min headroom 135 s |
| Provider requests (account) | 42,735 of 64,000 (66.8 %): REST trades 25,934 (5 x 503, 0 x 429), chain 10,221, Equity history ~5,700 |
| REST trade pass | median 12 s, max 32 s; first-page cap 340 binding every pass |
| VM memory | MemAvailable 9.1-11 G during the session (22 G before the open); Equity scheduler 5.0-5.3 GiB; API 1.8 GiB |
| Database | 22 GB at the close; `option_rest_trades` +968 MB in one session (~13.5 GB at 14 days) |

**Pass thresholds** (proposed; the user may tighten):

| Measure | Pass |
|---|---|
| Options deadlines | p95 <= 45 s, min headroom >= 150 s, no FAILED / MISSED / PENDING window caused by the new code |
| Equity deadlines | p95 <= 120 s, min headroom >= 90 s |
| Scheduler | REST pass within its policy (fetch 40 s / pass 60 s); RB9 read within its 20 s budget; X5 fetch within its deadline, never stalling a window |
| Provider | 0 x 429 and 5xx within the retry policy (no provider request limit on the package; the 1,000,000 guard is never approached: Nov 25 used 42,735); every attempt, quote fetches included, in the ledger; REST pass and quote fetch inside their time limits |
| Memory | MemAvailable >= 6 G through the session (the live act threshold is 4 G); no sustained paging (swap in / out ~0 over any 5 min); role RSS growth < 20 % open -> close |
| CPU / IO | iowait p95 < 10 %; no role pinned at 100 % of a core for > 5 min outside cold windows |
| Logs | every RECORD line < 15,000 bytes (parts where built); no Traceback from new code |
| Database | growth per session recorded per relation; WAL / backup size noted against /data free (388 G) |

**Provider-side REST limits** (research Nov 26 2026, primary sources):

| Topic | What applies | Source |
|---|---|---|
| Request count on a paid asset class | none documented: "no limit on the ones you have" (KB); Options plan cards "Unlimited API Calls"; staff: the only rate limit is the free tier's 5 / min | massive.com/knowledge-base/article/what-is-the-request-limit-for-massives-restful-apis; massive.com/options; github.com/massive-com/client-python/issues/871 |
| Limits at any time | Terms of Service (updated Nov 24 2026) §6.2: the provider "may set, enforce, and change rate limits, usage quotas, and other technical limits at any time"; §6.1(f)(vi) prohibits "overburdening" | massive.com/legal/individuals-terms-of-service |
| Rate per second | no published number; an older Polygon help article reportedly said "stay under 100 requests per second" (page now gone, unverified) | - |
| A 429 | JSON error body; no Retry-After or rate-limit headers; on a paid class, report it with its request id rather than retry | KB article above; github.com/massive-com/client-go/issues/390 |
| Page size | `/v3/trades` and `/v3/quotes` at most 50,000 rows per page (above = HTTP 400); chain snapshot at most 250; `next_url` keeps only the cursor | massive.com/docs/rest/options/trades-quotes/trades; .../snapshots/option-chain-snapshot; massive.com/blog/api-pagination-patterns |
| Historical options quotes (X5) | Options Advanced and Business only | massive.com/options; massive.com/business-options |
| WebSocket | one connection per cluster per account; at most 1,000 option contracts per connection (our cap 900) | massive.com/knowledge-base/article/how-many-massive-websocket-connections-can-i-use-at-one-time; massive.com/docs/websocket/options/quotes.md |

**Design rules that follow:**
- Every REST pass stops at the first 429 and retries a 5xx once (REST trades, X5, RB9 via the trade pass).
- Log any 429 with its request id for a report to the provider.
- Self-cap the combined REST rate at about 100 requests per second. The VM rehearsal measures the trade pass's actual rate at the raised cap; if it nears that cap, lower `workers` before raising the cap further.

**VM results (Nov 26 2026 04:05-05:15 UTC, outside a session):**
- **r190 everywhere, f57 live.** Migration 058 applied and hardened from r190; 20 containers healthy; drift [].
- **X5 shipped OFF.** The P8 runtime guard (`validate_p8_docker_service_environment`) refuses a provider key in every
  downstream P8 service, the window included. X5 needs a narrow guard exception (window only, only while
  `REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES` is RECORD) in a new image.
- **Provider-speed probe** (four real Nov 25 REST passes replayed from the VM, first pages, six workers, a holiday):

| Cap | Fetch time | Rate | Latency p50 | Result |
|---|---|---|---|---|
| 340 | 1.5-1.7 s | 203-233 req/s | 21 ms | all 200, no 429 |
| 600 | 2.6-3.0 s | 198-229 req/s | 21-22 ms | all 200, no 429 |

  The afternoon slowdown of Nov 25 was our ledger. With the running counts, the pass is now bounded by the provider and
  bursts at ~200 req/s: above the ~100 req/s self-cap. Pacing (fewer workers or a rate limiter) is a policy change for
  the next image.

**r191 (built Nov 26 2026, local; deploy waits on the user).** r190 plus two changes, no migration, same schema:
- **Window key for X5 RECORD.** `validate_p8_docker_service_environment` lets the WINDOW hold `POLYGON_API_KEY` only
  while `REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES` parses as RECORD. Unset, OFF, ON or an invalid value is still refused.
  Market-state and flow are refused in every mode, and so is ingress under split acquisition. The DSN and
  forbidden-authority checks still apply to a window holding the key.
- **REST pacing.** `REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND` on the Options scheduler:
  - Unset means r190 exactly: unpaced, the same policy and sha256, and no new field in any line.
  - A whole number N in [5, 1000] gives at most N request starts per second across the pass's six workers. Starts are
    evenly spaced (no burst, no banked slots), and pages and retries count.
  - `max_requests_per_second` joins the effective policy and its sha256. The record line gains
    `pacing: {max_requests_per_second, waits, wait_seconds}`.
  - Anything else stops the scheduler at start.
  - At 100 req/s a full window (400 requests; 660 at cap 600) needs 4-6.6 s against the policy's 40 s fetch limit.
  - X5's quote fetches run in the window and are not under this pacer. They are a few dozen per window, so the combined
    rate stays near the self-cap.
- **Identity:**
  - r190 tree `58ac0502`, r191 tree `775a5932`.
  - The delta is 5 files: `advanced_options_p8_runtime.py`, `options_rest_trades.py`,
    `run_advanced_options_v3_scheduler.py` and two new test files.
  - Patches are in `rollout/r191-package-20261126/`: `r191-delta-on-r190.patch` (8bbe5b6d) and
    `r191-on-9b770cbd.patch` (794c3faa).
  - Image `alpha-research-realtime-v3:stable-nov5-r191-b780a6222f23216a`
    (sha256:a8660636ac4a288d8ebe42e7a5700b11e2fd6b17ef16b11e6b1c4a352f78c8c6), built locally 05:44 UTC Nov 26. The
    build checked that the image code equals the worktree (1,085 files). The candidates line waits in
    `rollout/r191-package-20261126/r191/candidate-line-pending.txt`; `candidates.txt` still ends with r190.
  - Run from the image's own code: the r191 tests, X5, RB3, budget counts and P8 runtime give 166 passed. The one failure
    reads the repo-root compose file, which no image holds; it passes in the worktree. A run without the worktree's
    `tests/conftest.py` fails the same 5 budget-count tests in r190's image and r191's, because the image ships the base
    package's conftest without the running-count reset fixture. That is test isolation, not code.
- **Local results:**
  - New unit tests: 21 passed.
  - New DB test on a disposable database (whole sql_v2 chain, hardened, app role, fake transport paging three times):
    2 passed. Unpaced, the record line is r190's. At 5 req/s the starts are 0.2 s apart, with `waits` 2 and 3 ledger
    rows.
  - RB and X5 DB end-to-end: 2 passed.
  - 18 neighbour suites (P8 runtime, X5, RB3/RB3c/RB5b/RB9, budget, v3 production CLI, scheduler, slot rotation, levels):
    545 passed, 0 failed.
  - Full suite (same file set as r190's, plus the new unit test file): 35 failed. 34 are r190's known set, all inside
    r189's. The extra one is `test_stream_attempt_ids_r100c_runtime.py::test_nov18_on_only_the_attempt_numbers_that_hold_messages_change_id`
    (journal sessions in a temp directory), which r191 does not touch. Its file passes 10 of 10 three times when run alone,
    so the failure depends on test order and is not a regression. The output was cut before pytest's count line, as on
    r190's first run.
- **Deployed 05:53-06:12 UTC Nov 26 (user's yes), VM deallocated 06:11:41.**
  - The Options scheduler and the window run r191; the other 17 backend services stay on r190, with f57.
  - Compose is 38a2b8d0 and switch drift is [].
  - Scheduler start line: rate 100, policy sha256 813d50c8 (the local computation gives the same).
  - Window: healthy with the key and X5 RECORD, 0 restarts, `READY_WAITING_FOR_SESSION`.
  - Paced provider probe with r191's own pacer: two real Nov 25 passes of 340 first pages each.
    - Times 3.48 s and 3.60 s, at 97.7 and 94.4 req/s.
    - At most 100 starts in any second, all 200, 0 x 429.
  - X5's own fetches are first seen in the Nov 27 session.
- **Deploy steps used (outside a session):**
  - Load r191 and append its candidates line.
  - Hotfix only the Options scheduler (rate 100) and the window. For the window, run `window_provider_key.py add`, set
    X5 RECORD, then `push-compose`.
  - The other services stay on r190: same schema, and the guard change does not alter their behaviour.
  - Withdraw = unset X5, then `window_provider_key.py remove` (the window is keyless again). Unset the rate (unpaced).
    No image rollback is needed for either.

**Stop rules in session:**
- **Trigger:** two Options windows with headroom < 60 s, MemAvailable < 4 G, sustained paging, or any 429.
- **Window switches** (RB5b, A2, R114, X5 if on the window) go back to OFF in the window's in-session slot.
- **Scheduler switches** (RB9, RB3c, X5 if on the scheduler) wait for the next pre-open, because the Options scheduler is
  never recreated in session.

## C. Retention

- The retention service still runs r158h. Move it to the combined image (r184 or later) before ~Dec 9, the first RB
  partition expiry.
- After its first run, verify:
  - pre-created partitions (14 ahead);
  - expired partitions dropped (none expire before Dec 6+);
  - partition-health alarms 0;
  - the X5 relations are in the same lists.
- Compact decision and outcome evidence that must outlive 14 days is part of the persona iteration, not this set.

## D. Deploy order, identity, rollback

- **Order:**
  1. Migration with the combined image: plan exactly the new one, apply, then **harden only from the combined image or
     later**.
  2. Then services, outside a session: Options scheduler before the first window; window; lifecycle; API; frontend.
  3. Old images must already be proven against the new schema (A.4).
- **Provider ceiling: our own consistency check, not a provider limit.** The data package sets no request limit;
  64,000 was only our number, and it is now a 1,000,000 runaway guard. What remains is a consistency rule inside our
  code: every reservation stamps the ceiling into `rt.provider_request_ledger`, and images before this change refuse a
  session date that holds a different stamp ("provider account ceilings conflict"). The new code accepts a raise over
  older, lower stamps. So:
  - **every** service that reserves account-wide moves to the new image in the same maintenance step, outside a session;
  - nothing on an old image may reserve afterwards. The services: preparation, controller (ingress), Equity scheduler
    (session scheduler, gap repair, rollover), Options scheduler (breadth, REST trades), Options lifecycle. Check each
    service's entry point against the grep list `account_wide=True` at deploy time;
  - session date Nov 27 already holds 147 rows stamped 64,000 (rollover at 21:05 UTC Nov 25). The first clean date is
    Mon Nov 30: move after the Nov 27 close and before that evening's ~21:05 UTC rollover, or accept that the new code
    reads Nov 27's old stamps as lower (allowed).
- **One package, every service, one step (r190 + f57).** Migration 058 (`058_g106_option_rest_cutoff_quotes`) makes the
  deploy validator require every service on an image that carries it. Stack-wide notes:
  - The r158h services (flow, market-state, lifecycle and others) jump many modules: the r170-r187 fixes they never ran
    (79's note).
  - Keep the 25 compose keys that r189 retired through r190's first session(s): a rollback to a pre-r190 image reads an
    unset key as OFF. The per-service list is in `rollout/switches-permanent-20261126/GATES.md`.
  - The first r190 session (Fri Nov 27) is an early close (13:00 ET = 18:00 UTC): fewer windows to judge, less time to
    fix forward. Thu Nov 26 is a full holiday, so the move happens with no session running.
- **Switch sheet for r190's first session** (new keys; every existing live key unchanged):

| Service | Key | Value | Note |
|---|---|---|---|
| Options window | `REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD` | RECORD | R114 |
| Options window | `REALTIME_V3_OS_HORIZON_EXPRESSION` | RECORD | A2 v2 record |
| Options window | `REALTIME_V3_O1_O3_ACTIVITY_SHADOW` | RECORD | RB5b |
| Options window | `REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES` | RECORD (user's yes Nov 26: the window service gets the provider key as the compose secret `realtime_v2_provider_key` + `--provider-key-file` on its command, not its healthcheck). **Needs r191 on the window**: r190's guard refuses the key (Nov 26 restart loop), so X5 stays OFF until r191 is deployed. Withdraw = unset the key, then remove the secret (window keyless again); no rebuild. The key stays while X5 runs (RECORD now, ON later) unless the fetch moves to the scheduler before ON | X5 |
| Options scheduler | `REALTIME_V3_OPTIONS_SIGNAL_ROUTE` | RECORD | RB9 |
| Options scheduler | `REALTIME_V3_OPTIONS_REST_CANCEL_NETTING` | RECORD | RB3c; ON at a later pre-open |
| Options scheduler | `REALTIME_V3_OPTIONS_REST_TRADES_FIRST_PAGE_CAP` | unset (340) for Nov 27 unless the VM rehearsal shows a clear margin at 600 (user, Nov 26); the adaptive cap that makes a raise self-correcting is G106 RB11, next package | |
| Options scheduler | `REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND` | 100 once the scheduler runs r191 (r190 does not read it); unset = unpaced | R116 pacing, r191 |
| all provider callers | `REALTIME_V2_PROVIDER_BUDGET_COUNT_MODE` | unset (CACHED) | EXACT = the old counting, no rebuild |
| API | `REALTIME_V2_TICKER_PUBLICATION_GRACE_SECONDS` | 240 | R115 |
| finalizer | `REALTIME_V2_CONFIRMED_EMPTY_MINUTES` | ON | owed since Nov 25 (A1) |
| frontend | image f57 | - | freshness wording + nav |
- **Identity:** one commit per image tree (exact built tree), image digests, candidates line, migration inventory,
  policy hashes (selector v2 `61f1015e`, RB9 `c65b4ade`, X5's), and the switch sheet in the handover.
- **Rollback:** switch OFF first. Image rollback is per service to the previous image. The schema stays (additive).
