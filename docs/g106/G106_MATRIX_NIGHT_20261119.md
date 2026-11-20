# G106 matrix row updates, night of Nov 19 2026 (live session stockscreener-76)

**Folded into `G106_IMPLEMENTATION_MATRIX.md` (the rows and section 9) on 2026-11-20 04:45 UTC; kept as the night record.**

To be folded into `G106_IMPLEMENTATION_MATRIX.md` by session stockscreener-2d at integration (2d owns the matrix file
tonight). Rows owned by this session per the Nov 19 split. Plan: `G106_PLAN_20261119.md`. Nov 19 EOD:
`backend/.realtime-canary/v3-supervised-20261102/recovery-20261104/evidence/eod-20261119/EOD_ANALYSIS.md`.

| ID | Status update (Nov 19 night) | Next |
|---|---|---|
| D11 | **Nov 19: RECORD live (r140+); coverage FAIL**: 637/1,216 name-windows OK (52%), 26/76 windows empty; reads small/stale captures (2-112 contracts, up to 11,305 s). 0 signals (max 7d/30d 1.287). **W1-A building** the input fix (newest COMPLETE fresh capture, explicit UNAVAILABLE reasons). | Fixed lane RECORD at the Nov 20 pre-open (combined image); re-check coverage EOD Nov 20 before any ON |
| H2 | **W1-B building** the nightly research dataset builder (trades + NBBO + side, 1-min NBBO bars, 5-min chain snapshots, daily close; Parquet or gz JSONL), first run Nov 19 read-only. | Nightly after R78; feeds W3 detectors and outcome measurement |
| (new) AO1 alert outcomes | **Gap found Nov 19**: every Option alert stays OPEN, NOT_BOUND_TO_PROSPECTIVE_OUTCOMES, no exit mark (40 today, 97 older); rt.option_package_mark_revisions 0 rows. **W1-C building** an offline outcome recorder (+15/+30/+60/exit/close, MAE/MFE, reasons for missing values), reproducing the hand-built Nov 18-19 tables. | Nightly offline first; a stored table needs a migration (user) |
| D17 | **W1-D building** U-SCAN observations RECORD on the Options scheduler (`REALTIME_V3_OPTIONS_USCAN`), from the AL10 phase-1 chain read; 0DTE reported separately. | RECORD at the Nov 20 pre-open; A4 shows it (W2) |
| D12 | **W1-D building** V-SKEW observations RECORD (`REALTIME_V3_OPTIONS_VSKEW`): 25-delta put-call skew at 7d/30d, percentile vs own history from rt.option_breadth_daily (Nov 9 on). | RECORD at the Nov 20 pre-open |
| D8 | OI change RECORD live (wave 2; Nov 19: 38 OPENED_LARGE on the watched 384). Use = corroboration only (review: never retro-confirmation). | W2: record field on O1/OS lines |
| D16 | Regime RECORD live (Nov 19: STRESS 70/77, BELOW_FLIP and INVERTED all day). Use = context only. | W2: record field on O1/OS lines |
| A4 | DESIGNED; waits for W1-D observation lines. | W2: API read; frontend held for the user's go (portal batch rule) |
| AL1 | DESIGNED; coverage metric over observations + alerts per name. | W2 with A4 |
| D3 / D4 | DESIGNED; per the review, observations from journal clusters first (classification before expression), and only after the market-state capacity fix. | W2 observations, replays on H2 |
| D6 / D9 / D13 | DESIGNED; need >= 5 sessions of H2 (D9 also an RV forecast with uncertainty; D13 calendar coverage). | W3 |
| C3 | DESIGNED; Nov 19 REST load measured by QR4 (19,619 requests, 0 x 429). | With the build that raises provider ceilings |
| (new) capacity | Nov 19 20:47 profile: market-state 54.3% avg / 91.7% max of a core (Nov 18 36.6%), 77% in the journal read (read_normalized_after). **480 contracts: NO on heavy days.** | W2: market-state journal read path (coordinate with 2d's R102 role patch) |
| AL11 | **Nov 19 scoring: GO** (evidence/al11-20261119/DECISION.md: premium 9.1% vs 1.9%, volume 7.8% vs 3.2%, vertical partners 64 vs 32, OS names 6 vs 1). | ON on the lifecycle overnight for Nov 20 |
| AL2 / O1DV tolerance | Nov 19 RECORD day 1 clean: built 10% -> 26% (5 s) -> 32% (15 s), 0 lost, 80/105 changed. | ON decision after Nov 20 RECORD (day 2) |
