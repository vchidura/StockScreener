# G106 flow study review: what published research supports, against the flow policy (Nov 20 2026)

Written Nov 20 2026 ~07:15 UTC by session stockscreener-20 at the user's direction: "consider the flow policy and
well-known options study material to determine the right set of strategies instead of assuming and building
something". Matrix row OP8 (`G106_IMPLEMENTATION_MATRIX.md` section 10). Nothing is built or changed by this note.

**How far this goes.** Each study below was checked by a web search on Nov 20 against its abstract or a working-paper
copy; the full texts were not read. The studies measure stock returns over days to weeks, mostly on data from before
retail option volume grew. They say which kinds of option information have predicted stock prices. They do not show
that an intraday option package on our 16 names is profitable. Our own evidence is in `G106_DETECTOR_RESEARCH.md`
(Nov 10-16) and ops `evidence/open-review-20261120/RESULTS.md` (Nov 19).

## 1. What the studies found

| Study | Finding | Data it needed |
|---|---|---|
| Pan and Poteshman, Review of Financial Studies 2006 | A put-call ratio built only from volume that buyers initiated to **open** positions predicts the stock: low-ratio stocks beat high-ratio stocks by more than 40 bp the next day and more than 1% over the next week. The predictability comes from the part that is not publicly observable, and it is stronger for contracts with more leverage | Exchange open/close data (CBOE), per underlying, at least 50 open-buy contracts a day |
| Ge, Lin and Pearson, Journal of Financial Economics 2016 | Of the signed components of option volume, calls bought to open are the strongest predictor of returns, then call sales that close a long position. Embedded leverage is the main channel | Signed open/close volume |
| Bergsma, Fodor, Singal and Tayal, Financial Management 2020 | A composite score of signed option-to-stock volume in the **first 30 minutes** after the open predicts the stock's return for the rest of the day; stronger after overnight earnings and for stocks with wide spreads relative to their options | Intraday signed option volume |
| Johnson and So, Journal of Financial Economics 2012 | Option volume divided by stock volume (O/S): the lowest decile outperforms the highest by 0.34% a week. High option volume relative to the stock leans bearish, explained by short-sale costs | Daily total volumes only |
| Cremers and Weinbaum, JFQA 2010 | The implied-volatility gap between matched calls and puts (a put-call parity deviation): stocks with relatively expensive calls beat stocks with relatively expensive puts by 50 bp a week | Chain quotes and IV |
| Xing, Zhang and Zhao, JFQA 2010 | A steep smirk (OTM put IV minus ATM call IV) predicts lower stock returns | Chain quotes and IV |
| Augustin, Brenner and Subrahmanyam, Management Science 2019 | About a quarter of 1,859 takeover targets showed abnormal option volume before the announcement, greatest in short-dated out-of-the-money calls | Daily volume by contract |
| Savickas and Wilson, JFQA 2003 | On CBOE trades with known direction, the quote rule signs 83% correctly, Lee-Ready 80%, the tick rule 59%; trades outside or at reversed quotes are badly misclassified | Trades and quotes |
| Grauer, Schuster and Uhrig-Homburg, "Option trade classification" (working paper) | The stock-market rules perform poorly on option trades; a rule that compares the trade size with the quoted bid and ask sizes improves accuracy (reported 9% to 47%) | Trades, quotes with sizes |
| Bryzgalova, Pavlova and Sikorskaya, Journal of Finance 2023 | Retail trading recently exceeded 60% of option volume; retail prefers cheap weekly options (average spread 12.6%) and loses on average. Small trades (up to 10 contracts) are used as a retail measure | Trade sizes and routing |
| Beckmeyer, Branger and Gayda (SSRN 2023) | Retail buyers of 0DTE S&P 500 options lose on average; about 75% of retail S&P option trades were 0DTE | Retail trade flags |

Related market fact: exchange volume summaries bucket trades at under 100, 100-199 and over 199 contracts (Cboe
Open-Close), and one venue reports about 17% of option contract volume in the opening half hour (MEMX, April 2026;
one venue, indicative only).

## 2. What that means for our detectors

1. **The published signal is at the name level, signed, and call against put.** No study above finds information in
   one contract's volume divided by its open interest. Our O1 rule is that per-contract ratio with the contract type as
   direction. Our own data agrees with the studies: the type does not track the day (`G106_DETECTOR_RESEARCH.md` 3.3),
   and O1 lost on Nov 18 and 19.
2. **The information is in opening trades initiated by the buyer.** We have no open/close flag: the provider feed gives
   trades and quotes only. Volume above prior open interest proves that some of the day's volume opened positions, not
   which prints did, and it is high by construction on 0DTE and on contracts that were in the money at the prior close.
   Exchange open/close data exists as a separate purchased product, per exchange.
3. **The side of a trade can be read with about 80% accuracy at best from quotes.** On our stored prints 31% of premium
   is classifiable at HIGH or MEDIUM confidence; 27% is inside the spread and 27% multi-leg. The trade-size rule uses
   quote sizes, which `rt.option_flow_events` already stores (`quote_bid_size`, `quote_ask_size`).
4. **Small prints are retail, and retail loses.** The flow policy's Sweep and Accumulation member floors (5 to 50
   contracts) sit inside the retail size range; on Nov 19 the median stored ACCUMULATION print was 10 contracts and the
   median SWEEP print 20. The Block floors (100 to 500 contracts) and Ultra-short floors (250 to 1,000) are above it.
   The cluster rules (print count, exchanges, cluster premium) are what would make small prints evidence; the O1 path
   does not require them.
5. **The first 30 minutes are supported as a signal window**, as a name-level signed score that predicts the stock for
   the rest of the day. That matches the user's goal and the in-house finding that flow confirms stock triggers (hit
   0.63 at +60 minutes, n 94). It does not support a per-contract alert at 09:31.
6. **Three chain-only signals have published support and need no stream slot:** the call-put implied-volatility gap,
   the smirk, and option-to-stock volume. Their horizon is days to a week. The design parks the parity deviation as
   low value (design 5, "Parked"); the Cremers and Weinbaum result is a reason to reopen it as an observation.
7. **0DTE:** the published retail result and our own (49 0DTE alerts, -54% to the close) point the same way. The O1
   0DTE gate is already ON.

## 3. "Institutional activity", as a definition to test

A print or cluster counts as institutional evidence when all of these hold. Each line names its source.

| Condition | Source |
|---|---|
| Single-leg (a multi-leg print reports a net price and has no side) | Flow policy; classifier; row OP3 |
| Size above the retail range: at least 100 contracts, or the flow policy's Block / Ultra-short floor for the tier | Retail small-trade measure (up to 10 contracts); exchange size buckets (100, 200); flow policy Block table |
| Small prints only as a FINAL cluster of the profile (prints, exchanges, cluster premium) | Flow policy Sweep / Accumulation tables |
| Side from the quote at HIGH or MEDIUM confidence, at or through the ask or bid | Flow policy; Savickas and Wilson for the accuracy limit |
| Opening proxy stated, not assumed: cumulative volume above prior open interest, never on 0DTE | Pan and Poteshman (opening volume); in-house 0DTE result |

This is a labelling rule for evidence. It is not a trade signal: on Nov 19 at-the-ask and large prints did no better
than the rest (RESULTS 3).

## 4. Candidate strategy set (to replay and record; none is built or proposed for ON)

| # | Candidate | Basis | Uses | Proof needed before any alert |
|---|---|---|---|---|
| S1 | Opening flow score per name: signed premium (bought calls and sold puts against bought puts and sold calls) in the first 30 minutes, expressed through a separately chosen contract | Bergsma et al.; Pan and Poteshman; in-house flow-confirmed triggers | Stream for the watched set, REST trades and quotes for chain candidates (B4), OP2 for where the volume is | Rest-of-day stock return by score group over at least 10 sessions with up and down days; classified coverage per name; the same test with the stock thesis (QR6) |
| S2 | Institutional print label (section 3) on O1 and U-SCAN records | Section 3 | Stored events and clusters (OP3, OP4) | Share of events and alerts that meet it per session; outcome by label over at least 5 sessions |
| S3 | Call-put implied-volatility gap per name (matched strikes and expiries) | Cremers and Weinbaum | Chain capture, H1 daily history | Record daily; next-day and next-week stock return by group once 20 sessions exist |
| S4 | Smirk per name against its own history | Xing, Zhang and Zhao | Chain capture; V-SKEW already records a 25-delta version | Same as S3 |
| S5 | Option-to-stock volume per name | Johnson and So | Chain day volume, stock day volume | Same as S3; note the published sign is bearish for high O/S |
| S6 | Pre-event abnormal volume in short-dated OTM calls | Augustin et al. | U-SCAN and OP2 with an event calendar | Observation only; horizon is days, not minutes |
| Drop | Per-contract volume / OI as a direction; small-print profile rows as institutional evidence; ratio alerts on 0DTE | Sections 2.1, 2.4, 2.7 | - | - |

Order by the user's objective (intraday first): S1 and S2, then S3 to S5, then S6. S1 depends on side coverage, so the
trade-size classification check (section 2.3) comes with it.

## 5. Not known

- Whether the provider can supply open/close or customer-type volume. It does not on the feed we use; the exchange
  products are separate purchases and cover one exchange group each.
- Whether any of these results holds intraday on 16 liquid names in 2026. Most samples end before the retail growth.
- The accuracy of our own side classification: no trade in our data has a known direction to check against.
- Effect sizes after costs for option packages. The studies report stock returns.

## Sources

- Pan and Poteshman: https://www.nber.org/papers/w10925 ; https://econpapers.repec.org/RePEc:oup:rfinst:v:19:y:2006:i:3:p:871-908
- Ge, Lin and Pearson: https://ideas.repec.org/a/eee/jfinec/v120y2016i3p601-622.html
- Bergsma, Fodor, Singal and Tayal: https://econpapers.repec.org/RePEc:bla:finmgt:v:49:y:2020:i:3:p:769-804
- Johnson and So: https://ideas.repec.org/a/eee/jfinec/v106y2012i2p262-286.html
- Cremers and Weinbaum: https://ideas.repec.org/a/cup/jfinqa/v45y2010i02p335-367_00.html
- Xing, Zhang and Zhao: cited through https://www.nber.org/papers/w19590.pdf and the Cremers and Weinbaum record
- Augustin, Brenner and Subrahmanyam: https://econpapers.repec.org/RePEc:inm:ormnsc:v:65:y:2019:i:12:p:5697-5720
- Savickas and Wilson: https://econpapers.repec.org/RePEc:cup:jfinqa:v:38:y:2003:i:04:p:881-902_00
- Grauer, Schuster and Uhrig-Homburg (via a reproduction of the paper's rules): https://karelze.github.io/tclf/option_trade_classification
- Bryzgalova, Pavlova and Sikorskaya: https://ideas.repec.org/p/cpr/ceprdp/17688.html
- Beckmeyer, Branger and Gayda (secondary summary): https://www.wealthmanagement.com/equities/retail-investors-are-in-love-with-same-day-options
- Cboe Open-Close volume summary: https://datashop.cboe.com/volume-summary-data
- MEMX opening half-hour share: https://memx.com/insights/after-hours-trading-trends-new-non-penny-options-market-share-record
