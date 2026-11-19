"""Read-only synthetic checks for the G106 review; no provider or database access."""
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal as D
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))

from options.dual_origin import ActivityLiquidityFloorPolicy
from realtime.advanced_options_o1_gates import (
    AGGRESSOR_SIDE_POLICY, O1AggressorTally, classify_aggressor,
)
from realtime.advanced_options_o3_inputs import (
    LegQuote, O3InputPolicy, WatchedContract, select_o3_candidates,
)
from realtime.advanced_options_os_participation import (
    Flow20Tally, OSParticipationPrint, OSSignalView, contract_participation,
    evaluate_os_participation, flow20_record, os_participation_policy_from,
)


def main():
    cutoff = datetime(2026, 11, 18, 18, tzinfo=timezone.utc)
    policy = os_participation_policy_from(
        {}, ActivityLiquidityFloorPolicy(minimum_prior_open_interest=100, minimum_day_volume=500)
    )
    rows = [
        OSParticipationPrint(ticker, "NVDA", "P", cutoff, 100, D("50000"),
                             "AT_OR_ABOVE_ASK", False, volume, 100, "HIGH")
        for ticker, volume in [("HIGH_UNMARKED", 1000), ("LOW_MARKED", 600)]
    ]
    signal = OSSignalView("OS2", "synthetic", "NVDA", -1, cutoff - timedelta(minutes=5),
                          cutoff + timedelta(minutes=25), True)
    outcome = evaluate_os_participation(
        signal, contract_participation(rows, cutoff), cutoff=cutoff, policy=policy,
        packageable=lambda ticker: ticker == "LOW_MARKED",
    )
    print("OS fallback:", outcome.confirmed_contract, "packageable=", outcome.packageable,
          "eligible alternative=LOW_MARKED ratio 6")

    expiry = date(2026, 12, 4)
    contracts = [
        WatchedContract(i, 1000 + i, 1, str(strike), "SPY", "P", D(strike), expiry, 100)
        for i, strike in enumerate([585, 588, 591, 594, 597], 1)
    ]
    quotes = {
        i: LegQuote(i, D(mark) - D(".05"), D(mark) + D(".05"), cutoff, 3000, 1000)
        for i, mark in enumerate(["1.00", "1.50", "2.20", "3.10", "4.20"], 1)
    }
    kwargs = dict(session_date=cutoff.date(), cutoff=cutoff, spot_by_underlying={"SPY": D("600")})
    limited = select_o3_candidates(contracts, quotes, **kwargs)
    wider = select_o3_candidates(
        contracts, quotes, policy=replace(O3InputPolicy(), maximum_candidates_per_underlying=10), **kwargs
    )
    print("O3 capped short strikes:", [str(row.short.strike) for row in limited.candidates])
    print("O3 structural invalidation 593: passing capped=",
          sum(row.short.strike <= D("593") for row in limited.candidates), "passing full=",
          sum(row.short.strike <= D("593") for row in wider.candidates))

    tally = O1AggressorTally(prints=101, ask_premium=D("25000"), inside_premium=D("2475000"))
    print("O1 classified coverage 1%:", classify_aggressor(tally, AGGRESSOR_SIDE_POLICY))
    flow = flow20_record(
        Flow20Tally(bull_premium=D("100001"), bear_premium=D("100000"),
                    total_premium=D("1000000"), prints=30), 1, policy, cutoff
    )
    print("FLOW20 default net $1 / $1m total:", flow)


if __name__ == "__main__":
    main()
