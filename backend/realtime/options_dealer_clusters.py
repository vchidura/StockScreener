"""Dealer gamma clusters for the stock chart (Nov 26, user: draw "Dealer Cluster" bands on the ticker chart, only for
names whose options gamma exposure is computed).

Input: one gamma exposure read (`options_exposure_read.compute_exposure`, the `/api/options/exposure` answer): its
per-strike table `strikes` (dealer-signed call and put gamma in dollars per 1% move, under the read's stated convention
DEALER_LONG_CALLS_SHORT_PUTS), its `spot` and its `levels`. Pure: nothing is read or stored here. The read is kept per
capture by its own cache, so a request costs one pass over a few hundred strikes and a price grid of about 600 points.

Rule `dealer-clusters-v1`: gamma as a smooth profile over price, so that the listed strike spacing ($1 on SPY, $5 or $10
on single names) does not split one concentration into several bands or hide a strong strike next to another.
1. Strikes within MAX_DISTANCE_FRACTION of spot that carry gamma; each strike's gross gamma (|call| + |put|).
2. Profile: each strike's gross gamma spread as a normal curve of width
   sigma = max(WIDTH_FRACTION x spot, STEP_WIDTH x the median gap between those strikes),
   so neighbouring strikes merge and a lone strike still has a visible width.
3. A cluster is a peak that stands on its own: its prominence (its height above the lowest point of the profile between
   it and the nearest higher peak) is at least PROMINENCE of its height. The ripples between neighbouring strikes and
   the bumps on the flank of a broad hump are not clusters (Nov 26, user: MSFT drew four touching bands, 473-517,
   that were one hump); two concentrations with a real dip between them are.
4. Clusters highest first: a band runs outward from its peak while the profile stays between HALF_MAX of the peak and
   the peak (the half-height width), within MAX_HALF_WIDTH_FRACTION of spot from the peak, and short of a band already
   taken. A broad hump (Nov 20 QQQ: 8.6% of spot at half height) is drawn as its core, at most
   2 x MAX_HALF_WIDTH_FRACTION wide; bands never overlap.
5. A strike belongs to the band at its price; a band's share is its strikes' gross gamma over the read's gross gamma
   (every captured strike in scope). A band is kept when it holds at least MIN_SHARE and its peak stands at least
   CONCENTRATION times above the profile's quiet level within the window (its BASELINE_QUANTILE; evenly spread gamma is
   no cluster, and a broad hump around spot does not raise the quiet level); the largest MAX_CLUSTERS of them.
6. Side: the sign of the members' net gamma under the read's convention. POSITIVE means dealer hedging leans against
   moves, NEGATIVE means it follows them.
A band's place and share use gross gamma, so they do not depend on the dealer convention; only its side does.
Research observation, not a trade signal.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Mapping

import numpy as np

# The rule's parameters (fractions are of spot unless named otherwise). Tuned on the Nov 20, 24 and 25 closing chains of
# the 25 Options names: bands 1.5% of spot wide at the median (3% at most), at least 1.4% apart, 1-4 bands per name.
# A change to any of them is a new rule version: VERSION and RULE travel with every answer.
VERSION = "dealer-clusters-v1"
MAX_DISTANCE_FRACTION = 0.15     # strikes further than this from spot are not considered (the capture covers +/-20%)
WIDTH_FRACTION = 0.004           # smoothing width floor: 0.4% of spot ...
STEP_WIDTH = 0.6                 # ... or 0.6 x the median strike gap, whichever is wider (neighbouring strikes merge)
HALF_MAX = 0.5                   # a band spans the prices where the profile is at least half its peak
PROMINENCE = 0.5                 # a peak is its own cluster only if the profile dips below half of it before a higher peak
MAX_HALF_WIDTH_FRACTION = 0.015  # a band reaches at most 1.5% of spot either side of its peak (3% wide at most)
MIN_SHARE = 0.08                 # a band must hold at least 8% of the read's gross gamma ...
CONCENTRATION = 2.0              # ... and its peak must be at least twice the profile's quiet level
BASELINE_QUANTILE = 0.25         # the quiet level: this quantile of the profile within MAX_DISTANCE_FRACTION of spot
MAX_CLUSTERS = 4                 # at most this many bands, the largest shares first
GRID_FRACTION = 0.0005           # the profile is evaluated every 0.05% of spot (finer when the smoothing is narrower)
RULE = {
    "max_distance_fraction": MAX_DISTANCE_FRACTION,
    "width_fraction": WIDTH_FRACTION,
    "step_width": STEP_WIDTH,
    "half_max": HALF_MAX,
    "prominence": PROMINENCE,
    "max_half_width_fraction": MAX_HALF_WIDTH_FRACTION,
    "min_share": MIN_SHARE,
    "concentration": CONCENTRATION,
    "baseline_quantile": BASELINE_QUANTILE,
    "max_clusters": MAX_CLUSTERS,
}


def _num(value) -> str:
    """A price as plain text: 630, 762.5 (never 6.3E+2)."""
    return format(Decimal(str(value)).normalize(), "f")


def _price(value: float) -> str:
    """A computed price (band edge, centre) to the cent, as plain text."""
    return _num(round(float(value), 2))


def _decimal(value) -> Decimal | None:
    """A strike or price from the read (text or number) as a Decimal; None when missing or not a number."""
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _unavailable(reason: str) -> dict:
    """The answer when no band can be computed: the same shape, `available` false and the reason."""
    return {"version": VERSION, "rule": dict(RULE), "available": False, "reason": reason, "clusters": []}


def _stands_alone(profile: np.ndarray, peak: int) -> bool:
    """The peak's prominence is at least PROMINENCE of its height. Ties are ordered by position (the left one counts as
    higher), so a flat top has exactly one peak that stands alone."""
    height = profile[peak]
    # The col on each side: the lowest point between the peak and the nearest higher point on that side (none when the
    # profile never gets higher on that side). Prominence is the height above the higher of the two cols.
    cols = []
    left = peak - 1
    while left >= 0 and profile[left] < height:  # an equal point on the left counts as higher
        left -= 1
    if left >= 0:
        cols.append(float(profile[left + 1:peak + 1].min()))
    right = peak + 1
    while right < profile.size and profile[right] <= height:  # an equal point on the right does not
        right += 1
    if right < profile.size:
        cols.append(float(profile[peak:right].min()))
    if not cols:
        return True  # the highest point of the profile
    return height - max(cols) >= PROMINENCE * height


def _bands(profile: np.ndarray, reach: int) -> tuple[np.ndarray, list[tuple[int, int, int]]]:
    """Each grid point's band (-1: none) and each band's first, last and peak grid index, from the highest peak down; a
    band reaches at most `reach` grid points from its peak on each side."""
    # Local maxima: higher than the point before, not lower than the point after (a plateau counts once, at its start).
    rising = np.concatenate(([True], profile[1:] > profile[:-1]))
    not_falling_after = np.concatenate((profile[:-1] >= profile[1:], [True]))
    peaks = np.flatnonzero(rising & not_falling_after & (profile > 0))
    label = np.full(profile.size, -1)
    bands: list[tuple[int, int, int]] = []
    # Only peaks that stand alone become bands, highest first, so a larger cluster claims its prices before a smaller one.
    for peak in sorted((p for p in peaks.tolist() if _stands_alone(profile, p)), key=lambda index: (-profile[index], index)):
        if label[peak] != -1:
            continue  # inside a band already taken
        top, floor = profile[peak], HALF_MAX * profile[peak]
        # Walk outward while the profile stays between half the peak and the peak, within `reach`, short of a taken band.
        low = peak
        while low > max(0, peak - reach) and label[low - 1] == -1 and floor <= profile[low - 1] <= top:
            low -= 1
        high = peak
        while high < min(profile.size - 1, peak + reach) and label[high + 1] == -1 and floor <= profile[high + 1] <= top:
            high += 1
        label[low:high + 1] = len(bands)
        bands.append((low, high, peak))
    return label, bands


def dealer_clusters(read: Mapping[str, object]) -> dict:
    """The dealer gamma clusters of one gamma exposure read (see the module rule)."""
    if not read.get("available"):
        return _unavailable(str(read.get("reason") or "EXPOSURE_UNAVAILABLE"))
    if read.get("greek", "gamma") != "gamma":
        return _unavailable("NOT_A_GAMMA_READ")
    spot_value = _decimal(read.get("spot"))
    if spot_value is None or spot_value <= 0:
        return _unavailable("SPOT_UNAVAILABLE")
    spot = float(spot_value)
    parsed = []
    for row in read.get("strikes") or ():
        strike = _decimal(row.get("strike"))
        if strike is None or strike <= 0:
            continue
        parsed.append((strike, float(row.get("call") or 0), float(row.get("put") or 0)))
    parsed.sort(key=lambda item: item[0])
    if not parsed:
        return _unavailable("NO_STRIKES")
    strike_values = np.array([float(item[0]) for item in parsed])
    call = np.array([item[1] for item in parsed])
    put = np.array([item[2] for item in parsed])
    gross = np.abs(call) + np.abs(put)
    total = float(gross.sum())
    if total <= 0:
        return _unavailable("NO_GAMMA")

    # Step 1: the candidate strikes (near spot, carrying gamma). `total` stays the whole read's gross gamma, so a share is
    # of everything captured in scope, not only of the window.
    near = np.flatnonzero((np.abs(strike_values - spot) / spot <= MAX_DISTANCE_FRACTION) & (gross > 0))
    clusters: list[dict] = []
    if near.size:
        prices, weights = strike_values[near], gross[near]
        # Step 2: the smooth profile - each strike's gross gamma as a normal curve of width sigma, summed on a price grid.
        gaps = np.diff(prices)
        sigma = max(WIDTH_FRACTION * spot, STEP_WIDTH * float(np.median(gaps)) if gaps.size else 0.0)
        step = min(GRID_FRACTION * spot, sigma / 4)
        grid = np.arange(prices.min() - 3 * sigma, prices.max() + 3 * sigma + step, step)
        profile = (weights[None, :] * np.exp(-0.5 * ((grid[:, None] - prices[None, :]) / sigma) ** 2)).sum(axis=1)
        # Steps 3-4: the bands, and each strike's band (the band at the grid point nearest its price; -1 for none).
        label, bands = _bands(profile, int(MAX_HALF_WIDTH_FRACTION * spot / step))
        strike_band = label[np.clip(np.rint((prices - grid[0]) / step).astype(int), 0, grid.size - 1)]
        # Step 5: keep a band that stands above the quiet level and holds enough of the gamma, largest share first.
        baseline =float(np.quantile(profile[np.abs(grid - spot) <= MAX_DISTANCE_FRACTION * spot], BASELINE_QUANTILE))
        found = []
        for band, (low, high, peak) in enumerate(bands):
            inside = strike_band == band
            if not inside.any() or profile[peak] < CONCENTRATION * baseline:
                continue
            share = float(weights[inside].sum()) / total
            if share >= MIN_SHARE:
                found.append((share, float(grid[low]), float(grid[high]), near[inside]))
        found.sort(key=lambda item: (-item[0], item[1]))
        # Step 6 and the answer: each band's figures, its side (net gamma sign under the read's convention) and which of
        # the read's own levels fall in it (walls and peak by strike, the flip by price).
        levels = read.get("levels") or {}

        def strike_of(level) -> Decimal | None:
            return _decimal(level.get("strike") if isinstance(level, Mapping) else level)

        marks = {"CALL_WALL": strike_of(levels.get("call_wall")), "PUT_WALL": strike_of(levels.get("put_wall")),
                 "PEAK_GAMMA": strike_of(levels.get("peak_gamma_strike"))}
        flip = _decimal(levels.get("flip_spot"))
        for rank, (share, band_low, band_high, members) in enumerate(found[:MAX_CLUSTERS], start=1):
            member_gross = gross[members]
            weight = float(member_gross.sum())
            net = float((call[members] + put[members]).sum())
            centre = float((strike_values[members] * member_gross).sum() / weight)
            member_strikes = {parsed[index][0] for index in members}
            tags = [name for name, strike in marks.items() if strike is not None and strike in member_strikes]
            if flip is not None and band_low <= float(flip) <= band_high:
                tags.append("FLIP_INSIDE")
            clusters.append({
                "rank": rank,
                "low_strike": _num(parsed[int(members.min())][0]), "high_strike": _num(parsed[int(members.max())][0]),
                "band_low": _price(band_low), "band_high": _price(band_high), "center": _price(centre),
                "share": round(share, 4),
                "gross": int(round(weight)), "net": int(round(net)),
                "call": int(round(float(call[members].sum()))), "put": int(round(float(put[members].sum()))),
                "net_share": round(net / weight, 4) if weight else 0.0,
                "side": "POSITIVE" if net > 0 else "NEGATIVE" if net < 0 else "ZERO",
                "strikes": int(members.size),
                "distance_to_spot_fraction": round((centre - spot) / spot, 4),
                "contains_spot": bool(band_low <= spot <= band_high),
                "tags": tags,
            })
    return {
        "version": VERSION, "rule": dict(RULE), "available": True,
        "reason": None if clusters else "NO_CONCENTRATION",
        "clusters": clusters,
        "clustered_share": round(sum(item["share"] for item in clusters), 4),
        "gross": int(round(total)),
    }
