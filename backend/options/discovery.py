from __future__ import annotations

import os
from datetime import date
from typing import ClassVar, Literal, Mapping, get_args

from pydantic import BaseModel, ConfigDict, Field, model_validator


CONTRACT_FILTERS = {
    "calendar_dte": {"label": "DTE", "unit": "days", "minimum": 0, "maximum": 365, "integer": True},
    "model_mark": {"label": "Option mark", "unit": "USD/share", "minimum": 0},
    "spot": {"label": "Underlying price", "unit": "USD", "minimum": 0},
    "absolute_delta": {"label": "Absolute delta", "unit": "ratio", "minimum": 0, "maximum": 1},
    "local_iv": {"label": "Implied volatility", "unit": "fraction", "minimum": 0},
    "local_gamma": {"label": "Gamma", "unit": "delta/USD", "minimum": 0},
    "local_theta_per_day": {"label": "Theta", "unit": "USD/share/day"},
    "local_vega_per_vol_point": {"label": "Vega", "unit": "USD/share/IV point", "minimum": 0},
    "otm_fraction": {"label": "OTM distance", "unit": "fraction"},
    "day_volume": {"label": "Volume", "unit": "contracts", "minimum": 0, "integer": True},
    "open_interest": {"label": "Open interest", "unit": "contracts", "minimum": 0, "integer": True},
    "volume_open_interest_ratio": {"label": "Volume / OI", "unit": "ratio", "minimum": 0},
    # Derived per row by the realtime Screener (options/screens.py): day volume x option mark x 100.
    "day_premium": {"label": "Day premium", "unit": "USD", "minimum": 0},
}
DERIVED_CONTRACT_FIELDS = frozenset({"day_premium"})
# The open interest change since the previous session. Served, filtered and sorted by the realtime Screener only with
# REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE=ON, so these are kept out of CONTRACT_FILTERS: with the switch off the catalog
# and the request contract stay exactly as they were.
OI_CHANGE_CONTRACT_FILTERS = {
    "open_interest_change": {"label": "OI change", "unit": "contracts", "integer": True},
    "open_interest_change_fraction": {"label": "Relative OI change", "unit": "fraction"},
}
OPTIONS_SCREEN_OI_CHANGE_SWITCH = "REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE"


def options_screen_oi_change_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """`REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE`: unset, blank or OFF leaves the Options Screener as it was; ON adds the
    open interest change per contract, its two fields and its two screens. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(OPTIONS_SCREEN_OI_CHANGE_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{OPTIONS_SCREEN_OI_CHANGE_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"


def contract_filters(*, oi_change: bool = False) -> dict[str, dict]:
    """The Screener's filter and sort fields; the open interest change fields only when the caller serves them."""
    return {**CONTRACT_FILTERS, **OI_CHANGE_CONTRACT_FILTERS} if oi_change else CONTRACT_FILTERS


# Dec 6 (user, screener rebuild): fields only the realtime Options Screener serves, kept out of CONTRACT_FILTERS (which
# also builds SQL over stored columns in `contract_filter_sql`):
#   spread_fraction  (ask - bid) / midpoint of the row's retained quote, derived per row (options/screens.py);
#   iv_rank / iv_percentile  the underlying's 30-day at-the-money IV rank and percentile over 252 sessions
#                    (realtime/index_volatility.py), the same value on every contract of that underlying. Only the
#                    underlyings with that history carry a value (SPY, QQQ, IWM until the IV history backfill covers
#                    the rest); every other row is null, so a bound on these fields leaves those rows out.
SCREENER_EXTRA_FILTERS = {
    "spread_fraction": {"label": "Bid/ask spread", "unit": "fraction", "minimum": 0},
    "iv_rank": {"label": "IV rank", "unit": "fraction", "minimum": 0, "maximum": 1, "scope": "UNDERLYING"},
    "iv_percentile": {"label": "IV percentile", "unit": "fraction", "minimum": 0, "maximum": 1, "scope": "UNDERLYING"},
}
# A row may lack these keys (a producer that does not derive them, or an underlying without IV history): no value.
OPTIONAL_CONTRACT_FIELDS = frozenset({*OI_CHANGE_CONTRACT_FILTERS, *SCREENER_EXTRA_FILTERS})


def screener_contract_filters(*, oi_change: bool = False) -> dict[str, dict]:
    """The realtime Options Screener's catalog: the contract filters, its own fields, and the open interest change
    fields when served."""
    return {**CONTRACT_FILTERS, **SCREENER_EXTRA_FILTERS, **(OI_CHANGE_CONTRACT_FILTERS if oi_change else {})}


ContractField = Literal[
    "calendar_dte", "model_mark", "spot", "absolute_delta", "local_iv", "local_gamma",
    "local_theta_per_day", "local_vega_per_vol_point", "otm_fraction", "day_volume",
    "open_interest", "volume_open_interest_ratio", "day_premium",
]
ScreenerContractField = Literal[get_args(ContractField) + tuple(SCREENER_EXTRA_FILTERS)]  # type: ignore[valid-type]
OiChangeContractField = Literal[  # type: ignore[valid-type]
    get_args(ContractField) + tuple(SCREENER_EXTRA_FILTERS) + tuple(OI_CHANGE_CONTRACT_FILTERS)]


class ContractRange(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    specifications: ClassVar[Mapping[str, dict]] = CONTRACT_FILTERS
    field: ContractField
    minimum: float | None = None
    maximum: float | None = None

    @model_validator(mode="after")
    def validate_bounds(self):
        if self.minimum is None and self.maximum is None:
            raise ValueError("a filter requires at least one bound")
        if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum:
            raise ValueError("minimum exceeds maximum")
        specification = self.specifications[self.field]
        for value in (self.minimum, self.maximum):
            if value is None:
                continue
            if value < specification.get("minimum", float("-inf")) or value > specification.get("maximum", float("inf")):
                raise ValueError("bound outside field limits")
            if specification.get("integer") and not value.is_integer():
                raise ValueError("whole number required")
        return self


class ScreenOverrides(BaseModel):
    """Nov 10: the page's edits to a built-in screen, applied to that screen on the server (options.screens
    .customize_screen). Only criteria the screen already has can be changed; `None` removes a criterion."""
    model_config = ConfigDict(extra="forbid")
    minimums: dict[str, float | None] = Field(default_factory=dict, max_length=32)
    # Nov 22: the same for a screen's upper bounds (`<=` / `<` criteria: delta, DTE, OI change). Empty = unchanged.
    maximums: dict[str, float | None] = Field(default_factory=dict, max_length=32)
    tier_minimums: dict[str, dict[str, float]] = Field(default_factory=dict, max_length=8)
    exclude_calendar_dte: tuple[int, ...] | None = Field(default=None, max_length=32)
    caps: dict[Literal["per_underlying", "total"], int | None] | None = None


class EligibleChainQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_date: date | None = None
    underlyer: str | None = Field(default=None, pattern=r"^[A-Z][A-Z0-9.]{0,14}$")
    contract_type: Literal["CALL", "PUT"] | None = None
    filters: tuple[ContractRange, ...] = Field(default=(), max_length=len(CONTRACT_FILTERS))
    sort: ContractField = "day_volume"
    descending: bool = True
    limit: int = Field(default=100, ge=1, le=500)
    offset: int = Field(default=0, ge=0)
    # A built-in screen (options/policies/option_screens_v1.json) applied before these filters.
    screen_id: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9-]{0,63}$")
    screen_overrides: ScreenOverrides | None = None

    @model_validator(mode="after")
    def unique_filters(self):
        if len({item.field for item in self.filters}) != len(self.filters):
            raise ValueError("duplicate filter field")
        if self.screen_overrides is not None and self.screen_id is None:
            raise ValueError("screen overrides need a built-in screen")
        return self


class ScreenerContractRange(ContractRange):
    specifications: ClassVar[Mapping[str, dict]] = screener_contract_filters()
    field: ScreenerContractField


class ScreenerEligibleChainQuery(EligibleChainQuery):
    """The realtime Screener's request with REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE off: the base query plus the
    Screener's own fields (spread, IV rank, IV percentile)."""
    filters: tuple[ScreenerContractRange, ...] = Field(default=(), max_length=len(ScreenerContractRange.specifications))
    sort: ScreenerContractField = "day_volume"


class OiChangeContractRange(ContractRange):
    specifications: ClassVar[Mapping[str, dict]] = screener_contract_filters(oi_change=True)
    field: OiChangeContractField


class OiChangeEligibleChainQuery(EligibleChainQuery):
    """The realtime Screener's request with REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE=ON: the same query, which may also
    filter and sort by the open interest change fields."""
    filters: tuple[OiChangeContractRange, ...] = Field(default=(), max_length=len(OiChangeContractRange.specifications))
    sort: OiChangeContractField = "day_volume"


def contract_filter_sql(request: EligibleChainQuery) -> tuple[str, tuple[object, ...]]:
    clauses = []
    parameters: list[object] = []
    if request.contract_type:
        clauses.append("contract_type = %s")
        parameters.append(request.contract_type)
    if request.screen_id is not None:
        raise ValueError("built-in screens are served by the realtime Options Screener only")
    for condition in request.filters:
        for operator, value in ((">=", condition.minimum), ("<=", condition.maximum)):
            if value is not None:
                clauses.append(f"{condition.field} {operator} %s")
                parameters.append(value)
    return " AND ".join(clauses) or "TRUE", tuple(parameters)