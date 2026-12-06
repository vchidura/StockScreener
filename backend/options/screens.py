"""Options screen definitions (schema options-screen-v1): the foundation for built-in, custom and, later, generated
screens.

A screen is a validated JSON document, not code: a rule tree over the contract fields (comparisons joined by all /
any / not), optional per-tier parameters the rule refers to by name, a sort and caps. The API evaluates the same
definition for every row it serves (published and breadth). A later natural-language layer produces this document and
nothing else, so it is checked by the same schema before it runs (docs/OPTIONS_SCREENS_FUTURE_DESIGN.md).

Built-in screens live in `options/policies/option_screens_v1.json`; each is identified by its id, version and the hash
of its canonical document. The open interest change screens (`option_screens_oi_change_v1.json`) exist only with
`REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE=ON`.
"""
from __future__ import annotations

import hashlib
import json
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from typing import Literal, Mapping, Sequence, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

from options.discovery import CONTRACT_FILTERS, OI_CHANGE_CONTRACT_FILTERS, SCREENER_EXTRA_FILTERS

SCREEN_SCHEMA_VERSION = "options-screen-v1"
BUILTIN_SCREENS_PATH = Path(__file__).resolve().parent / "policies" / "option_screens_v1.json"
# The screens over the open interest change: a file of their own, listed and run only with
# REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE=ON (the rows carry the change only then).
OI_CHANGE_SCREENS_PATH = Path(__file__).resolve().parent / "policies" / "option_screens_oi_change_v1.json"
# Fields a rule may read: the published contract fields plus the values the evaluator derives for every row.
DERIVED_FIELDS = {
    "day_premium": "Day volume x option mark x 100 (USD); unavailable without both",
    "spread_fraction": "(ask - bid) / midpoint of the retained quote; unavailable without a two-sided quote",
}
_FIELD_SPECIFICATIONS = {**CONTRACT_FILTERS, **SCREENER_EXTRA_FILTERS, **OI_CHANGE_CONTRACT_FILTERS}
SCREEN_FIELDS = tuple(sorted(set(_FIELD_SPECIFICATIONS) | set(DERIVED_FIELDS)))
ScreenField = Literal[SCREEN_FIELDS]  # type: ignore[valid-type]
ScreenOperator = Literal[">=", ">", "<=", "<", "==", "!=", "in", "not_in"]
_ID = r"^[a-z0-9][a-z0-9-]{0,63}$"
_PARAMETER = r"^[a-z][a-z0-9_]{0,47}$"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class Comparison(_Strict):
    field: ScreenField
    op: ScreenOperator
    value: float | tuple[float, ...] | None = None
    parameter: str | None = Field(default=None, pattern=_PARAMETER)

    @model_validator(mode="after")
    def one_operand(self):
        if (self.value is None) == (self.parameter is None):
            raise ValueError("a comparison takes exactly one of value or parameter")
        if self.op in ("in", "not_in") and not isinstance(self.value, tuple):
            raise ValueError("in / not_in compare against a list of values")
        if self.op not in ("in", "not_in") and isinstance(self.value, tuple):
            raise ValueError("only in / not_in take a list")
        return self


class AllOf(_Strict):
    all: tuple["Rule", ...] = Field(min_length=1, max_length=32)


class AnyOf(_Strict):
    any: tuple["Rule", ...] = Field(min_length=1, max_length=32)


class NotOf(_Strict):
    not_: "Rule" = Field(alias="not")
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


Rule = Union[Comparison, AllOf, AnyOf, NotOf]
AllOf.model_rebuild()
AnyOf.model_rebuild()
NotOf.model_rebuild()


# Dec 6 2026 (user): an underlying the tier map does not list gets the middle tier, as the O1 flow policy (O-3, Nov 15,
# `advanced_options_flow_policy.DEFAULT_FLOW_UNDERLYING_TIER`) and the U-SCAN lane already do. The tier maps name the
# October / November names; excluding the rest left 16 of 25 underlyings out of the Unusual-activity screens and 9 out
# of the U-scan screens on Dec 4. The policy file and its hashes are unchanged (the U-SCAN policy hash is built from
# them); `untiered` keeps its stored value and the evaluation below applies the default.
DEFAULT_UNDERLYING_TIER = "CORE_MEGA_CAP"


class TierParameters(_Strict):
    """Per-tier values a rule refers to by name; an underlying outside the tier map gets DEFAULT_UNDERLYING_TIER."""
    underlying_tiers: dict[str, str] = Field(min_length=1)
    values: dict[str, dict[str, float]] = Field(min_length=1)
    untiered: Literal["EXCLUDE"] = "EXCLUDE"

    @model_validator(mode="after")
    def complete(self):
        tiers = set(self.underlying_tiers.values())
        if tiers - set(self.values):
            raise ValueError(f"tiers without values: {sorted(tiers - set(self.values))}")
        names = {frozenset(values) for values in self.values.values()}
        if len(names) != 1:
            raise ValueError("every tier must define the same parameters")
        return self


class Caps(_Strict):
    per_underlying: int | None = Field(default=None, ge=1, le=500)
    total: int | None = Field(default=None, ge=1, le=500)


class ScreenDefinition(_Strict):
    schema_version: Literal["options-screen-v1"]
    id: str = Field(pattern=_ID)
    version: int = Field(ge=1)
    name: str = Field(min_length=1, max_length=80)
    summary: str = Field(min_length=1, max_length=400)
    contract_type: Literal["CALL", "PUT"] | None = None
    rule: Rule
    parameters: TierParameters | None = None
    sort: ScreenField = "day_volume"
    descending: bool = True
    caps: Caps = Caps()
    source: str = Field(default="", max_length=200)

    @model_validator(mode="after")
    def parameters_resolve(self):
        named = set(_parameters_of(self.rule))
        available = set(next(iter(self.parameters.values.values()))) if self.parameters else set()
        if named - available:
            raise ValueError(f"rule refers to undefined parameters: {sorted(named - available)}")
        return self

    @property
    def sha256(self) -> str:
        return hashlib.sha256(
            json.dumps(self.model_dump(mode="json", by_alias=True), sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()


def _parameters_of(rule) -> list[str]:
    if isinstance(rule, Comparison):
        return [] if rule.parameter is None else [rule.parameter]
    if isinstance(rule, NotOf):
        return _parameters_of(rule.not_)
    return [name for child in (rule.all if isinstance(rule, AllOf) else rule.any) for name in _parameters_of(child)]


def _number(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def derive_screen_fields(row: Mapping[str, object]) -> dict[str, object]:
    """The derived values of one row (added to the row so they can be shown, sorted and filtered)."""
    volume = _number(row.get("day_volume"))
    mark = _number(row.get("mark")) or _number(row.get("model_mark"))
    premium = volume * mark * 100 if volume is not None and mark is not None and mark > 0 else None
    bid, ask = _number(row.get("bid")), _number(row.get("ask"))
    # Dec 6: the quoted spread as a share of the midpoint; a one-sided, crossed or zero quote has none.
    midpoint = (bid + ask) / 2 if bid is not None and ask is not None and bid >= 0 and ask >= bid else None
    spread = (ask - bid) / midpoint if midpoint is not None and midpoint > 0 else None
    return {"day_premium": None if premium is None else format(premium.quantize(Decimal("0.01")), "f"),
            "spread_fraction": None if spread is None else round(float(spread), 6)}


def open_interest_change_fields(row: Mapping[str, object], previous: Mapping[str, object]) -> dict[str, object]:
    """One row's open interest beside the previous session's (`previous`: contract ticker -> open interest). The chain's
    open interest is the prior settlement, so the change is what was opened or closed during the previous session.
    Every key is always present; a value is None when it cannot be computed (no previous row, or a previous of 0 for
    the fraction)."""
    before = _number(previous.get(str(row.get("contract_ticker"))))
    today = _number(row.get("open_interest"))
    change = None if before is None or today is None else today - before
    return {
        "open_interest_previous": None if before is None else int(before),
        "open_interest_change": None if change is None else int(change),
        "open_interest_change_fraction": None if change is None or before <= 0 else round(float(change / before), 6),
    }


def _holds(rule, row: Mapping[str, object], parameters: Mapping[str, float]) -> bool:
    if isinstance(rule, AllOf):
        return all(_holds(child, row, parameters) for child in rule.all)
    if isinstance(rule, AnyOf):
        return any(_holds(child, row, parameters) for child in rule.any)
    if isinstance(rule, NotOf):
        return not _holds(rule.not_, row, parameters)
    value = _number(row.get(rule.field))
    if value is None:
        return False  # a missing value never satisfies a comparison (and its negation reads as not satisfied too)
    if rule.op in ("in", "not_in"):
        member = value in {Decimal(str(item)) for item in rule.value}
        return member if rule.op == "in" else not member
    operand = Decimal(str(rule.value if rule.parameter is None else parameters[rule.parameter]))
    return {
        ">=": value >= operand, ">": value > operand, "<=": value <= operand, "<": value < operand,
        "==": value == operand, "!=": value != operand,
    }[rule.op]


def evaluate_screen(
    definition: ScreenDefinition, rows: Sequence[Mapping[str, object]],
) -> tuple[list[dict[str, object]], dict[str, object]]:
    """The rows the screen selects, in its order and within its caps, and what it did (for the page's notes)."""
    selected, untiered, defaulted = [], set(), set()
    for row in rows:
        if definition.contract_type and row.get("contract_type") != definition.contract_type:
            continue
        underlying = str(row.get("underlying"))
        parameters: Mapping[str, float] = {}
        if definition.parameters is not None:
            tier = definition.parameters.underlying_tiers.get(underlying)
            if tier is None:
                if DEFAULT_UNDERLYING_TIER not in definition.parameters.values:
                    untiered.add(underlying)  # a screen without the middle tier cannot default; it says so
                    continue
                tier = DEFAULT_UNDERLYING_TIER
                defaulted.add(underlying)
            parameters = definition.parameters.values[tier]
        enriched = {**row, **derive_screen_fields(row)}
        if definition.parameters is not None:
            enriched["screen_tier"] = tier
        if _holds(definition.rule, enriched, parameters):
            selected.append(enriched)
    present = [row for row in selected if _number(row.get(definition.sort)) is not None]
    absent = [row for row in selected if _number(row.get(definition.sort)) is None]
    present.sort(key=lambda row: (_number(row[definition.sort]), str(row.get("contract_ticker"))),
                 reverse=definition.descending)
    ordered, per_underlying = [], {}
    for row in present + absent:
        count = per_underlying.get(row["underlying"], 0)
        if definition.caps.per_underlying is not None and count >= definition.caps.per_underlying:
            continue
        if definition.caps.total is not None and len(ordered) >= definition.caps.total:
            break
        per_underlying[row["underlying"]] = count + 1
        ordered.append(row)
    return ordered, {
        "id": definition.id, "version": definition.version, "sha256": definition.sha256,
        "matched": len(selected), "shown": len(ordered), "untiered_underlyings": sorted(untiered),
        "default_tier_underlyings": sorted(defaulted),
        "caps": definition.caps.model_dump(),
    }


def _load_screens(path: Path) -> dict[str, ScreenDefinition]:
    document = json.loads(path.read_text(encoding="utf-8"))
    screens = [ScreenDefinition.model_validate(item) for item in document["screens"]]
    if len({screen.id for screen in screens}) != len(screens):
        raise ValueError("built-in screen ids must be unique")
    return {screen.id: screen for screen in screens}


@lru_cache(maxsize=1)
def builtin_screens() -> dict[str, ScreenDefinition]:
    return _load_screens(BUILTIN_SCREENS_PATH)


@lru_cache(maxsize=1)
def oi_change_screens() -> dict[str, ScreenDefinition]:
    screens = _load_screens(OI_CHANGE_SCREENS_PATH)
    if set(screens) & set(builtin_screens()):
        raise ValueError("built-in screen ids must be unique")
    return screens


def available_screens(*, oi_change: bool = False) -> dict[str, ScreenDefinition]:
    """The screens a request may name: the built-in ones, and the open interest change screens when the caller serves
    the open interest change (off: not listed, and their ids are unknown like any other)."""
    return {**builtin_screens(), **oi_change_screens()} if oi_change else builtin_screens()


def rule_labels(rule, parameters: TierParameters | None = None) -> list[str]:
    """Plain lines describing a rule (the page shows them; per-tier values are spelled out)."""
    def label(node) -> str:
        if isinstance(node, Comparison):
            field = _FIELD_SPECIFICATIONS.get(node.field, {}).get("label") or node.field.replace("_", " ")
            if node.parameter is not None and parameters is not None:
                values = ", ".join(
                    f"{tier} {values[node.parameter]:g}" for tier, values in sorted(parameters.values.items())
                )
                return f"{field} {node.op} {values}"
            if isinstance(node.value, tuple):
                return f"{field} {'in' if node.op == 'in' else 'not in'} {', '.join(f'{v:g}' for v in node.value)}"
            return f"{field} {node.op} {node.value:g}"
        if isinstance(node, NotOf):
            return f"not ({label(node.not_)})"
        joiner = " and " if isinstance(node, AllOf) else " or "
        return joiner.join(label(child) for child in (node.all if isinstance(node, AllOf) else node.any))
    if isinstance(rule, AllOf):
        return [label(child) for child in rule.all]
    return [label(rule)]


def customize_screen(definition: ScreenDefinition, overrides) -> ScreenDefinition:
    """A built-in screen with the page's edits applied (Nov 10): fixed minimums replaced or removed, tier minimums
    replaced, the DTE exclusion replaced or removed, caps replaced. Only a flat all-of screen can be edited, and only
    the criteria it has; the result is validated as a screen like any other."""
    leaves = definition.rule.all if isinstance(definition.rule, AllOf) else (definition.rule,)
    rule_fields = set()
    maximum_fields = set()
    maximums = getattr(overrides, "maximums", None) or {}
    kept = []
    tier_parameters = {}
    for leaf in leaves:
        negated = isinstance(leaf, NotOf)
        node = leaf.not_ if negated else leaf
        if not isinstance(node, Comparison):
            raise ValueError("this screen cannot be edited field by field")
        document = leaf.model_dump(mode="json", by_alias=True)
        if negated and node.op == "in" and node.field == "calendar_dte":
            rule_fields.add("exclude_calendar_dte")
            if overrides.exclude_calendar_dte is not None:
                if not overrides.exclude_calendar_dte:
                    continue
                document = {"not": {**document["not"], "value": [float(value) for value in overrides.exclude_calendar_dte]}}
        elif not negated and node.parameter is not None:
            tier_parameters[node.field] = node.parameter
        elif not negated and node.op in (">=", ">") and node.value is not None and not isinstance(node.value, tuple):
            rule_fields.add(node.field)
            if node.field in overrides.minimums:
                minimum = overrides.minimums[node.field]
                if minimum is None:
                    continue
                document = {**document, "value": float(minimum)}
        elif not negated and node.op in ("<=", "<") and node.value is not None and not isinstance(node.value, tuple):
            # Nov 22: an upper bound of the screen (delta <= 0.30, DTE <= 45, OI change <= -1000) is editable too.
            maximum_fields.add(node.field)
            if node.field in maximums:
                maximum = maximums[node.field]
                if maximum is None:
                    continue
                document = {**document, "value": float(maximum)}
        kept.append(document)
    unknown = set(overrides.minimums) - rule_fields
    unknown |= {f"{field} (maximum)" for field in set(maximums) - maximum_fields}
    unknown |= set(overrides.tier_minimums) - set(tier_parameters)
    if overrides.exclude_calendar_dte is not None and "exclude_calendar_dte" not in rule_fields:
        unknown.add("exclude_calendar_dte")
    if unknown:
        raise ValueError(f"screen {definition.id} has no editable criterion for: {sorted(unknown)}")
    if not kept:
        raise ValueError("a screen needs at least one criterion")
    body = definition.model_dump(mode="json", by_alias=True)
    body["rule"] = {"all": kept}
    if overrides.tier_minimums:
        values = {tier: dict(items) for tier, items in body["parameters"]["values"].items()}
        for field, by_tier in overrides.tier_minimums.items():
            if set(by_tier) - set(values):
                raise ValueError(f"unknown tiers for {field}: {sorted(set(by_tier) - set(values))}")
            for tier, value in by_tier.items():
                if value < 0:
                    raise ValueError("a tier minimum cannot be negative")
                values[tier][tier_parameters[field]] = float(value)
        body["parameters"]["values"] = values
    if overrides.caps is not None:
        body["caps"] = {**body["caps"], **overrides.caps}
    return ScreenDefinition.model_validate(body)


def screen_criteria(rule, parameters: TierParameters | None) -> list[dict[str, object]] | None:
    """The rule as flat criteria for the page to prefill its filter fields (Nov 10): one item per comparison of a
    top-level all-of (or a single comparison), with `negated` for a `not`, `value` for a fixed operand and
    `values_by_tier` for a tier parameter. None when the rule is not that flat shape (the page then shows `rules`)."""
    leaves = rule.all if isinstance(rule, AllOf) else (rule,)
    criteria = []
    for leaf in leaves:
        negated = isinstance(leaf, NotOf)
        node = leaf.not_ if negated else leaf
        if not isinstance(node, Comparison):
            return None
        item: dict[str, object] = {"field": node.field, "op": node.op, "negated": negated}
        if node.parameter is not None:
            if parameters is None:
                return None
            item["values_by_tier"] = {tier: values[node.parameter] for tier, values in parameters.values.items()}
        else:
            item["value"] = list(node.value) if isinstance(node.value, tuple) else node.value
        criteria.append(item)
    return criteria


def builtin_screen_catalog(*, oi_change: bool = False) -> list[dict[str, object]]:
    return [
        {
            "id": screen.id, "version": screen.version, "sha256": screen.sha256, "name": screen.name,
            "summary": screen.summary, "contract_type": screen.contract_type, "sort": screen.sort,
            "descending": screen.descending, "caps": screen.caps.model_dump(),
            "rules": rule_labels(screen.rule, screen.parameters),
            "criteria": screen_criteria(screen.rule, screen.parameters),
            "tiers": None if screen.parameters is None else screen.parameters.underlying_tiers,
            "source": screen.source,
            # Nov 22: this API applies `screen_overrides.maximums`; the page sends them only when it sees this.
            "maximums_editable": True,
        }
        for screen in available_screens(oi_change=oi_change).values()
    ]
