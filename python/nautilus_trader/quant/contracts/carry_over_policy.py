"""
Pure carry-over lifecycle policy and rollover veto precedence rules.

Separates generic new-entry funnel vetoes (`vetoed_symbols` / `rejections`)
from explicit carry-over position decisions (`CARRY_OVER_EXIT_ONLY`,
`RENEWED_ACTIVE`, `THESIS_INVALIDATED_EXIT`) so an explicit non-invalidated
carry-over decision is never overridden by a new-entry candidate elimination.
"""

from __future__ import annotations

import json
from collections.abc import Collection
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from decimal import Decimal
from typing import Any


CARRY_OVER_INVALIDATED_STATES: frozenset[str] = frozenset(
    {
        "THESIS_INVALIDATED_EXIT",
        "EXIT_THESIS_SEVERE",
        "EXIT_AT_OPEN",
        "VETO",
        "VETOED",
        "INVALIDATED",
        "FORCE_EXIT",
        "IMMEDIATE_EXIT",
    }
)

CARRY_OVER_RETAINED_STATES: frozenset[str] = frozenset(
    {
        "CARRY_OVER_EXIT_ONLY",
        "RENEWED_ACTIVE",
        "TIGHTEN_STOP",
        "TRIM_REBALANCE",
        "EXIT_HORIZON",
        "EXIT_ALPHA_DECAY",
        "EXIT_CIRCUIT",
    }
)

_ACTIONABLE_DIRECTIVE_STATES: frozenset[str] = frozenset(
    {
        "EXIT_HORIZON",
        "EXIT_ALPHA_DECAY",
        "EXIT_CIRCUIT",
        "EXIT_THESIS_SEVERE",
        "TRIM_REBALANCE",
        "TIGHTEN_STOP",
    }
)


def extract_symbol_token(raw: Any) -> str:
    """Normalizes a symbol entry (string or dict) into an uppercase ticker."""
    if isinstance(raw, Mapping):
        direct = raw.get("symbol") or raw.get("ticker")
        if direct:
            return str(direct).strip().upper()
        inst = str(raw.get("instrument_id") or "").strip().upper()
        return inst.split(".", 1)[0] if inst else ""
    if raw is None:
        return ""
    return str(raw).strip().upper()


def _extract_decision_label(entry: Mapping[str, Any]) -> str:
    raw_dir = str(entry.get("directive") or "").strip().upper()
    if raw_dir in _ACTIONABLE_DIRECTIVE_STATES:
        return raw_dir
    return (
        str(
            entry.get("decision")
            or entry.get("lifecycle_state")
            or entry.get("action")
            or entry.get("status")
            or raw_dir
            or ""
        )
        .strip()
        .upper()
    )


def _ingest_detail_mapping(
    raw_map: Mapping[str, Any],
    details_by_symbol: dict[str, dict[str, str]],
) -> None:
    if "carry_over_decisions" in raw_map:
        ingest_carry_over_details(raw_map.get("carry_over_decisions"), details_by_symbol)
        return
    for key, val in raw_map.items():
        if isinstance(val, Mapping) and (sym_k := str(key).strip().upper()):
            details_by_symbol[sym_k] = _extract_detail_fields(val)


@dataclass
class CarryOverDecisionAccumulator:
    """Mutable accumulator for carry-over decisions, vetoes, and lossless directives."""

    decisions: dict[str, str] = field(default_factory=dict)
    vetoes: set[str] = field(default_factory=set)
    details: dict[str, dict[str, str]] = field(default_factory=dict)


def ingest_plan_row_decisions(plan_row: Mapping[str, Any], acc: CarryOverDecisionAccumulator) -> None:
    """Ingest carry-over decisions, vetoes, and lossless details from a `trading_plans` row."""
    raw_rej = plan_row.get("rejections")
    if isinstance(raw_rej, str):
        try:
            raw_rej = json.loads(raw_rej)
        except (TypeError, ValueError):
            raw_rej = []
    for item in raw_rej if isinstance(raw_rej, list) else ():
        if isinstance(item, str) and item.strip():
            acc.vetoes.add(item.strip().upper())
        elif isinstance(item, Mapping):
            ingest_carry_over_decisions([item], acc.decisions, acc.vetoes)
            ingest_carry_over_details([item], acc.details)
    for col in ("regime_consensus_json", "carry_over_decisions", "review"):
        if plan_row.get(col) is not None:
            ingest_carry_over_decisions(plan_row.get(col), acc.decisions, acc.vetoes)
            ingest_carry_over_details(plan_row.get(col), acc.details)


def apply_tightened_stop(stop: Decimal | None, detail: Mapping[str, str], side: str) -> Decimal | None:
    """Apply lossless `tightened_stop` metadata conservatively in the protective direction."""
    raw = detail.get("tightened_stop")
    if not raw:
        return stop
    tight = Decimal(str(raw))
    if tight <= Decimal(0):
        return stop
    if stop is None:
        return tight
    return max(stop, tight) if str(side).strip().lower() == "long" else min(stop, tight)


def ingest_carry_over_details(
    raw_decisions: Any,
    details_by_symbol: dict[str, dict[str, str]],
) -> None:
    """Extract lossless per-symbol carry-over metadata (`directive`, `tightened_stop`, `trim_qty`)."""
    if isinstance(raw_decisions, str):
        try:
            raw_decisions = json.loads(raw_decisions)
        except (TypeError, ValueError):
            return
    if isinstance(raw_decisions, Mapping):
        _ingest_detail_mapping(raw_decisions, details_by_symbol)
        return
    if isinstance(raw_decisions, Sequence) and not isinstance(raw_decisions, (str, bytes)):
        for entry in raw_decisions:
            if isinstance(entry, Mapping) and (sym_e := extract_symbol_token(entry)):
                details_by_symbol[sym_e] = _extract_detail_fields(entry)


def _extract_detail_fields(entry: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for k in ("directive", "tightened_stop", "trim_qty", "severe_class", "lot", "evidence_source", "evidence_source_id"):
        if (val := entry.get(k)) is not None and str(val).strip():
            out[k] = str(val).strip()
    return out


def _ingest_envelope_mapping(
    mapping: Mapping[str, Any],
    decisions_by_symbol: dict[str, str],
    vetoed_symbols: set[str],
) -> None:
    for vs in mapping.get("vetoed_symbols") or ():
        sym = extract_symbol_token(vs)
        if sym:
            vetoed_symbols.add(sym)
    if "carry_over_decisions" in mapping:
        ingest_carry_over_decisions(
            mapping.get("carry_over_decisions"),
            decisions_by_symbol,
            vetoed_symbols,
        )


def _ingest_symbol_map(
    mapping: Mapping[str, Any],
    decisions_by_symbol: dict[str, str],
) -> None:
    for key, val in mapping.items():
        sym_k = str(key).strip().upper()
        if not sym_k:
            continue
        dec_v = (
            _extract_decision_label(val)
            if isinstance(val, Mapping)
            else str(val or "").strip().upper()
        )
        if dec_v:
            decisions_by_symbol[sym_k] = dec_v


def _ingest_sequence_decisions(
    entries: Sequence[Any],
    decisions_by_symbol: dict[str, str],
) -> None:
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        sym_e = extract_symbol_token(entry)
        dec_e = _extract_decision_label(entry)
        if sym_e and dec_e:
            decisions_by_symbol[sym_e] = dec_e


def ingest_carry_over_decisions(
    raw_decisions: Any,
    decisions_by_symbol: dict[str, str],
    vetoed_symbols: set[str],
) -> None:
    """Parses JSON/mapping/list decision payloads into symbol maps and veto sets."""
    if isinstance(raw_decisions, str):
        try:
            raw_decisions = json.loads(raw_decisions)
        except (TypeError, ValueError):
            return

    if isinstance(raw_decisions, Mapping):
        if "carry_over_decisions" in raw_decisions or "vetoed_symbols" in raw_decisions:
            _ingest_envelope_mapping(raw_decisions, decisions_by_symbol, vetoed_symbols)
        else:
            _ingest_symbol_map(raw_decisions, decisions_by_symbol)
        return

    if isinstance(raw_decisions, Sequence) and not isinstance(raw_decisions, (str, bytes)):
        _ingest_sequence_decisions(raw_decisions, decisions_by_symbol)


def resolve_carry_over_status(
    symbol: str,
    decisions_by_symbol: Mapping[str, str],
    vetoed_symbols: Collection[str],
) -> str:
    """Resolves carry-over lifecycle state with explicit decision precedence."""
    sym = str(symbol or "").strip().upper()
    dec = str(decisions_by_symbol.get(sym, "") or "").strip().upper()
    if dec in CARRY_OVER_INVALIDATED_STATES or dec == "EXIT_THESIS_SEVERE":
        return "THESIS_INVALIDATED_EXIT"
    if dec in CARRY_OVER_RETAINED_STATES:
        return dec
    normalized_vetoes = {
        tok for tok in (extract_symbol_token(v) for v in vetoed_symbols) if tok
    }
    return "THESIS_INVALIDATED_EXIT" if sym in normalized_vetoes else "CARRY_OVER_EXIT_ONLY"


def _append_filtered_symbols(
    entries: Iterable[Any],
    excluded: set[str],
    seen: set[str],
    result: list[str],
) -> None:
    for entry in entries:
        sym = extract_symbol_token(entry)
        if sym and sym not in excluded and sym not in seen:
            seen.add(sym)
            result.append(sym)


def _append_invalidated_decisions(
    decisions_by_symbol: Mapping[str, str],
    base_protected: set[str],
    seen: set[str],
    result: list[str],
) -> None:
    for sym, dec in decisions_by_symbol.items():
        if dec in CARRY_OVER_INVALIDATED_STATES and sym not in base_protected and sym not in seen:
            seen.add(sym)
            result.append(sym)


def filter_effective_rollover_vetoes(
    raw_vetoed: Iterable[Any],
    carry_over_decisions: Any = None,
    protected_symbols: Collection[str] = (),
) -> list[str]:
    """Filters rollover vetoes so explicit retained carry-overs are never force-exited."""
    decisions_by_symbol: dict[str, str] = {}
    embedded_vetoes: set[str] = set()
    if carry_over_decisions is not None:
        ingest_carry_over_decisions(
            carry_over_decisions, decisions_by_symbol, embedded_vetoes
        )

    base_protected = {
        tok for tok in (extract_symbol_token(s) for s in protected_symbols) if tok
    }
    retained_carry_over = {
        sym for sym, dec in decisions_by_symbol.items() if dec in CARRY_OVER_RETAINED_STATES
    }
    effective_protected = base_protected | retained_carry_over

    result: list[str] = []
    seen: set[str] = set()
    _append_filtered_symbols(raw_vetoed or (), effective_protected, seen, result)
    _append_filtered_symbols(sorted(embedded_vetoes), effective_protected, seen, result)
    _append_invalidated_decisions(decisions_by_symbol, base_protected, seen, result)
    return result
