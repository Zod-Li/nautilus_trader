"""Offline multi-cycle envelope re-anchor adapter isolating `InProcessPlanGate` (`W2-09`)."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal
from typing import Sequence
from uuid import UUID
from uuid import uuid5

from nautilus_trader.quant.backtest.requests import MultiCycleReanchorMode
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.governance.plan_gate_backend import InProcessPlanGate
from nautilus_trader.quant.governance.plan_gate_backend import PlanGateConfig
from nautilus_trader.quant.governance.plan_gate_backend import PlanGateDecision
from nautilus_trader.quant.governance.plan_gate_backend import PlanGateOrderRequest
from nautilus_trader.quant.governance.plan_gate_backend import ReentryPolicy
from nautilus_trader.quant.nodes.alpha_swing_events import is_single_entry_window


def resolve_reanchor_mode(
    mode: MultiCycleReanchorMode,
    primary_item: PlanItemContract,
) -> MultiCycleReanchorMode:
    """Resolve `AUTO_FROM_CONTRACT` against `is_single_entry_window(primary_item)`."""
    if mode is not MultiCycleReanchorMode.AUTO_FROM_CONTRACT:
        return mode
    return (
        MultiCycleReanchorMode.SINGLE_CYCLE_STRICT
        if is_single_entry_window(primary_item)
        else MultiCycleReanchorMode.MULTI_CYCLE_REANCHOR
    )


def _reanchor_stop_and_take_profit(
    orig_env: PlanRiskEnvelope,
    orig_ref_px: Decimal,
    entry_ref: Decimal,
    new_max_budget: Decimal,
    req: PlanGateOrderRequest,
) -> tuple[Decimal, Decimal | None]:
    eff_stop_dist = max(Decimal("0.01"), abs(orig_ref_px - orig_env.initial_stop_price))
    if req.atr is not None and req.atr > Decimal(0):
        eff_stop_dist = max(eff_stop_dist, new_max_budget / max(Decimal(1), req.quantity))
    is_long = orig_env.side == PlanSide.LONG
    raw_stop = (entry_ref - eff_stop_dist) if is_long else (entry_ref + eff_stop_dist)
    new_stop = max(Decimal("0.01") if is_long else Decimal("0.02"), raw_stop.quantize(Decimal("0.01")))
    if orig_env.take_profit_price is None:
        return new_stop, None
    orig_tp_dist = max(Decimal("0.01"), abs(orig_env.take_profit_price - orig_ref_px))
    if is_long:
        return new_stop, max(new_stop + Decimal("0.01"), (entry_ref + orig_tp_dist).quantize(Decimal("0.01")))
    return new_stop, max(
        Decimal("0.01"),
        min(new_stop - Decimal("0.01"), (entry_ref - orig_tp_dist).quantize(Decimal("0.01"))),
    )


def _compute_reanchored_item(
    cur_item: PlanItemContract,
    orig_item: PlanItemContract,
    req: PlanGateOrderRequest,
) -> PlanItemContract | None:
    entry_ref = req.reference_price or req.limit_price or Decimal(0)
    env = orig_item.risk_envelope
    if entry_ref <= Decimal(0) or env.target_qty <= Decimal(0):
        return None
    orig_ref_px = env.target_notional_usd / env.target_qty
    cur_env = cur_item.risk_envelope
    cur_ref_px = cur_env.target_notional_usd / cur_env.target_qty if cur_env.target_qty > Decimal(0) else orig_ref_px
    if abs(entry_ref - orig_ref_px) <= Decimal("0.01") and abs(entry_ref - cur_ref_px) <= Decimal("0.01"):
        return None
    new_notional = max(Decimal("0.01"), (entry_ref * env.target_qty).quantize(Decimal("0.01")))
    new_max_budget = max(Decimal("0.01"), min(env.max_risk_budget_usd, new_notional))
    new_stop, new_tp = _reanchor_stop_and_take_profit(env, orig_ref_px, entry_ref, new_max_budget, req)
    return replace(
        cur_item,
        filled_qty=Decimal(0),
        risk_envelope=replace(
            cur_env,
            initial_stop_price=new_stop,
            take_profit_price=new_tp,
            target_notional_usd=new_notional,
            max_risk_budget_usd=new_max_budget,
        ),
    )


class BacktestMultiCycleReanchorAdapter:
    """Offline-only wrapper isolating multi-day envelope re-anchoring from `InProcessPlanGate`."""

    def __init__(self, gate: InProcessPlanGate) -> None:
        self._gate = gate
        self._baseline_by_symbol: dict[str, PlanItemContract] = dict(gate.plan_items_snapshot())
        self._cycle_counts: dict[str, int] = {}

    @property
    def gate(self) -> InProcessPlanGate:
        """Return the wrapped single-cycle `InProcessPlanGate`."""
        return self._gate

    def as_pre_trade_risk_gate(self) -> object:
        """Expose underlying Rust `PreTradeRiskGate` handle to `BacktestEngine`."""
        return self._gate.as_pre_trade_risk_gate()

    def on_entry_request(self, request: PlanGateOrderRequest) -> None:
        """Re-anchor flat backtest envelope around current entry ref price while preserving `max_risk_budget_usd`."""
        if request.is_reduce_only or request.is_exit_intent or request.cache_open_entry_qty != Decimal(0):
            return
        norm_sym = str(request.symbol or "").strip().upper()
        cur_item = self._gate.get_plan_item(norm_sym)
        if not norm_sym or cur_item is None or self._gate.reserved_qty(norm_sym) != Decimal(0):
            return
        orig_item = self._baseline_by_symbol.setdefault(norm_sym, cur_item)
        if (reanchored := _compute_reanchored_item(cur_item, orig_item, request)) is not None:
            self._gate.upsert_runtime_plan_item(reanchored, reserved_qty=Decimal(0), preserve_higher_reservation=False)

    def evaluate_and_reserve(self, request: PlanGateOrderRequest) -> PlanGateDecision:
        """Re-anchor flat cycle when eligible, then delegate risk reservation to `InProcessPlanGate`."""
        self.on_entry_request(request)
        return self._gate.evaluate_and_reserve(request)

    def release_closed_cycle(self, symbol: str, *, item_id: UUID | str | None = None) -> None:
        """Reset reservation and rotate deterministic `uuid5` cycle `item_id` after flat exit."""
        raw_sym = str(symbol or "").strip()
        norm_sym = raw_sym.split(".", 1)[0].strip().upper()
        item = self._gate.get_plan_item(norm_sym)
        if item is None and item_id is not None:
            for cand_sym, cand_item in self._gate.plan_items_snapshot().items():
                if str(cand_item.item_id) == str(item_id):
                    norm_sym, item = cand_sym, cand_item
                    break
        if item is None:
            return
        cur_res = self._gate.reserved_qty(norm_sym)
        if cur_res > Decimal(0):
            self._gate.rust_engine.release_reservation(norm_sym, str(cur_res))
            self._gate.flush_rust_mutations(64)
        orig_baseline = self._baseline_by_symbol.get(norm_sym, item)
        cycle_idx = self._cycle_counts.get(norm_sym, 0) + 1
        self._cycle_counts[norm_sym] = cycle_idx
        next_item_id = uuid5(orig_baseline.item_id, f"reentry-cycle-{cycle_idx}")
        reverted_status = "ARMED" if str(item.status) == "TRIGGERED" else item.status
        reset_item = replace(item, item_id=next_item_id, filled_qty=Decimal(0), status=reverted_status)
        self._gate.upsert_runtime_plan_item(reset_item, reserved_qty=Decimal(0), preserve_higher_reservation=False)
        self._baseline_by_symbol[norm_sym] = replace(
            orig_baseline, item_id=next_item_id, filled_qty=Decimal(0), status=reverted_status
        )
        self._gate.flush_rust_mutations(64)

    def release_closed_position_capacity(
        self,
        symbol: UUID | str = "",
        *,
        item_id: UUID | str | None = None,
    ) -> None:
        """Adapter hook invoked by `PostgresTelemetryActor` on `POSITION_CLOSED`."""
        self.release_closed_cycle(str(symbol), item_id=item_id)

    def __getattr__(self, name: str) -> object:
        return getattr(self._gate, name)


def build_backtest_plan_gate(
    effective_date: date,
    items: Sequence[PlanItemContract],
    reanchor_mode: MultiCycleReanchorMode,
    primary_item: PlanItemContract,
) -> InProcessPlanGate | BacktestMultiCycleReanchorAdapter:
    """Create strict single-cycle `InProcessPlanGate` and wrap for multi-cycle backtest when selected."""
    gate = InProcessPlanGate(
        PlanGateConfig(
            trading_date=effective_date,
            plan_items=tuple(items),
            reentry_policy=ReentryPolicy.SINGLE_CYCLE,
        )
    )
    resolved = resolve_reanchor_mode(reanchor_mode, primary_item)
    if resolved is MultiCycleReanchorMode.MULTI_CYCLE_REANCHOR:
        return BacktestMultiCycleReanchorAdapter(gate)
    return gate
