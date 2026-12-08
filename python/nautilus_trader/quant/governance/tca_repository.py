"""Transactional repository for aggregating fill history and upserting execution TCA rows."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from quant_kernel.contracts import ExecutionFeePolicy

from nautilus_trader.quant.contracts.execution_seams import StopTcaRecordRequest
from nautilus_trader.quant.governance.order_meta_cache import OrderMetadataSnapshot
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.tca_calculator import ComputedOrderTca
from nautilus_trader.quant.governance.tca_calculator import ExistingTcaRowSnapshot
from nautilus_trader.quant.governance.tca_calculator import OrderExecutionTcaCalculator
from nautilus_trader.quant.governance.tca_calculator import TcaCalculationInput
from nautilus_trader.quant.governance.tca_context import ArrivalTcaContext
from nautilus_trader.quant.governance.tca_context import DecisionTcaContext
from nautilus_trader.quant.governance.tca_context import OrderTcaContextRegistry
from nautilus_trader.quant.governance.tca_context import OrderTcaRecord


_SELECT_FILL_AGG_SQL = """
SELECT
    COALESCE(SUM(last_qty), 0) AS cum_qty,
    COALESCE(SUM(last_qty * last_px), 0) AS cum_notional,
    MIN(ts_event_ns) AS first_fill_ts_ns,
    MAX(ts_event_ns) AS last_fill_ts_ns
FROM order_fills
WHERE client_order_id = %s OR order_id = %s
"""

_SELECT_EXISTING_TCA_SQL = """
SELECT order_type, parent_original_qty, liquidity_role,
       plan_id, item_id,
       decision_bid, decision_ask, decision_mid, decision_spread_bps,
       arrival_ts_ns, arrival_bid, arrival_ask, arrival_price, arrival_touch,
       arrival_spread_bps, quote_quality, quote_age_ms
FROM order_execution_tca
WHERE order_id = %s
"""

_UPSERT_TCA_SQL = """
INSERT INTO order_execution_tca (
    order_id, symbol, side, qty, arrival_price, fill_price, slippage_bps, executed_at,
    root_client_order_id, decision_ref_id, plan_id, item_id,
    venue_id, market, order_type, routing_regime,
    fee_profile_id, liquidity_role, parent_original_qty, slice_seq,
    lot_tier, round_lot_size,
    alpha_decision_ts_ns, decision_ts_ns,
    decision_bid, decision_ask, decision_mid, decision_spread_bps,
    arrival_ts_ns, arrival_bid, arrival_ask, arrival_touch, arrival_spread_bps,
    quote_quality, quote_age_ms,
    delay_drift_bps, half_spread_bps, price_improvement_bps, effective_spread_ratio,
    broker_commission_usd, min_ticket_surcharge_usd, venue_liquidity_fee_usd,
    regulatory_and_clearing_fee_usd, reported_total_fee_usd,
    shadow_benchmark_fee_usd, shadow_fee_profile_id,
    first_fill_ts_ns, last_fill_ts_ns, markout_status
) VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s::uuid, %s::uuid,
    %s, %s, %s, %s,
    %s, %s, %s, %s,
    %s, %s,
    %s, %s,
    %s, %s, %s, %s,
    %s, %s, %s, %s, %s,
    %s, %s,
    %s, %s, %s, %s,
    %s, %s, %s,
    %s, %s,
    %s, %s,
    %s, %s, 'PENDING'
)
ON CONFLICT (order_id) DO UPDATE SET
    qty = EXCLUDED.qty,
    fill_price = EXCLUDED.fill_price,
    slippage_bps = EXCLUDED.slippage_bps,
    executed_at = EXCLUDED.executed_at,
    root_client_order_id = CASE
        WHEN order_execution_tca.root_client_order_id = '' THEN EXCLUDED.root_client_order_id
        ELSE order_execution_tca.root_client_order_id
    END,
    plan_id = COALESCE(order_execution_tca.plan_id, EXCLUDED.plan_id),
    item_id = COALESCE(order_execution_tca.item_id, EXCLUDED.item_id),
    liquidity_role = CASE
        WHEN order_execution_tca.liquidity_role = 'UNKNOWN' THEN EXCLUDED.liquidity_role
        ELSE order_execution_tca.liquidity_role
    END,
    lot_tier = EXCLUDED.lot_tier,
    round_lot_size = EXCLUDED.round_lot_size,
    delay_drift_bps = EXCLUDED.delay_drift_bps,
    half_spread_bps = EXCLUDED.half_spread_bps,
    price_improvement_bps = EXCLUDED.price_improvement_bps,
    effective_spread_ratio = EXCLUDED.effective_spread_ratio,
    broker_commission_usd = EXCLUDED.broker_commission_usd,
    min_ticket_surcharge_usd = EXCLUDED.min_ticket_surcharge_usd,
    venue_liquidity_fee_usd = EXCLUDED.venue_liquidity_fee_usd,
    regulatory_and_clearing_fee_usd = EXCLUDED.regulatory_and_clearing_fee_usd,
    reported_total_fee_usd = EXCLUDED.reported_total_fee_usd,
    shadow_benchmark_fee_usd = EXCLUDED.shadow_benchmark_fee_usd,
    shadow_fee_profile_id = EXCLUDED.shadow_fee_profile_id,
    first_fill_ts_ns = COALESCE(order_execution_tca.first_fill_ts_ns, EXCLUDED.first_fill_ts_ns),
    last_fill_ts_ns = GREATEST(COALESCE(order_execution_tca.last_fill_ts_ns, 0), COALESCE(EXCLUDED.last_fill_ts_ns, 0)),
    markout_status = 'PENDING'
"""


@dataclass(frozen=True, slots=True)
class OrderTcaUpsertRequest:
    """Strongly typed input request for `OrderExecutionTcaRepository.upsert_in_tx`."""

    order_id: str
    client_order_id: str
    meta: OrderMetadataSnapshot
    side: str
    liquidity_side: str
    fill_ts_ns: int
    fallback_cum_qty: Decimal
    fallback_cum_notional: Decimal
    tca_record: OrderTcaRecord | None
    environment: str
    broker: str
    market: str
    quote_stale_ms: int
    primary_fee_policy: ExecutionFeePolicy
    shadow_fee_policy: ExecutionFeePolicy


def _agg_field(agg: Any, key: str, idx: int) -> Any:
    if agg is None:
        return None
    return agg[key] if isinstance(agg, Mapping) else agg[idx]


def _fetch_fill_aggregates(
    cur: Any, request: OrderTcaUpsertRequest
) -> tuple[Decimal, Decimal, int | None, int | None]:
    cur.execute(_SELECT_FILL_AGG_SQL, (request.client_order_id or request.order_id, request.order_id))
    agg = cur.fetchone()
    db_qty = to_decimal(_agg_field(agg, "cum_qty", 0), "0")
    db_notional = to_decimal(_agg_field(agg, "cum_notional", 1), "0")
    if db_qty > Decimal(0) and db_notional > Decimal(0):
        raw_first = _agg_field(agg, "first_fill_ts_ns", 2)
        raw_last = _agg_field(agg, "last_fill_ts_ns", 3)
        first_ts = int(raw_first) if raw_first else (request.fill_ts_ns or None)
        last_ts = int(raw_last) if raw_last else (request.fill_ts_ns or None)
        return db_qty, db_notional, first_ts, last_ts
    fallback_ts = request.fill_ts_ns if request.fill_ts_ns > 0 else None
    return request.fallback_cum_qty, request.fallback_cum_notional, fallback_ts, fallback_ts


def _needs_existing_tca(tca_record: OrderTcaRecord | None) -> bool:
    if tca_record is None or tca_record.decision is None or tca_record.arrival is None:
        return True
    dec, arr = tca_record.decision, tca_record.arrival
    if dec.parent_original_qty is None or dec.parent_original_qty <= Decimal(0):
        return True
    if not dec.plan_id or not dec.plan_item_id:
        return True
    return not (arr.order_type or dec.order_type) or arr.arrival_mid is None


def _fetch_existing_tca(
    cur: Any, order_id: str, tca_record: OrderTcaRecord | None
) -> ExistingTcaRowSnapshot | None:
    if not _needs_existing_tca(tca_record):
        return None
    cur.execute(_SELECT_EXISTING_TCA_SQL, (order_id,))
    return ExistingTcaRowSnapshot.from_row(cur.fetchone())


def _computed_tca_to_params(tca: ComputedOrderTca) -> tuple[Any, ...]:
    return (
        tca.order_id, tca.symbol, tca.side, tca.qty,
        tca.arrival_price, tca.fill_price, tca.slippage_bps, tca.executed_at,
        tca.root_client_order_id, tca.decision_ref_id, tca.plan_id, tca.item_id,
        tca.venue_id, tca.market, tca.order_type, tca.routing_regime,
        tca.fee_profile_id, tca.liquidity_role, tca.parent_original_qty, tca.slice_seq,
        tca.lot_tier, tca.round_lot_size, tca.alpha_decision_ts_ns, tca.decision_ts_ns,
        tca.decision_bid, tca.decision_ask, tca.decision_mid, tca.decision_spread_bps,
        tca.arrival_ts_ns, tca.arrival_bid, tca.arrival_ask, tca.arrival_touch,
        tca.arrival_spread_bps, tca.quote_quality, tca.quote_age_ms, tca.delay_drift_bps,
        tca.half_spread_bps, tca.price_improvement_bps, tca.effective_spread_ratio,
        tca.broker_commission_usd, tca.min_ticket_surcharge_usd, tca.venue_liquidity_fee_usd,
        tca.regulatory_and_clearing_fee_usd, tca.reported_total_fee_usd,
        tca.shadow_benchmark_fee_usd, tca.shadow_fee_profile_id,
        tca.first_fill_ts_ns, tca.last_fill_ts_ns,
    )


class OrderExecutionTcaRepository:
    """Reads `order_fills` / `order_execution_tca` and persists `ComputedOrderTca` inside a transaction."""

    @staticmethod
    def upsert_in_tx(cur: Any, request: OrderTcaUpsertRequest) -> None:
        """Aggregate fills, compute TCA attribution, and upsert `order_execution_tca` in-tx."""
        if not request.order_id:
            return
        cum_qty, cum_notional, first_ts, last_ts = _fetch_fill_aggregates(cur, request)
        if cum_qty <= Decimal(0) or cum_notional <= Decimal(0):
            return
        existing_tca = _fetch_existing_tca(cur, request.order_id, request.tca_record)
        calc_input = TcaCalculationInput(
            order_id=request.order_id,
            client_order_id=request.client_order_id,
            meta=request.meta,
            side=request.side,
            liquidity_side=request.liquidity_side,
            cum_qty=cum_qty,
            cum_notional=cum_notional,
            first_fill_ts_ns=first_ts,
            last_fill_ts_ns=last_ts,
            tca_record=request.tca_record,
            existing_tca=existing_tca,
            environment=request.environment,
            broker=request.broker,
            market=request.market,
            quote_stale_ms=request.quote_stale_ms,
            primary_fee_policy=request.primary_fee_policy,
            shadow_fee_policy=request.shadow_fee_policy,
        )
        computed = OrderExecutionTcaCalculator.compute(calc_input)
        if computed is None:
            return
        cur.execute(_UPSERT_TCA_SQL, _computed_tca_to_params(computed))


def record_stop_tca_context(tca_registry: OrderTcaContextRegistry, request: StopTcaRecordRequest) -> None:
    """Record decision and arrival TCA anchors for a protective stop submission."""
    cid = str(request.client_order_id or "").strip()
    if not cid:
        return
    tca_registry.record_decision(
        cid,
        DecisionTcaContext(
            signal_ts_ns=request.signal_ts_ns if request.signal_ts_ns > 0 else None,
            intent="PROTECTIVE_STOP",
            plan_id=request.plan_id,
            plan_item_id=request.plan_item_id,
            archetype_id=request.archetype_id,
            parent_original_qty=request.qty,
            stop_trigger_price=request.stop_price,
            order_type="STOP_MARKET",
        ),
    )
    tca_registry.record_arrival(
        cid,
        ArrivalTcaContext(order_type="STOP_MARKET", effective_liquidity_role="EFFECTIVE_TAKER"),
    )


@dataclass(frozen=True, slots=True)
class TcaExecutionContext:
    """Immutable TCA execution context binding environment profiles and anchor registry."""

    environment: str
    broker: str
    market: str
    quote_stale_ms: int
    primary_fee_policy: ExecutionFeePolicy
    shadow_fee_policy: ExecutionFeePolicy
    tca_registry: OrderTcaContextRegistry

    def build_upsert_request(
        self, meta: OrderMetadataSnapshot, order_id: str, liquidity_side: str, ts_event_ns: int, fill_summary: Any,
    ) -> OrderTcaUpsertRequest:
        """Build an `OrderTcaUpsertRequest` for a fill event from this execution context."""
        cid = meta.client_order_id
        return OrderTcaUpsertRequest(
            order_id=order_id,
            client_order_id=cid,
            meta=meta,
            side=meta.side,
            liquidity_side=liquidity_side,
            fill_ts_ns=ts_event_ns,
            fallback_cum_qty=fill_summary.cum_qty,
            fallback_cum_notional=fill_summary.cum_notional,
            tca_record=self.tca_registry.get(cid) if cid else None,
            environment=self.environment,
            broker=self.broker,
            market=self.market,
            quote_stale_ms=self.quote_stale_ms,
            primary_fee_policy=self.primary_fee_policy,
            shadow_fee_policy=self.shadow_fee_policy,
        )


__all__ = [
    "OrderExecutionTcaRepository",
    "OrderTcaUpsertRequest",
    "TcaExecutionContext",
    "record_stop_tca_context",
]
