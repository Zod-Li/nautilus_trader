// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! Cache price/stop lookup, reservation sync, and typed `RustPlanGateOrderRequest` assembly.

use std::str::FromStr;

use nautilus_common::cache::Cache;
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::{AggregationSource, OrderSide, OrderStatus, OrderType},
    identifiers::{ClientOrderId, InstrumentId},
    orders::{Order, OrderAny},
};
use rust_decimal::Decimal;

use crate::{
    engine::RustPlanGateEngine,
    exit_intent::{
        format_order_side, get_param_str, has_exit_intent, is_active_entry_order,
        is_effective_take_profit, is_mutually_oco_or_ouo_linked, is_opposite_to_plan_side,
        is_oto_child_of, is_stop_order_type, normalize_symbol, open_opposite_pos_qty,
        resolve_order_account_id, same_instrument_or_symbol,
    },
    models::{
        DEFAULT_MAX_QUOTE_AGE_NS, ReduceOnlyVerificationContext, RustOrderIntentMode,
        RustPlanGateOrderRequest, RustPlanItemEnvelope, RustStopFloorPolicy,
    },
};

fn parse_param_decimal(order: &OrderAny, keys: &[&str]) -> Option<Decimal> {
    let params = order.exec_algorithm_params()?;
    keys.iter()
        .filter_map(|key| get_param_str(params, key))
        .find_map(|raw| Decimal::from_str(raw.trim()).ok())
}

fn format_order_type(order_type: OrderType) -> String {
    match order_type {
        OrderType::Market => "MARKET".to_string(),
        OrderType::MarketToLimit => "MARKET_TO_LIMIT".to_string(),
        OrderType::Limit => "LIMIT".to_string(),
        OrderType::StopMarket => "STOP_MARKET".to_string(),
        OrderType::StopLimit => "STOP_LIMIT".to_string(),
        OrderType::MarketIfTouched => "MARKET_IF_TOUCHED".to_string(),
        OrderType::LimitIfTouched => "LIMIT_IF_TOUCHED".to_string(),
        OrderType::TrailingStopMarket => "TRAILING_STOP_MARKET".to_string(),
        OrderType::TrailingStopLimit => "TRAILING_STOP_LIMIT".to_string(),
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct GateRequestBuildContext<'a> {
    pub order: &'a OrderAny,
    pub cache: &'a Cache,
    pub ts_now: UnixNanos,
    pub sibling_stop_price: Option<Decimal>,
    pub exclude_cids: &'a [ClientOrderId],
    pub batch_orders: &'a [OrderAny],
    pub plan_item: Option<&'a RustPlanItemEnvelope>,
    pub is_verified_exit: bool,
}

fn resolve_quote_max_age_ns(
    order: &OrderAny,
    plan_item: Option<&RustPlanItemEnvelope>,
) -> u64 {
    if let Some(secs) = parse_param_decimal(order, &["quote_stale_secs"])
        && secs > Decimal::ZERO
    {
        let nanos_dec = (secs * Decimal::from(1_000_000_000_u64)).trunc();
        if let Ok(nanos) = nanos_dec.to_string().parse::<u64>()
            && nanos > 0
        {
            return nanos;
        }
    }
    plan_item.map(|p| p.quote_stale_ns).filter(|&ns| ns > 0).unwrap_or(DEFAULT_MAX_QUOTE_AGE_NS)
}

pub(crate) fn resolve_eval_timestamp(order: &OrderAny, ts_now: UnixNanos) -> (i64, String) {
    let effective = if ts_now.as_u64() > 0 {
        ts_now
    } else if let Some(raw) = order
        .exec_algorithm_params()
        .and_then(|p| get_param_str(p, "evaluation_ts_ns"))
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
    {
        UnixNanos::from(raw)
    } else {
        UnixNanos::default()
    };
    let ts_i64 = i64::try_from(effective.as_u64()).unwrap_or(i64::MAX);
    (ts_i64, effective.to_rfc3339())
}

fn latest_bar_close(cache: &Cache, instrument_id: &InstrumentId) -> Option<(UnixNanos, Decimal)> {
    let mut best: Option<(UnixNanos, Decimal)> = None;
    for source in [AggregationSource::External, AggregationSource::Internal] {
        for bar_type in cache.bar_types(Some(instrument_id), None, source) {
            let Some(bar) = cache.bar(bar_type) else {
                continue;
            };
            let close = bar.close.as_decimal();
            let bar_ts = if bar.ts_event.as_u64() > 0 { bar.ts_event } else { bar.ts_init };
            if close > Decimal::ZERO && best.is_none_or(|(best_ts, _)| bar_ts >= best_ts) {
                best = Some((bar_ts, close));
            }
        }
    }
    best
}

fn extract_fresh_quote_mid(
    cache: &Cache,
    inst_id: &InstrumentId,
    now_u64: u64,
    max_quote_age_ns: u64,
) -> Option<(UnixNanos, u8, Decimal)> {
    let q = cache.quote(inst_id)?;
    let bid = q.bid_price.as_decimal();
    let ask = q.ask_price.as_decimal();
    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask {
        return None;
    }
    let ev_ts = if q.ts_event.as_u64() > 0 { q.ts_event } else { q.ts_init };
    if now_u64 > 0 && ev_ts.as_u64() > 0 && now_u64.saturating_sub(ev_ts.as_u64()) > max_quote_age_ns {
        return None;
    }
    let mid = (bid + ask) / Decimal::TWO;
    (mid > Decimal::ZERO).then_some((ev_ts, 2_u8, mid))
}

fn extract_fresh_trade_px(
    cache: &Cache,
    inst_id: &InstrumentId,
    now_u64: u64,
    max_quote_age_ns: u64,
) -> Option<(UnixNanos, u8, Decimal)> {
    let t = cache.trade(inst_id)?;
    let px = t.price.as_decimal();
    if px <= Decimal::ZERO {
        return None;
    }
    let ev_ts = if t.ts_event.as_u64() > 0 { t.ts_event } else { t.ts_init };
    if now_u64 > 0 && ev_ts.as_u64() > 0 && now_u64.saturating_sub(ev_ts.as_u64()) > max_quote_age_ns {
        return None;
    }
    Some((ev_ts, 1_u8, px))
}

pub(crate) fn resolve_reference_price(
    order: &OrderAny,
    cache: &Cache,
    ts_now: UnixNanos,
    plan_item: Option<&RustPlanItemEnvelope>,
) -> Option<Decimal> {
    let inst_id = order.instrument_id();
    let max_age = resolve_quote_max_age_ns(order, plan_item);
    let now_u64 = ts_now.as_u64();
    [
        extract_fresh_quote_mid(cache, &inst_id, now_u64, max_age),
        extract_fresh_trade_px(cache, &inst_id, now_u64, max_age),
        latest_bar_close(cache, &inst_id).map(|(ts, px)| (ts, 0_u8, px)),
    ]
    .into_iter()
    .flatten()
    .max_by_key(|&(ts, priority, _)| (ts, priority))
    .map(|(_, _, px)| px)
    .or_else(|| parse_param_decimal(order, &["reference_price"]).filter(|d| *d > Decimal::ZERO))
}

pub(crate) fn resolve_atr(order: &OrderAny, plan_item: Option<&RustPlanItemEnvelope>) -> Option<Decimal> {
    parse_param_decimal(order, &["atr"])
        .filter(|d| *d > Decimal::ZERO)
        .or_else(|| plan_item.and_then(|item| item.daily_atr_14).filter(|d| *d > Decimal::ZERO))
}

fn merge_worst_stop(entry_side: OrderSide, current: Option<Decimal>, candidate: Option<Decimal>) -> Option<Decimal> {
    match (current, candidate) {
        (Some(cur), Some(cand)) => Some(match entry_side {
            OrderSide::Buy => cur.min(cand),
            OrderSide::Sell => cur.max(cand),
        }),
        (Some(cur), None) => Some(cur),
        (None, Some(cand)) => Some(cand),
        (None, None) => None,
    }
}

fn eligible_stop_trigger_price(
    candidate: &OrderAny,
    entry_inst: &InstrumentId,
    entry_side: OrderSide,
) -> Option<Decimal> {
    if !same_instrument_or_symbol(&candidate.instrument_id(), entry_inst)
        || candidate.order_side() == entry_side
        || is_effective_take_profit(candidate)
        || !has_exit_intent(candidate)
        || !is_stop_order_type(candidate.order_type())
    {
        return None;
    }
    candidate.trigger_price().map(|p| p.as_decimal())
}

fn linked_stop_price(order: &OrderAny, cache: &Cache) -> Option<Decimal> {
    let linked = order.linked_order_ids()?;
    let order_inst = order.instrument_id();
    let order_side = order.order_side();
    let mut worst: Option<Decimal> = None;
    for cid in linked {
        if let Some(linked_order) = cache.order(cid) {
            let trigger_px = eligible_stop_trigger_price(&linked_order, &order_inst, order_side);
            worst = merge_worst_stop(order_side, worst, trigger_px);
        }
    }
    worst
}

fn is_claimed_by_other_entry(candidate: &OrderAny, entry_cid: ClientOrderId, orders: &[OrderAny]) -> bool {
    let cand_cid = candidate.client_order_id();
    let cand_inst = candidate.instrument_id();
    let cand_side = candidate.order_side();
    orders.iter().any(|other| {
        other.client_order_id() != entry_cid
            && !has_exit_intent(other)
            && same_instrument_or_symbol(&other.instrument_id(), &cand_inst)
            && other.order_side() != cand_side
            && other.linked_order_ids().is_some_and(|ids| ids.contains(&cand_cid))
    })
}

fn is_known_entry_order(cid: ClientOrderId, candidate: &OrderAny, orders: &[OrderAny]) -> bool {
    let cand_inst = candidate.instrument_id();
    let cand_side = candidate.order_side();
    orders.iter().any(|o| {
        o.client_order_id() == cid
            && !has_exit_intent(o)
            && same_instrument_or_symbol(&o.instrument_id(), &cand_inst)
            && o.order_side() != cand_side
    })
}

enum SiblingStopBucket {
    Parented(Decimal),
    Unowned(Decimal),
}

fn classify_sibling_stop_candidate(
    entry_order: &OrderAny,
    candidate: &OrderAny,
    orders: &[OrderAny],
) -> Option<SiblingStopBucket> {
    let entry_cid = entry_order.client_order_id();
    if candidate.client_order_id() == entry_cid {
        return None;
    }
    let trigger_px =
        eligible_stop_trigger_price(candidate, &entry_order.instrument_id(), entry_order.order_side())?;
    if let Some(parent_cid) = candidate.parent_order_id() {
        if parent_cid == entry_cid {
            return Some(SiblingStopBucket::Parented(trigger_px));
        }
        if is_known_entry_order(parent_cid, candidate, orders) {
            return None;
        }
    }
    (!is_claimed_by_other_entry(candidate, entry_cid, orders))
        .then_some(SiblingStopBucket::Unowned(trigger_px))
}

pub(crate) fn find_sibling_stop_price(entry_order: &OrderAny, orders: &[OrderAny]) -> Option<Decimal> {
    let entry_side = entry_order.order_side();
    let mut parented_worst: Option<Decimal> = None;
    let mut unowned_worst: Option<Decimal> = None;
    for candidate in orders {
        match classify_sibling_stop_candidate(entry_order, candidate, orders) {
            Some(SiblingStopBucket::Parented(px)) => parented_worst = merge_worst_stop(entry_side, parented_worst, Some(px)),
            Some(SiblingStopBucket::Unowned(px)) => unowned_worst = merge_worst_stop(entry_side, unowned_worst, Some(px)),
            None => {}
        }
    }
    merge_worst_stop(entry_side, parented_worst, unowned_worst)
}

pub(crate) fn resolve_stop_loss_price(
    order: &OrderAny,
    cache: &Cache,
    sibling_stop_price: Option<Decimal>,
) -> Option<Decimal> {
    let order_side = order.order_side();
    let param_stop = parse_param_decimal(order, &["stop_loss_price", "initial_stop_price", "stop_price"]);
    let linked_stop = linked_stop_price(order, cache);
    let worst = merge_worst_stop(order_side, param_stop, linked_stop);
    merge_worst_stop(order_side, worst, sibling_stop_price)
}

fn is_matching_plan_item_entry(existing: &OrderAny, plan_item: Option<&RustPlanItemEnvelope>) -> bool {
    if existing.is_reduce_only()
        || (has_exit_intent(existing) && is_opposite_to_plan_side(plan_item, existing.order_side()))
    {
        return false;
    }
    if let (Some(item), Some(params)) = (plan_item, existing.exec_algorithm_params()) {
        let same_item = get_param_str(params, "item_id").is_none_or(|id| id == item.item_id);
        let same_plan = get_param_str(params, "plan_id").is_none_or(|pid| pid == item.plan_id);
        return same_item && same_plan;
    }
    true
}

pub(crate) fn compute_cache_entry_qty(
    order: &OrderAny,
    cache: &Cache,
    exclude_cids: &[ClientOrderId],
    plan_item: Option<&RustPlanItemEnvelope>,
) -> (Decimal, Decimal) {
    let mut open_qty = Decimal::ZERO;
    let mut filled_qty = Decimal::ZERO;
    let inst_id = order.instrument_id();
    let side = order.order_side();

    for existing in cache.orders(None, Some(&inst_id), None, None, Some(side)) {
        if exclude_cids.contains(&existing.client_order_id()) || !is_matching_plan_item_entry(&existing, plan_item) {
            continue;
        }
        let is_active = is_active_entry_order(&existing);
        if is_active || existing.filled_qty().as_decimal() > Decimal::ZERO {
            filled_qty += existing.filled_qty().as_decimal();
            if is_active {
                open_qty += existing.leaves_qty().as_decimal();
            }
        }
    }
    (open_qty, filled_qty)
}

fn reconcile_single_cache_order(
    engine: &RustPlanGateEngine,
    symbol: &str,
    cid_str: &str,
    admitted_qty: Decimal,
    cache: &Cache,
) {
    let Some(order) = cache.order(&ClientOrderId::from(cid_str)) else {
        return;
    };
    let status = order.status();
    if matches!(
        status,
        OrderStatus::PendingUpdate
            | OrderStatus::Initialized
            | OrderStatus::Submitted
            | OrderStatus::Emulated
            | OrderStatus::Released
    ) {
        return;
    }
    let filled_qty = order.filled_qty().as_decimal();
    let order_qty = order.quantity().as_decimal();
    if matches!(status, OrderStatus::Canceled | OrderStatus::Expired | OrderStatus::Rejected | OrderStatus::Denied) {
        engine.reconcile_terminal_order(cid_str, symbol, filled_qty.min(order_qty).max(Decimal::ZERO));
    } else if status == OrderStatus::Filled {
        if filled_qty > Decimal::ZERO && filled_qty < admitted_qty {
            engine.reconcile_order_updated(cid_str, symbol, filled_qty);
        }
    } else if order_qty < admitted_qty {
        engine.reconcile_order_updated(cid_str, symbol, order_qty);
    }
}

pub(crate) fn reconcile_cache_reservations(engine: &RustPlanGateEngine, symbol: &str, cache: &Cache) {
    for (cid_str, admitted_qty) in engine.admitted_reservations_for_symbol(symbol) {
        reconcile_single_cache_order(engine, symbol, &cid_str, admitted_qty, cache);
    }
}

fn oto_parent_entry_qty(order: &OrderAny, cache: &Cache, batch_orders: &[OrderAny]) -> Decimal {
    let Some(parent_cid) = order.parent_order_id() else {
        return Decimal::ZERO;
    };
    if let Some(parent) = batch_orders.iter().find(|o| o.client_order_id() == parent_cid) {
        return if is_oto_child_of(order, parent)
            && !has_exit_intent(parent)
            && same_instrument_or_symbol(&parent.instrument_id(), &order.instrument_id())
            && parent.order_side() != order.order_side()
        {
            parent.quantity().as_decimal()
        } else {
            Decimal::ZERO
        };
    }
    cache
        .order(&parent_cid)
        .filter(|parent| {
            is_oto_child_of(order, parent)
                && !has_exit_intent(parent)
                && same_instrument_or_symbol(&parent.instrument_id(), &order.instrument_id())
                && parent.order_side() != order.order_side()
                && !parent.is_closed()
        })
        .map_or(Decimal::ZERO, |parent| parent.leaves_qty().as_decimal().max(Decimal::ZERO))
}

fn clique_reserved_qty(orders: &[OrderAny]) -> Decimal {
    let mut cliques: Vec<(Vec<&OrderAny>, Decimal)> = Vec::new();
    for existing in orders {
        let leaves = existing.leaves_qty().as_decimal().max(Decimal::ZERO);
        if let Some((members, max_q)) = cliques
            .iter_mut()
            .find(|(members, _)| members.iter().all(|m| is_mutually_oco_or_ouo_linked(existing, m)))
        {
            members.push(existing);
            *max_q = (*max_q).max(leaves);
        } else {
            cliques.push((vec![existing], leaves));
        }
    }
    cliques.into_iter().map(|(_, max_q)| max_q).sum()
}

fn collect_reserved_same_side_orders(ctx: &GateRequestBuildContext<'_>) -> Vec<OrderAny> {
    let order = ctx.order;
    let inst_id = order.instrument_id();
    let acc_id = resolve_order_account_id(ctx.cache, order);
    let mut reserved: Vec<OrderAny> = Vec::new();
    let candidates = ctx
        .cache
        .orders_open(None, Some(&inst_id), None, acc_id.as_ref(), Some(order.order_side()))
        .into_iter()
        .chain(ctx.cache.orders_inflight(None, Some(&inst_id), None, acc_id.as_ref(), Some(order.order_side())));
    for existing in candidates {
        let skip = existing.client_order_id() == order.client_order_id()
            || ctx.exclude_cids.contains(&existing.client_order_id())
            || is_mutually_oco_or_ouo_linked(order, &existing)
            || reserved.iter().any(|r| r.client_order_id() == existing.client_order_id());
        if !skip {
            reserved.push((*existing).clone());
        }
    }
    reserved
}

fn resolve_batch_exclusion_group(ctx: &GateRequestBuildContext<'_>) -> Option<String> {
    let order = ctx.order;
    let mut same_scope: Vec<&OrderAny> = ctx
        .batch_orders
        .iter()
        .filter(|b| b.instrument_id() == order.instrument_id() && b.order_side() == order.order_side())
        .collect();
    same_scope.sort_by_key(|o| o.client_order_id());
    let mut cliques: Vec<Vec<&OrderAny>> = Vec::new();
    for candidate in same_scope {
        if let Some(members) = cliques.iter_mut().find(|members| {
            members.iter().all(|m| {
                m.client_order_id() == candidate.client_order_id()
                    || is_mutually_oco_or_ouo_linked(candidate, m)
            })
        }) {
            members.push(candidate);
        } else {
            cliques.push(vec![candidate]);
        }
    }
    let my_clique = cliques
        .into_iter()
        .find(|members| members.iter().any(|m| m.client_order_id() == order.client_order_id()))?;
    if my_clique.len() < 2 {
        return None;
    }
    let cids: Vec<String> = my_clique.into_iter().map(|m| m.client_order_id().to_string()).collect();
    Some(cids.join("\0"))
}

fn build_reduce_only_ctx(ctx: &GateRequestBuildContext<'_>) -> Option<ReduceOnlyVerificationContext> {
    let order = ctx.order;
    if !order.is_reduce_only() && !ctx.is_verified_exit {
        return None;
    }
    let inst_id = order.instrument_id();
    let acc_id = resolve_order_account_id(ctx.cache, order);
    let open_pos = open_opposite_pos_qty(ctx.cache, &inst_id, order.order_side(), acc_id.as_ref());
    let oto_qty = oto_parent_entry_qty(order, ctx.cache, ctx.batch_orders);
    let reserved_same_side_qty = clique_reserved_qty(&collect_reserved_same_side_orders(ctx));
    let batch_exclusion_group = resolve_batch_exclusion_group(ctx);
    Some(ReduceOnlyVerificationContext {
        open_position_qty: open_pos + oto_qty,
        reserved_same_side_qty,
        batch_exclusion_group,
    })
}

pub(crate) fn build_gate_request(ctx: &GateRequestBuildContext<'_>) -> Result<RustPlanGateOrderRequest, String> {
    let order = ctx.order;
    let norm_sym = normalize_symbol(&order.instrument_id());
    let (evaluation_ts_ns, evaluation_ts_iso) = resolve_eval_timestamp(order, ctx.ts_now);
    let reference_price = resolve_reference_price(order, ctx.cache, ctx.ts_now, ctx.plan_item);
    let atr = resolve_atr(order, ctx.plan_item);
    let stop_loss_price = if ctx.is_verified_exit {
        None
    } else {
        resolve_stop_loss_price(order, ctx.cache, ctx.sibling_stop_price)
    };
    let (cache_open_entry_qty, cache_filled_entry_qty) = if ctx.is_verified_exit {
        (Decimal::ZERO, Decimal::ZERO)
    } else {
        compute_cache_entry_qty(order, ctx.cache, ctx.exclude_cids, ctx.plan_item)
    };
    // PreTradeRiskGate cannot rewrite a MarketOrder into a LimitOrder; uncollared MARKET entries must fail closed.
    let intent_mode = RustOrderIntentMode::from_flags(order.is_reduce_only(), ctx.is_verified_exit, false)?;
    let reduce_only_ctx = build_reduce_only_ctx(ctx);

    Ok(RustPlanGateOrderRequest {
        client_order_id: order.client_order_id().to_string(),
        strategy_id: order.strategy_id().to_string(),
        instrument_id: order.instrument_id().to_string(),
        symbol: norm_sym,
        venue: order.venue().to_string(),
        order_side: format_order_side(order.order_side()),
        order_type: format_order_type(order.order_type()),
        quantity: order.quantity().as_decimal(),
        intent_mode,
        evaluation_ts_ns,
        evaluation_ts_iso,
        limit_price: order.price().map(|p| p.as_decimal()),
        reference_price,
        atr,
        cache_open_entry_qty,
        cache_filled_entry_qty,
        stop_loss_price,
        stop_floor_policy: RustStopFloorPolicy::StrictPlanInitialStop,
        reduce_only_ctx,
    })
}
