// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! Reduce-only exit modification, monotonic stop ratchet, and entry modification batch checks.

use ahash::AHashMap;
use nautilus_common::{cache::Cache, messages::execution::ModifyOrder};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    identifiers::ClientOrderId,
    orders::{Order, OrderAny},
};
use rust_decimal::Decimal;

use crate::{
    engine::RustPlanGateEngine,
    exit_intent::{
        BatchSiblingScope, active_opposite_linked_entry_leaves_qty, check_active_oto_child_cap,
        expected_plan_entry_side, format_order_side, has_active_opposite_linked_entry,
        has_exit_intent, has_open_unlinked_exit, has_post_batch_unlinked_exit,
        is_active_exit_order, is_effective_take_profit, is_prefill_oto_child, is_safe_exit_active,
        is_stop_order_type, is_verified_exit_for_modify, normalize_symbol, open_opposite_pos_qty,
        open_unlinked_exit_qty_with_oto_spillover,
    },
    gate_request_builder::{
        compute_cache_entry_qty, resolve_atr, resolve_eval_timestamp, resolve_reference_price,
        resolve_stop_loss_price,
    },
    models::{EntryModifyRequest, ModifyMarketContext, ModifyOrderDeltas, RustPlanItemEnvelope},
};

struct ExitBatchCtx<'a> {
    exclude_cids: &'a [ClientOrderId],
    post_batch: &'a [(&'a OrderAny, Decimal)],
}

#[derive(Clone, Copy)]
struct StopCmpSpec {
    side_lbl: &'static str,
    cmp_sym: &'static str,
    cmp_verb: &'static str,
    lim_cmp: &'static str,
    is_looser: fn(Decimal, Decimal) -> bool,
}

#[derive(Default)]
struct BatchExitModifyState {
    effective_qty_by_cid: AHashMap<ClientOrderId, Decimal>,
    active_orders_by_cid: Vec<(ClientOrderId, OrderAny)>,
}

#[derive(Default)]
struct BatchEntryModifyState {
    latest_by_cid: AHashMap<ClientOrderId, (String, OrderAny, Decimal)>,
}

pub(crate) struct EntryModifyInput<'a> {
    pub modify: &'a ModifyOrder,
    pub order: &'a OrderAny,
    pub current_qty: Decimal,
    pub ts_now: UnixNanos,
    pub plan_item: Option<&'a RustPlanItemEnvelope>,
}

fn check_closed_reduce_only_position(
    modify: &ModifyOrder,
    order: &OrderAny,
    cache: &Cache,
    new_qty: Decimal,
) -> Result<(), String> {
    if new_qty > order.quantity().as_decimal() {
        return Err(format!(
            "REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: new_qty ({new_qty}) > order_qty ({})",
            order.quantity()
        ));
    }
    if modify.quantity.is_some() {
        let inst_id = order.instrument_id();
        let order_closed = order
            .position_id()
            .as_ref()
            .or_else(|| cache.position_id(&order.client_order_id()))
            .is_some_and(|pos_id| cache.is_position_closed(pos_id));
        if order_closed
            || (!has_active_opposite_linked_entry(order, cache)
                && !cache.positions_closed_refs(None, Some(&inst_id), None, None, None).is_empty())
        {
            return Err("REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: position already closed".to_string());
        }
    }
    Ok(())
}

fn check_open_pos_or_linked_modify_cap(
    order: &OrderAny,
    cache: &Cache,
    open_pos_qty: Decimal,
    prefill_oto: bool,
    new_leaves: Decimal,
) -> Result<(), String> {
    if open_pos_qty > Decimal::ZERO {
        let linked = if prefill_oto { active_opposite_linked_entry_leaves_qty(order, cache, &[]) } else { Decimal::ZERO };
        let capacity = open_pos_qty + linked;
        if new_leaves > capacity {
            let label = if linked > Decimal::ZERO { "total_opp_capacity" } else { "open_pos_qty" };
            return Err(format!("REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: new_leaves ({new_leaves}) > {label} ({capacity})"));
        }
        return Ok(());
    }
    let linked = active_opposite_linked_entry_leaves_qty(order, cache, &[]);
    if linked <= Decimal::ZERO {
        return Err("REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: no open position or active linked entry".to_string());
    }
    if new_leaves > linked {
        return Err(format!(
            "REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: new_leaves ({new_leaves}) > linked_entry_leaves_qty ({linked})"
        ));
    }
    Ok(())
}

fn check_reduce_only_modify_qty(
    modify: &ModifyOrder,
    order: &OrderAny,
    cache: &Cache,
) -> Result<(), String> {
    let new_qty = modify.quantity.map_or_else(|| order.quantity().as_decimal(), |q| q.as_decimal());
    if new_qty <= Decimal::ZERO {
        return Err(format!("INVALID_QUANTITY: reduce-only modify quantity must be > 0, got {new_qty}"));
    }
    let prefill_oto = is_prefill_oto_child(order, cache, &[]);
    if prefill_oto && new_qty > order.quantity().as_decimal() {
        return Err(format!(
            "REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: new_qty ({new_qty}) > order_qty ({})",
            order.quantity()
        ));
    }
    let open_pos_qty = open_opposite_pos_qty(cache, &order.instrument_id(), order.order_side());
    if order.is_reduce_only() && open_pos_qty <= Decimal::ZERO {
        return check_closed_reduce_only_position(modify, order, cache, new_qty);
    }
    let new_leaves = (new_qty - order.filled_qty().as_decimal()).max(Decimal::ZERO);
    check_open_pos_or_linked_modify_cap(order, cache, open_pos_qty, prefill_oto, new_leaves)
}

fn check_stop_trigger_monotonicity(
    modify: &ModifyOrder,
    current_stop: Option<Decimal>,
    plan_item: Option<&RustPlanItemEnvelope>,
    safe_exit: bool,
    spec: StopCmpSpec,
) -> Result<(), String> {
    let Some(new_stop) = modify.trigger_price.map(|p| p.as_decimal()) else {
        return Ok(());
    };
    if new_stop <= Decimal::ZERO {
        return Err(format!("INVALID_STOP_LOSS_PRICE: trigger_price ({new_stop}) must be > 0"));
    }
    if let Some(cur) = current_stop
        && (spec.is_looser)(new_stop, cur)
    {
        return Err(format!(
            "STOP_LOSS_LOOSENING_PROHIBITED: {} stop modify {new_stop} {} current {cur}",
            spec.side_lbl, spec.cmp_sym
        ));
    }
    if !safe_exit
        && let Some(item) = plan_item
        && item.initial_stop_price > Decimal::ZERO
        && current_stop.is_none_or(|cur| !(spec.is_looser)(cur, item.initial_stop_price))
        && (spec.is_looser)(new_stop, item.initial_stop_price)
    {
        return Err(format!(
            "STOP_LOSS_LOOSENING_PROHIBITED: {} stop modify {new_stop} {} initial_stop_price ({})",
            spec.side_lbl, spec.cmp_sym, item.initial_stop_price
        ));
    }
    Ok(())
}

fn check_stop_limit_monotonicity(
    modify: &ModifyOrder,
    order: &OrderAny,
    current_stop: Option<Decimal>,
    safe_exit: bool,
    spec: StopCmpSpec,
) -> Result<(), String> {
    let Some(new_lim) = modify.price.map(|p| p.as_decimal()) else {
        return Ok(());
    };
    let new_trig_opt = modify.trigger_price.map(|p| p.as_decimal());
    let eff_trig = new_trig_opt.or(current_stop);
    let cur_lim = order.price().map(|p| p.as_decimal());
    let trig_tightened = matches!((new_trig_opt, current_stop), (Some(ns), Some(cs)) if (spec.is_looser)(cs, ns));
    if let Some(trig) = eff_trig
        && (spec.is_looser)(trig, new_lim)
    {
        return Err(format!(
            "STOP_LOSS_LOOSENING_PROHIBITED: {} stop limit_price ({new_lim}) {} trigger_price ({trig})",
            spec.side_lbl, spec.lim_cmp
        ));
    }
    if !safe_exit
        && !trig_tightened
        && let Some(cur_l) = cur_lim
        && (spec.is_looser)(cur_l, new_lim)
    {
        return Err(format!(
            "STOP_LOSS_LOOSENING_PROHIBITED: {} stop limit_price ({new_lim}) {} current ({cur_l}) without {} trigger_price",
            spec.side_lbl, spec.lim_cmp, spec.cmp_verb
        ));
    }
    Ok(())
}

fn check_reduce_only_modify_per_order(
    engine: &RustPlanGateEngine,
    modify: &ModifyOrder,
    order: &OrderAny,
    cache: &Cache,
) -> Result<(), String> {
    check_reduce_only_modify_qty(modify, order, cache)?;
    if let Some(new_lim) = modify.price.map(|p| p.as_decimal())
        && new_lim <= Decimal::ZERO
    {
        return Err(format!("INVALID_LIMIT_PRICE: reduce-only modify limit_price ({new_lim}) must be > 0"));
    }
    if !is_stop_order_type(order.order_type()) || is_effective_take_profit(order) {
        return Ok(());
    }
    let norm_sym = normalize_symbol(&order.instrument_id());
    let safe_exit = is_safe_exit_active(cache, &norm_sym);
    let plan_item = engine.plan_item_for_symbol(&norm_sym);
    let current_stop = order.trigger_price().map(|p| p.as_decimal());
    let spec = match order.order_side() {
        OrderSide::Sell => StopCmpSpec { side_lbl: "LONG", cmp_sym: "<", cmp_verb: "raising", lim_cmp: ">", is_looser: |a, b| a < b },
        OrderSide::Buy => StopCmpSpec { side_lbl: "SHORT", cmp_sym: ">", cmp_verb: "lowering", lim_cmp: "<", is_looser: |a, b| a > b },
    };
    check_stop_trigger_monotonicity(modify, current_stop, plan_item.as_ref(), safe_exit, spec)?;
    check_stop_limit_monotonicity(modify, order, current_stop, safe_exit, spec)
}

fn check_modify_exit_capacity(
    order: &OrderAny,
    cache: &Cache,
    open_pos_qty: Decimal,
    other_unlinked_exit_leaves: Decimal,
    new_leaves: Decimal,
) -> Result<(), String> {
    let linked = if is_prefill_oto_child(order, cache, &[]) {
        active_opposite_linked_entry_leaves_qty(order, cache, &[])
    } else {
        Decimal::ZERO
    };
    let capacity = open_pos_qty + linked;
    if other_unlinked_exit_leaves + new_leaves > capacity {
        let label = if linked > Decimal::ZERO { "total_opp_capacity" } else { "open_pos_qty" };
        let bound = if linked > Decimal::ZERO { capacity } else { open_pos_qty };
        return Err(format!(
            "REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: other_unlinked_exit_leaves ({other_unlinked_exit_leaves}) + new_leaves ({new_leaves}) > {label} ({bound})"
        ));
    }
    Ok(())
}

fn check_exit_unlinked_capacity(
    engine: &RustPlanGateEngine,
    order: &OrderAny,
    cache: &Cache,
    new_leaves: Decimal,
    ctx: &ExitBatchCtx<'_>,
) -> Result<(), String> {
    let inst_id = order.instrument_id();
    let is_non_upward = new_leaves <= order.leaves_qty().as_decimal();
    let open_pos_qty = open_opposite_pos_qty(cache, &inst_id, order.order_side());
    if open_pos_qty > Decimal::ZERO && is_non_upward && new_leaves <= open_pos_qty {
        return Ok(());
    }
    let scope = BatchSiblingScope { exclude_cids: ctx.exclude_cids, extra_orders: &[], extra_siblings: ctx.post_batch };
    let other_unlinked = open_unlinked_exit_qty_with_oto_spillover(engine, order, cache, &scope);
    if open_pos_qty > Decimal::ZERO {
        return check_modify_exit_capacity(order, cache, open_pos_qty, other_unlinked, new_leaves);
    }
    let linked_leaves = active_opposite_linked_entry_leaves_qty(order, cache, &[]);
    if other_unlinked + new_leaves > linked_leaves {
        return Err(format!(
            "REDUCE_ONLY_MODIFY_EXCEEDS_POSITION: other_unlinked_exit_leaves ({other_unlinked}) + new_leaves ({new_leaves}) > linked_entry_leaves_qty ({linked_leaves})"
        ));
    }
    Ok(())
}

fn check_reduce_only_modify(
    engine: &RustPlanGateEngine,
    modify: &ModifyOrder,
    order: &OrderAny,
    cache: &Cache,
) -> Result<(), String> {
    check_reduce_only_modify_per_order(engine, modify, order, cache)?;
    let norm_sym = normalize_symbol(&order.instrument_id());
    let new_qty = modify.quantity.map_or_else(|| order.quantity().as_decimal(), |q| q.as_decimal());
    check_active_oto_child_cap(order, new_qty, cache, &BatchSiblingScope::default(), true)?;
    if order.is_reduce_only()
        && (is_safe_exit_active(cache, &norm_sym) || !has_open_unlinked_exit(engine, order, cache, &[]))
    {
        return Ok(());
    }
    let new_leaves = (new_qty - order.filled_qty().as_decimal()).max(Decimal::ZERO);
    let ctx = ExitBatchCtx { exclude_cids: &[], post_batch: &[] };
    check_exit_unlinked_capacity(engine, order, cache, new_leaves, &ctx)
}

fn check_entry_modify_against_engine(
    engine: &RustPlanGateEngine,
    cache: &Cache,
    input: &EntryModifyInput<'_>,
) -> Result<(), String> {
    let norm_sym = normalize_symbol(&input.order.instrument_id());
    if let Some(item) = input.plan_item
        && let Some(expected_side) = expected_plan_entry_side(item)
        && input.order.order_side() != expected_side
    {
        return Err(format!(
            "SIDE_MISMATCH: order side {} does not match plan side '{}'",
            format_order_side(input.order.order_side()),
            item.side
        ));
    }
    if has_exit_intent(input.order) && input.plan_item.is_none() {
        return Err(format!("NO_LOCKED_PLAN_ITEM: no LOCKED PlanItemContract found for symbol {norm_sym}"));
    }
    let (eval_ts_ns, eval_ts_iso) = resolve_eval_timestamp(input.order, input.ts_now);
    let req = EntryModifyRequest {
        symbol: norm_sym,
        deltas: ModifyOrderDeltas {
            new_qty: input.modify.quantity.map(|q| q.as_decimal()),
            current_qty: input.current_qty,
            new_limit_price: input.modify.price.map(|p| p.as_decimal()),
            current_limit_price: input.order.price().map(|p| p.as_decimal()),
            new_trigger_price: input.modify.trigger_price.map(|p| p.as_decimal()),
        },
        market_ctx: ModifyMarketContext {
            stop_loss_price: resolve_stop_loss_price(input.order, cache, None),
            reference_price: resolve_reference_price(input.order, cache, input.ts_now, input.plan_item),
            atr: resolve_atr(input.order, input.plan_item),
            evaluation_ts_ns: eval_ts_ns,
            evaluation_ts_iso: eval_ts_iso,
        },
    };
    engine.validate_entry_modify(&req)
}

pub(crate) fn check_single_modify(
    engine: &RustPlanGateEngine,
    modify: &ModifyOrder,
    order: &OrderAny,
    cache: &Cache,
    ts_now: UnixNanos,
) -> Result<(), String> {
    let norm_sym = normalize_symbol(&order.instrument_id());
    let plan_item = engine.plan_item_for_symbol(&norm_sym);
    if is_verified_exit_for_modify(order, cache, plan_item.as_ref()) {
        return check_reduce_only_modify(engine, modify, order, cache);
    }
    check_entry_modify_against_engine(
        engine,
        cache,
        &EntryModifyInput { modify, order, current_qty: order.quantity().as_decimal(), ts_now, plan_item: plan_item.as_ref() },
    )
}

fn check_single_batch_exit_modify(
    engine: &RustPlanGateEngine,
    modify: &ModifyOrder,
    order: &OrderAny,
    cache: &Cache,
    state: &mut BatchExitModifyState,
) -> Result<(), String> {
    check_reduce_only_modify_per_order(engine, modify, order, cache)?;
    if is_active_exit_order(order) {
        let cid = order.client_order_id();
        let prev_qty = state.effective_qty_by_cid.get(&cid).copied().unwrap_or_else(|| order.quantity().as_decimal());
        let next_qty = modify.quantity.map_or(prev_qty, |q| q.as_decimal());
        if !state.effective_qty_by_cid.contains_key(&cid) {
            state.active_orders_by_cid.push((cid, order.clone()));
        }
        state.effective_qty_by_cid.insert(cid, next_qty);
    }
    Ok(())
}

fn check_single_batch_entry_modify(
    engine: &RustPlanGateEngine,
    cache: &Cache,
    input: &EntryModifyInput<'_>,
    state: &mut BatchEntryModifyState,
) -> Result<(), String> {
    let cid = input.order.client_order_id();
    let prev_qty = state.latest_by_cid.get(&cid).map_or_else(|| input.order.quantity().as_decimal(), |(_, _, q)| *q);
    let step_input = EntryModifyInput {
        modify: input.modify,
        order: input.order,
        current_qty: prev_qty,
        ts_now: input.ts_now,
        plan_item: input.plan_item,
    };
    let next_qty = step_input.modify.quantity.map_or(prev_qty, |q| q.as_decimal());
    let order_clone = step_input.order.clone();
    let norm_sym = normalize_symbol(&order_clone.instrument_id());
    check_entry_modify_against_engine(engine, cache, &step_input)?;
    state.latest_by_cid.insert(cid, (norm_sym, order_clone, next_qty));
    Ok(())
}

fn check_batch_entry_symbol_caps(
    engine: &RustPlanGateEngine,
    state: &BatchEntryModifyState,
    cache: &Cache,
) -> Result<(), String> {
    if state.latest_by_cid.is_empty() {
        return Ok(());
    }
    let mut by_sym: AHashMap<String, (OrderAny, Vec<ClientOrderId>, Decimal)> = AHashMap::new();
    for (&cid, (sym, order, final_qty)) in &state.latest_by_cid {
        let eff_qty = (*final_qty).max(order.filled_qty().as_decimal());
        let entry = by_sym.entry(sym.clone()).or_insert_with(|| (order.clone(), Vec::new(), Decimal::ZERO));
        entry.1.push(cid);
        entry.2 += eff_qty;
    }
    for (sym, (sample_order, cids, batch_qty)) in by_sym {
        let Some(plan_item) = engine.plan_item_for_symbol(&sym).filter(|i| i.approved_qty_cap > Decimal::ZERO) else {
            continue;
        };
        let (other_open, other_filled) = compute_cache_entry_qty(&sample_order, cache, &cids, Some(&plan_item));
        let post_batch_total = other_open + other_filled + batch_qty;
        if post_batch_total > plan_item.approved_qty_cap {
            return Err(format!(
                "PLAN_QTY_CAP_EXCEEDED: post-batch entry total ({post_batch_total}) exceeds approved_qty_cap ({}) for {sym}",
                plan_item.approved_qty_cap
            ));
        }
    }
    Ok(())
}

fn check_batch_exit_post_state(
    engine: &RustPlanGateEngine,
    state: &BatchExitModifyState,
    cache: &Cache,
) -> Result<(), String> {
    if state.active_orders_by_cid.is_empty() {
        return Ok(());
    }
    let batch_cids: Vec<ClientOrderId> = state.active_orders_by_cid.iter().map(|(cid, _)| *cid).collect();
    let post_batch: Vec<(&OrderAny, Decimal)> = state
        .active_orders_by_cid
        .iter()
        .map(|(cid, order)| (order, (state.effective_qty_by_cid[cid] - order.filled_qty().as_decimal()).max(Decimal::ZERO)))
        .collect();
    let post_qtys: Vec<(&OrderAny, Decimal)> = state
        .active_orders_by_cid
        .iter()
        .map(|(cid, ord)| (ord, state.effective_qty_by_cid[cid]))
        .collect();
    let ctx = ExitBatchCtx { exclude_cids: &batch_cids, post_batch: &post_batch };
    let scope = BatchSiblingScope { exclude_cids: &batch_cids, extra_orders: &[], extra_siblings: &post_qtys };

    for &(order, new_leaves) in &post_batch {
        let final_qty = state.effective_qty_by_cid[&order.client_order_id()];
        check_active_oto_child_cap(order, final_qty, cache, &scope, true)?;
        let norm_sym = normalize_symbol(&order.instrument_id());
        if order.is_reduce_only()
            && (is_safe_exit_active(cache, &norm_sym)
                || (!has_open_unlinked_exit(engine, order, cache, ctx.exclude_cids)
                    && !has_post_batch_unlinked_exit(order, ctx.post_batch)))
        {
            continue;
        }
        check_exit_unlinked_capacity(engine, order, cache, new_leaves, &ctx)?;
    }
    Ok(())
}

pub(crate) fn check_modify_orders_batch(
    engine: &RustPlanGateEngine,
    modifies: &[ModifyOrder],
    cache: &Cache,
    ts_now: UnixNanos,
) -> Result<(), String> {
    let mut exit_state = BatchExitModifyState::default();
    let mut entry_state = BatchEntryModifyState::default();
    for modify in modifies {
        let Some(order) = cache.order(&modify.client_order_id) else {
            return Err(format!("ORDER_NOT_IN_CACHE: {}", modify.client_order_id));
        };
        let norm_sym = normalize_symbol(&order.instrument_id());
        let plan_item = engine.plan_item_for_symbol(&norm_sym);
        if is_verified_exit_for_modify(&order, cache, plan_item.as_ref()) {
            check_single_batch_exit_modify(engine, modify, &order, cache, &mut exit_state)?;
        } else {
            let input = EntryModifyInput {
                modify,
                order: &order,
                current_qty: order.quantity().as_decimal(),
                ts_now,
                plan_item: plan_item.as_ref(),
            };
            check_single_batch_entry_modify(engine, cache, &input, &mut entry_state)?;
        }
    }
    check_batch_entry_symbol_caps(engine, &entry_state, cache)?;
    check_batch_exit_post_state(engine, &exit_state, cache)
}
