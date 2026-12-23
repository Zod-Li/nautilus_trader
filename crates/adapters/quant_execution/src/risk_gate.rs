// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! Adapter bridging Nautilus [`TradingCommand`] and [`Cache`] to [`RustPlanGateEngine`]
//! via the [`PreTradeRiskGate`] trait.

use nautilus_common::{
    cache::Cache,
    messages::execution::{SubmitOrder, SubmitOrderList, TradingCommand},
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderStatus,
    events::OrderEventAny,
    identifiers::ClientOrderId,
    orders::{Order, OrderAny},
};
use nautilus_risk::PreTradeRiskGate;
use rust_decimal::Decimal;

use crate::{
    engine::RustPlanGateEngine,
    exit_intent::{
        BatchOrderSet, is_verified_exit_for_batch, is_verified_exit_for_submit, normalize_symbol,
    },
    gate_request_builder::{
        GateRequestBuildContext, build_gate_request, find_sibling_stop_price,
        reconcile_cache_reservations,
    },
    modify_validator::{check_modify_orders_batch, check_single_modify},
};

fn prune_admitted_exits_from_cache(engine: &RustPlanGateEngine, cache: &Cache) {
    engine.prune_non_initialized_exits(|cid_str| {
        cache
            .order(&ClientOrderId::from(cid_str))
            .is_some_and(|o| o.status() == OrderStatus::Initialized)
    });
}

fn check_submit_order(
    engine: &RustPlanGateEngine,
    submit: &SubmitOrder,
    cache: &Cache,
    ts_now: UnixNanos,
) -> Result<(), String> {
    let order = if let Some(cached) = cache.order(&submit.client_order_id) {
        cached.clone()
    } else {
        OrderAny::from_events(vec![OrderEventAny::Initialized(submit.order_init.clone())])
            .map_err(|e| format!("ORDER_NOT_IN_CACHE: failed to hydrate {}: {e}", submit.client_order_id))?
    };
    let norm_sym = normalize_symbol(&order.instrument_id());
    let plan_item = engine.plan_item_for_symbol(&norm_sym);
    if is_verified_exit_for_submit(engine, &order, cache, plan_item.as_ref())? {
        engine.record_admitted_exit(order.client_order_id().as_str());
        return Ok(());
    }
    reconcile_cache_reservations(engine, &norm_sym, cache);
    let exclude = [submit.client_order_id];
    let req = build_gate_request(&GateRequestBuildContext {
        order: &order,
        cache,
        ts_now,
        sibling_stop_price: None,
        exclude_cids: &exclude,
        batch_orders: &[],
        plan_item: plan_item.as_ref(),
        is_verified_exit: false,
    })?;
    let decision = engine.evaluate_and_reserve(&req);
    if decision.allowed {
        Ok(())
    } else {
        Err(decision.reason.unwrap_or_else(|| "PLAN_GATE_DENIED".to_string()))
    }
}

fn hydrate_order_list(submit_list: &SubmitOrderList, cache: &Cache) -> Result<Vec<OrderAny>, String> {
    let cids = &submit_list.order_list.client_order_ids;
    let mut orders = Vec::with_capacity(cids.len());
    for cid in cids {
        if let Some(order) = cache.order(cid) {
            orders.push(order.clone());
        } else if let Some(init) = submit_list.order_inits.iter().find(|i| i.client_order_id == *cid) {
            let hydrated = OrderAny::from_events(vec![OrderEventAny::Initialized(init.clone())])
                .map_err(|e| format!("ORDER_NOT_IN_CACHE: failed to hydrate {cid}: {e}"))?;
            orders.push(hydrated);
        } else {
            return Err(format!("ORDER_NOT_IN_CACHE: {cid}"));
        }
    }
    Ok(orders)
}

fn check_submit_order_list(
    engine: &RustPlanGateEngine,
    submit_list: &SubmitOrderList,
    cache: &Cache,
    ts_now: UnixNanos,
) -> Result<(), String> {
    let cids = &submit_list.order_list.client_order_ids;
    if cids.is_empty() {
        return Ok(());
    }
    let orders = hydrate_order_list(submit_list, cache)?;
    let batch = BatchOrderSet { orders: &orders, batch_cids: cids };
    let mut leg_is_verified_exit = Vec::with_capacity(orders.len());
    let mut reconciled_symbols: Vec<String> = Vec::new();
    for order in &orders {
        let norm_sym = normalize_symbol(&order.instrument_id());
        let plan_item = engine.plan_item_for_symbol(&norm_sym);
        let verified_exit = is_verified_exit_for_batch(engine, order, &batch, cache, plan_item.as_ref())?;
        if !verified_exit && !reconciled_symbols.contains(&norm_sym) {
            reconcile_cache_reservations(engine, &norm_sym, cache);
            reconciled_symbols.push(norm_sym);
        }
        leg_is_verified_exit.push(verified_exit);
    }

    let mut requests = Vec::with_capacity(orders.len());
    for (order, &is_verified_exit) in orders.iter().zip(leg_is_verified_exit.iter()) {
        let norm_sym = normalize_symbol(&order.instrument_id());
        let plan_item = engine.plan_item_for_symbol(&norm_sym);
        let sibling_stop = (!is_verified_exit).then(|| find_sibling_stop_price(order, &orders)).flatten();
        requests.push(build_gate_request(&GateRequestBuildContext {
            order,
            cache,
            ts_now,
            sibling_stop_price: sibling_stop,
            exclude_cids: cids,
            batch_orders: &orders,
            plan_item: plan_item.as_ref(),
            is_verified_exit,
        })?);
    }

    engine.evaluate_and_reserve_batch(&requests)?;
    engine.record_admitted_exits(
        cids.iter()
            .zip(leg_is_verified_exit.iter())
            .filter_map(|(cid, &is_exit)| is_exit.then_some(cid.as_str())),
    );
    Ok(())
}

impl PreTradeRiskGate for RustPlanGateEngine {
    fn check_command(
        &self,
        command: &TradingCommand,
        cache: &Cache,
        ts_now: UnixNanos,
    ) -> Result<(), String> {
        match command {
            TradingCommand::SubmitOrder(submit) => {
                prune_admitted_exits_from_cache(self, cache);
                check_submit_order(self, submit, cache, ts_now)
            }
            TradingCommand::SubmitOrderList(submit_list) => {
                prune_admitted_exits_from_cache(self, cache);
                check_submit_order_list(self, submit_list, cache, ts_now)
            }
            TradingCommand::ModifyOrder(modify) => {
                prune_admitted_exits_from_cache(self, cache);
                let Some(order) = cache.order(&modify.client_order_id) else {
                    return Err(format!("ORDER_NOT_IN_CACHE: {}", modify.client_order_id));
                };
                check_single_modify(self, modify, &order, cache, ts_now)
            }
            TradingCommand::ModifyOrders(batch) => {
                prune_admitted_exits_from_cache(self, cache);
                check_modify_orders_batch(self, &batch.modifies, cache, ts_now)
            }
            _ => Ok(()),
        }
    }

    fn on_order_denied(&self, client_order_id: &ClientOrderId) {
        self.on_order_denied_rollback(client_order_id.as_ref());
    }

    fn on_order_updated(&self, client_order_id: &ClientOrderId, new_qty: Decimal) {
        self.reconcile_order_updated(client_order_id.as_ref(), "", new_qty);
    }
}
