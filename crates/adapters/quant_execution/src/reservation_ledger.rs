// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! In-memory $O(1)$ reservation ledger, rollback, reconciliation, and write-behind mutation queue.

use std::collections::VecDeque;

use ahash::{AHashMap, AHashSet};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::json;

use crate::{
    guards::{PdtAccountGuardState, SecurityBorrowEligibility},
    models::{RustPlanGateDecision, RustPlanGateOrderRequest, RustPlanItemEnvelope},
};

pub(crate) type EntryDenial = (String, &'static str, Option<String>, Option<String>);

#[derive(Debug, Default)]
pub(crate) struct PlanGateMemoryState {
    pub entry_freeze: bool,
    pub entry_freeze_reason: String,
    pub backend_unavailable: bool,
    pub backend_unavailable_reason: String,
    pub items_by_symbol: AHashMap<String, RustPlanItemEnvelope>,
    pub reserved_qty_by_symbol: AHashMap<String, Decimal>,
    pub reserved_notional_by_symbol: AHashMap<String, Decimal>,
    pub admitted_entry_reservations: AHashMap<String, (String, Decimal)>,
    pub admitted_exit_cids: AHashSet<String>,
    pub borrow_eligibility_by_symbol: AHashMap<String, SecurityBorrowEligibility>,
    pub owner_strategy_by_symbol: AHashMap<String, String>,
    pub pdt_account_state: Option<PdtAccountGuardState>,
    pub pending_mutations: VecDeque<String>,
}

#[derive(Debug)]
pub(crate) struct ValidatedEntryAdmission {
    pub item_id: String,
    pub plan_id: String,
    pub derived_limit_price: Option<String>,
    pub ref_price: Decimal,
    pub projected_total_qty: Decimal,
}

pub(crate) enum BatchLegValidation<'a> {
    Bypass {
        client_order_id: &'a str,
        item_id: Option<String>,
        plan_id: Option<String>,
    },
    Admit(&'a RustPlanGateOrderRequest, ValidatedEntryAdmission),
}

fn compute_upserted_notional(
    item: &RustPlanItemEnvelope,
    prev_reserved: Decimal,
    prev_notional: Decimal,
    next_reserved: Decimal,
) -> Decimal {
    if next_reserved <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    if prev_notional > Decimal::ZERO && prev_reserved > Decimal::ZERO {
        if next_reserved == prev_reserved {
            return prev_notional;
        }
        return prev_notional * (next_reserved / prev_reserved);
    }
    if item.target_qty > Decimal::ZERO && item.target_notional_usd > Decimal::ZERO {
        return (item.target_notional_usd / item.target_qty) * next_reserved;
    }
    Decimal::ZERO
}

pub(crate) fn upsert_plan_item_locked(
    guard: &mut PlanGateMemoryState,
    mut item: RustPlanItemEnvelope,
    preserve_higher_reservation: bool,
) {
    let sym = item.symbol.clone();
    let prev_reserved = guard
        .reserved_qty_by_symbol
        .get(&sym)
        .copied()
        .unwrap_or(Decimal::ZERO);
    let prev_notional = guard
        .reserved_notional_by_symbol
        .get(&sym)
        .copied()
        .unwrap_or(Decimal::ZERO);
    let next_reserved = if preserve_higher_reservation {
        let next = prev_reserved.max(item.filled_qty);
        item.filled_qty = next;
        next
    } else {
        item.filled_qty
    };
    let next_notional =
        compute_upserted_notional(&item, prev_reserved, prev_notional, next_reserved);
    guard
        .reserved_notional_by_symbol
        .insert(sym.clone(), next_notional);
    guard
        .reserved_qty_by_symbol
        .insert(sym.clone(), next_reserved);
    guard.items_by_symbol.insert(sym, item);
}

pub(crate) fn remove_plan_item_locked(guard: &mut PlanGateMemoryState, symbol: &str) {
    guard.items_by_symbol.remove(symbol);
    guard.reserved_qty_by_symbol.remove(symbol);
    guard.reserved_notional_by_symbol.remove(symbol);
    guard.owner_strategy_by_symbol.remove(&symbol.trim().to_ascii_uppercase());
    guard
        .admitted_entry_reservations
        .retain(|_, (sym, _)| sym != symbol);
}

pub(crate) fn clear_plan_items_locked(guard: &mut PlanGateMemoryState) {
    guard.items_by_symbol.clear();
    guard.reserved_qty_by_symbol.clear();
    guard.reserved_notional_by_symbol.clear();
    guard.owner_strategy_by_symbol.clear();
    guard.admitted_entry_reservations.clear();
}

pub(crate) fn admitted_reservations_for_symbol_locked(
    guard: &PlanGateMemoryState,
    symbol: &str,
) -> Vec<(String, Decimal)> {
    if guard.admitted_entry_reservations.is_empty() {
        return Vec::new();
    }
    guard
        .admitted_entry_reservations
        .iter()
        .filter(|(_, (sym, _))| sym == symbol)
        .map(|(cid, (_, qty))| (cid.clone(), *qty))
        .collect()
}

pub(crate) fn reserved_qty_for_symbol_lookup(
    guard: &PlanGateMemoryState,
    raw_symbol: &str,
    norm_sym: &str,
) -> Decimal {
    if norm_sym.is_empty() {
        Decimal::ZERO
    } else {
        guard
            .reserved_qty_by_symbol
            .get(raw_symbol)
            .or_else(|| guard.reserved_qty_by_symbol.get(norm_sym))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }
}

pub(crate) fn commit_entry_admission_locked(
    guard: &mut PlanGateMemoryState,
    request: &RustPlanGateOrderRequest,
    admission: ValidatedEntryAdmission,
) -> RustPlanGateDecision {
    guard
        .reserved_qty_by_symbol
        .insert(request.symbol.clone(), admission.projected_total_qty);
    if let Some(mut_item) = guard.items_by_symbol.get_mut(&request.symbol) {
        mut_item.filled_qty = admission.projected_total_qty;
        if mut_item.status == "ARMED" {
            mut_item.status = "TRIGGERED".to_string();
        }
    }
    if !request.client_order_id.is_empty() {
        guard.admitted_entry_reservations.insert(
            request.client_order_id.clone(),
            (request.symbol.clone(), request.quantity),
        );
    }

    let added_notional = (request.quantity * admission.ref_price)
        .round_dp_with_strategy(2, RoundingStrategy::MidpointNearestEven);
    let prev_notional = guard
        .reserved_notional_by_symbol
        .get(&request.symbol)
        .copied()
        .unwrap_or(Decimal::ZERO);
    guard
        .reserved_notional_by_symbol
        .insert(request.symbol.clone(), prev_notional + added_notional);

    let mutation = json!({
        "kind": "ORDER_ADMITTED",
        "plan_id": admission.plan_id,
        "item_id": admission.item_id,
        "symbol": request.symbol,
        "strategy_id": request.strategy_id,
        "client_order_id": request.client_order_id,
        "quantity": request.quantity.to_string(),
        "new_reserved_qty": admission.projected_total_qty.to_string(),
        "added_notional_usd": added_notional.to_string(),
    });
    guard.pending_mutations.push_back(mutation.to_string());

    RustPlanGateDecision {
        allowed: true,
        reason: None,
        is_exit_bypass: false,
        derived_limit_price: admission.derived_limit_price,
        item_id: Some(admission.item_id),
        plan_id: Some(admission.plan_id),
        new_reserved_qty: Some(admission.projected_total_qty.to_string()),
        added_notional_usd: Some(added_notional.to_string()),
    }
}

pub(crate) fn on_order_denied_rollback_locked(
    guard: &mut PlanGateMemoryState,
    client_order_id: &str,
) -> Decimal {
    guard.admitted_exit_cids.remove(client_order_id);
    let Some((symbol, qty)) = guard.admitted_entry_reservations.remove(client_order_id) else {
        return Decimal::ZERO;
    };
    if qty > Decimal::ZERO {
        release_reservation_locked(guard, &symbol, qty);
    }
    qty
}

pub(crate) fn reconcile_order_updated_locked(
    guard: &mut PlanGateMemoryState,
    client_order_id: &str,
    symbol: &str,
    new_qty: Decimal,
) -> Decimal {
    let norm_sym = symbol.trim().to_ascii_uppercase();
    let Some((tracked_sym, tracked_qty)) =
        guard.admitted_entry_reservations.get_mut(client_order_id)
    else {
        return reserved_qty_for_symbol_lookup(guard, symbol, &norm_sym);
    };
    if !norm_sym.is_empty() && !tracked_sym.eq_ignore_ascii_case(&norm_sym) {
        return reserved_qty_for_symbol_lookup(guard, symbol, &norm_sym);
    }
    let target_qty = new_qty.max(Decimal::ZERO);
    let sym = tracked_sym.clone();
    if target_qty >= *tracked_qty {
        return guard
            .reserved_qty_by_symbol
            .get(sym.as_str())
            .copied()
            .unwrap_or(Decimal::ZERO);
    }
    let delta = *tracked_qty - target_qty;
    if target_qty <= Decimal::ZERO {
        guard.admitted_entry_reservations.remove(client_order_id);
    } else {
        *tracked_qty = target_qty;
    }
    release_reservation_locked(guard, &sym, delta)
}

pub(crate) fn reconcile_terminal_order_locked(
    guard: &mut PlanGateMemoryState,
    client_order_id: &str,
    symbol: &str,
    filled_qty: Decimal,
) -> Decimal {
    let norm_sym = symbol.trim().to_ascii_uppercase();
    guard.admitted_exit_cids.remove(client_order_id);
    let Some((tracked_sym, tracked_qty)) =
        guard.admitted_entry_reservations.get(client_order_id).cloned()
    else {
        return reserved_qty_for_symbol_lookup(guard, symbol, &norm_sym);
    };
    if !norm_sym.is_empty() && !tracked_sym.eq_ignore_ascii_case(&norm_sym) {
        return reserved_qty_for_symbol_lookup(guard, symbol, &norm_sym);
    }
    guard.admitted_entry_reservations.remove(client_order_id);
    let bounded_tracked = tracked_qty.max(Decimal::ZERO);
    let kept_filled = filled_qty.max(Decimal::ZERO).min(bounded_tracked);
    let releasable = (bounded_tracked - kept_filled).max(Decimal::ZERO);
    if releasable <= Decimal::ZERO {
        return guard
            .reserved_qty_by_symbol
            .get(tracked_sym.as_str())
            .copied()
            .unwrap_or(Decimal::ZERO);
    }
    release_reservation_locked(guard, &tracked_sym, releasable)
}

pub(crate) fn release_order_reservation_locked(
    guard: &mut PlanGateMemoryState,
    client_order_id: &str,
    symbol: &str,
    quantity: Decimal,
) -> Decimal {
    let norm_sym = symbol.trim().to_ascii_uppercase();
    guard.admitted_exit_cids.remove(client_order_id);
    if quantity <= Decimal::ZERO {
        return reserved_qty_for_symbol_lookup(guard, &norm_sym, &norm_sym);
    }
    let Some((tracked_sym, tracked_qty)) =
        guard.admitted_entry_reservations.get_mut(client_order_id)
    else {
        return reserved_qty_for_symbol_lookup(guard, symbol, &norm_sym);
    };
    if !norm_sym.is_empty() && !tracked_sym.eq_ignore_ascii_case(&norm_sym) {
        return reserved_qty_for_symbol_lookup(guard, symbol, &norm_sym);
    }
    let target_sym = tracked_sym.clone();
    let bounded = quantity.min(*tracked_qty);
    *tracked_qty -= bounded;
    if *tracked_qty <= Decimal::ZERO {
        guard.admitted_entry_reservations.remove(client_order_id);
    }
    if bounded <= Decimal::ZERO {
        return guard
            .reserved_qty_by_symbol
            .get(target_sym.as_str())
            .copied()
            .unwrap_or(Decimal::ZERO);
    }
    release_reservation_locked(guard, &target_sym, bounded)
}

fn compute_released_notional(
    item: &mut RustPlanItemEnvelope,
    current: Decimal,
    updated: Decimal,
    tracked_notional: Decimal,
) -> Decimal {
    item.filled_qty = updated;
    if updated == Decimal::ZERO && item.status == "TRIGGERED" {
        item.status = "ARMED".to_string();
    }
    let actual_released = (current - updated).max(Decimal::ZERO);
    if updated == Decimal::ZERO && tracked_notional > Decimal::ZERO {
        return tracked_notional;
    }
    if current > Decimal::ZERO && tracked_notional > Decimal::ZERO {
        return ((tracked_notional * actual_released) / current)
            .round_dp_with_strategy(2, RoundingStrategy::MidpointNearestEven);
    }
    if item.target_qty > Decimal::ZERO && item.target_notional_usd > Decimal::ZERO {
        let implied_ref_price = item.target_notional_usd / item.target_qty;
        return (actual_released * implied_ref_price)
            .round_dp_with_strategy(2, RoundingStrategy::MidpointNearestEven);
    }
    Decimal::ZERO
}

pub(crate) fn release_reservation_locked(
    guard: &mut PlanGateMemoryState,
    symbol: &str,
    quantity: Decimal,
) -> Decimal {
    let current = guard
        .reserved_qty_by_symbol
        .get(symbol)
        .copied()
        .unwrap_or(Decimal::ZERO);
    let updated = (current - quantity).max(Decimal::ZERO);
    guard
        .reserved_qty_by_symbol
        .insert(symbol.to_string(), updated);
    let tracked_notional = guard
        .reserved_notional_by_symbol
        .get(symbol)
        .copied()
        .unwrap_or(Decimal::ZERO);
    let released_notional = guard
        .items_by_symbol
        .get_mut(symbol)
        .map_or(Decimal::ZERO, |item| {
            compute_released_notional(item, current, updated, tracked_notional)
        });
    let next_notional = if updated == Decimal::ZERO {
        Decimal::ZERO
    } else {
        (tracked_notional - released_notional).max(Decimal::ZERO)
    };
    guard
        .reserved_notional_by_symbol
        .insert(symbol.to_string(), next_notional);
    let item_id = guard
        .items_by_symbol
        .get(symbol)
        .map(|i| i.item_id.clone());
    let mutation = json!({
        "kind": "RELEASE_RESERVATION",
        "symbol": symbol,
        "item_id": item_id,
        "quantity": quantity.to_string(),
        "new_reserved_qty": updated.to_string(),
        "released_notional_usd": released_notional.to_string(),
    });
    guard.pending_mutations.push_back(mutation.to_string());
    updated
}

pub(crate) fn enqueue_denied_mutation(
    guard: &mut PlanGateMemoryState,
    request: &RustPlanGateOrderRequest,
    reason: &str,
    severity: &str,
    item_and_plan_ids: (Option<&str>, Option<&str>),
) {
    let (item_id, plan_id) = item_and_plan_ids;
    let mutation = json!({
        "kind": "ORDER_DENIED",
        "severity": severity,
        "plan_id": plan_id,
        "item_id": item_id,
        "symbol": request.symbol,
        "instrument_id": request.instrument_id,
        "strategy_id": request.strategy_id,
        "client_order_id": request.client_order_id,
        "order_side": request.order_side,
        "quantity": request.quantity.to_string(),
        "reason": reason,
    });
    guard.pending_mutations.push_back(mutation.to_string());
}

pub(crate) fn drain_pending_mutations_locked(
    guard: &mut PlanGateMemoryState,
    max_items: usize,
) -> Vec<String> {
    let limit = max_items.max(1).min(guard.pending_mutations.len());
    let mut batch = Vec::with_capacity(limit);
    for _ in 0..limit {
        if let Some(entry) = guard.pending_mutations.pop_front() {
            batch.push(entry);
        }
    }
    batch
}
