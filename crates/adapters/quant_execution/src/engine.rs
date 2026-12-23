// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! In-memory $O(1)$ pre-trade `PlanGate` state machine and async write-behind queue.

use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use parking_lot::RwLock;
use rust_decimal::Decimal;

use crate::{
    admission_validator::{validate_entry_modify_locked, validate_entry_request_locked},
    guards::{PdtAccountGuardState, SecurityBorrowEligibility},
    models::{
        EntryModifyRequest, RustPlanGateDecision, RustPlanGateOrderRequest, RustPlanItemEnvelope,
    },
    reservation_ledger::{
        BatchLegValidation, PlanGateMemoryState, admitted_reservations_for_symbol_locked,
        clear_plan_items_locked, commit_entry_admission_locked, drain_pending_mutations_locked,
        enqueue_denied_mutation, on_order_denied_rollback_locked, reconcile_order_updated_locked,
        reconcile_terminal_order_locked, release_order_reservation_locked,
        release_reservation_locked, remove_plan_item_locked, reserved_qty_for_symbol_lookup,
        upsert_plan_item_locked,
    },
};

/// Thread-safe, $O(1)$ in-memory pre-trade `PlanGate` admission engine with non-blocking audit queue.
#[derive(Debug, Clone, Default)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.core.nautilus_pyo3.quant_execution", from_py_object)
)]
pub struct RustPlanGateEngine {
    state: Arc<RwLock<PlanGateMemoryState>>,
}

impl RustPlanGateEngine {
    /// Creates a new in-memory `RustPlanGateEngine`.
    #[must_use]
    pub fn new(entry_freeze: bool, entry_freeze_reason: String) -> Self {
        let state = PlanGateMemoryState {
            entry_freeze,
            entry_freeze_reason,
            ..Default::default()
        };
        Self {
            state: Arc::new(RwLock::new(state)),
        }
    }

    /// Sets or clears global `ENTRY_FREEZE` in $O(1)$ memory.
    pub fn set_entry_freeze(&self, active: bool, reason: String) {
        let mut guard = self.state.write();
        guard.entry_freeze = active;
        guard.entry_freeze_reason = reason;
    }

    /// Returns whether global `ENTRY_FREEZE` is active.
    #[must_use]
    pub fn entry_freeze(&self) -> bool {
        self.state.read().entry_freeze
    }

    /// Returns the active `ENTRY_FREEZE` reason.
    #[must_use]
    pub fn entry_freeze_reason(&self) -> String {
        self.state.read().entry_freeze_reason.clone()
    }

    /// Sets or clears backend unavailability (fail-closed) in $O(1)$ memory.
    pub fn set_backend_unavailable(&self, unavailable: bool, reason: String) {
        let mut guard = self.state.write();
        guard.backend_unavailable = unavailable;
        guard.backend_unavailable_reason = reason;
    }

    /// Returns whether the backend is marked unavailable.
    #[must_use]
    pub fn backend_unavailable(&self) -> bool {
        self.state.read().backend_unavailable
    }

    /// Configures optional broker shortable/ETB state for `symbol` in $O(1)$ memory.
    pub fn set_symbol_borrow_eligibility(&self, symbol: &str, eligibility: SecurityBorrowEligibility) {
        self.state.write().borrow_eligibility_by_symbol.insert(symbol.to_string(), eligibility);
    }

    /// Binds a single authoritative owning `strategy_id` for `symbol` in $O(1)$ memory.
    /// Survives `upsert_plan_item` DB refreshes; cleared on `remove_plan_item` / `clear_plan_items` or `None`.
    pub fn bind_symbol_owner_strategy(&self, symbol: &str, owner_strategy_id: Option<&str>) {
        let sym = symbol.trim().to_ascii_uppercase();
        if sym.is_empty() {
            return;
        }
        let mut guard = self.state.write();
        match owner_strategy_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(owner) => {
                guard.owner_strategy_by_symbol.insert(sym, owner.to_string());
            }
            None => {
                guard.owner_strategy_by_symbol.remove(&sym);
            }
        }
    }

    /// Returns the bound owning `strategy_id` for `symbol`, if any.
    #[must_use]
    pub fn symbol_owner_strategy(&self, symbol: &str) -> Option<String> {
        let sym = symbol.trim().to_ascii_uppercase();
        self.state.read().owner_strategy_by_symbol.get(&sym).cloned()
    }

    /// Clears all symbol-to-owner-strategy bindings (used during daily rollover).
    pub fn clear_symbol_owner_strategies(&self) {
        self.state.write().owner_strategy_by_symbol.clear();
    }

    /// Configures optional FINRA PDT day-trade guard state in $O(1)$ memory.
    pub fn set_pdt_account_state(&self, pdt_state: PdtAccountGuardState) {
        self.state.write().pdt_account_state = Some(pdt_state);
    }

    /// Upserts a locked `RustPlanItemEnvelope` into the in-memory $O(1)$ lookup table.
    pub fn upsert_plan_item(&self, item: RustPlanItemEnvelope, preserve_higher_reservation: bool) {
        let mut guard = self.state.write();
        upsert_plan_item_locked(&mut guard, item, preserve_higher_reservation);
    }

    /// Removes a plan item for `symbol` from the in-memory table.
    pub fn remove_plan_item(&self, symbol: &str) {
        remove_plan_item_locked(&mut self.state.write(), symbol);
    }

    /// Clears all cached plan items.
    pub fn clear_plan_items(&self) {
        clear_plan_items_locked(&mut self.state.write());
    }

    /// Returns a cloned copy of the locked `RustPlanItemEnvelope` for `symbol`, if present.
    #[must_use]
    pub fn plan_item_for_symbol(&self, symbol: &str) -> Option<RustPlanItemEnvelope> {
        self.state.read().items_by_symbol.get(symbol).cloned()
    }

    /// Returns whether an active reservation is currently tracked for `client_order_id`.
    #[must_use]
    pub fn has_admitted_reservation(&self, client_order_id: &str) -> bool {
        self.state.read().admitted_entry_reservations.contains_key(client_order_id)
    }

    /// Records an admitted exit `client_order_id` so same-callback `OrderStatus::Initialized`
    /// unlinked exit siblings are counted against position capacity.
    pub fn record_admitted_exit(&self, client_order_id: &str) {
        if !client_order_id.is_empty() {
            self.state.write().admitted_exit_cids.insert(client_order_id.to_string());
        }
    }

    /// Records multiple admitted exit `client_order_id`s atomically under a single write lock.
    pub fn record_admitted_exits<'a>(&self, cids: impl IntoIterator<Item = &'a str>) {
        let mut guard = self.state.write();
        for cid in cids {
            if !cid.is_empty() {
                guard.admitted_exit_cids.insert(cid.to_string());
            }
        }
    }

    /// Returns whether `client_order_id` was previously admitted as an exit by this gate.
    #[must_use]
    pub fn is_admitted_exit(&self, client_order_id: &str) -> bool {
        self.state.read().admitted_exit_cids.contains(client_order_id)
    }

    /// Retains only admitted exit `client_order_id`s for which `keep` returns `true`.
    pub fn prune_non_initialized_exits<F>(&self, mut keep: F)
    where
        F: FnMut(&str) -> bool,
    {
        if self.state.read().admitted_exit_cids.is_empty() {
            return;
        }
        self.state.write().admitted_exit_cids.retain(|cid| keep(cid.as_str()));
    }

    /// Returns `(client_order_id, reserved_qty)` snapshots for all active entry reservations
    /// currently tracked for `symbol`.
    #[must_use]
    pub fn admitted_reservations_for_symbol(&self, symbol: &str) -> Vec<(String, Decimal)> {
        admitted_reservations_for_symbol_locked(&self.state.read(), symbol)
    }

    /// Returns the currently reserved/filled quantity for `symbol`.
    #[must_use]
    pub fn reserved_qty(&self, symbol: &str) -> Decimal {
        let norm_sym = symbol.trim().to_ascii_uppercase();
        reserved_qty_for_symbol_lookup(&self.state.read(), symbol, &norm_sym)
    }

    /// Evaluates pre-trade admission and atomically reserves capacity in $O(1)$ memory.
    ///
    /// Never performs network or SQL I/O on the calling thread; audit/state mutations
    /// are appended to the in-memory `pending_mutations` queue for background persistence.
    #[must_use]
    pub fn evaluate_and_reserve(&self, request: &RustPlanGateOrderRequest) -> RustPlanGateDecision {
        let mut guard = self.state.write();
        let item_opt = guard.items_by_symbol.get(&request.symbol);
        let item_id_opt = item_opt.map(|i| i.item_id.clone());
        let plan_id_opt = item_opt.map(|i| i.plan_id.clone());

        if request.intent_mode.is_exit_or_reduce_only() {
            if let Err(reason) = Self::verify_reduce_only_capacity(request, Decimal::ZERO) {
                enqueue_denied_mutation(
                    &mut guard,
                    request,
                    &reason,
                    "WARN",
                    (item_id_opt.as_deref(), plan_id_opt.as_deref()),
                );
                return RustPlanGateDecision {
                    allowed: false,
                    reason: Some(reason),
                    is_exit_bypass: false,
                    derived_limit_price: None,
                    item_id: item_id_opt,
                    plan_id: plan_id_opt,
                    new_reserved_qty: None,
                    added_notional_usd: None,
                };
            }
            if !request.client_order_id.is_empty() {
                guard.admitted_exit_cids.insert(request.client_order_id.clone());
            }
            return RustPlanGateDecision {
                allowed: true,
                reason: None,
                is_exit_bypass: true,
                derived_limit_price: None,
                item_id: item_id_opt,
                plan_id: plan_id_opt,
                new_reserved_qty: None,
                added_notional_usd: None,
            };
        }

        match validate_entry_request_locked(&guard, request, Decimal::ZERO) {
            Ok(admission) => commit_entry_admission_locked(&mut guard, request, admission),
            Err((reason, severity, err_item_id, err_plan_id)) => {
                enqueue_denied_mutation(
                    &mut guard,
                    request,
                    &reason,
                    severity,
                    (err_item_id.as_deref(), err_plan_id.as_deref()),
                );
                RustPlanGateDecision {
                    allowed: false,
                    reason: Some(reason),
                    is_exit_bypass: false,
                    derived_limit_price: None,
                    item_id: err_item_id,
                    plan_id: err_plan_id,
                    new_reserved_qty: None,
                    added_notional_usd: None,
                }
            }
        }
    }

    fn verify_reduce_only_capacity(
        request: &RustPlanGateOrderRequest,
        extra_batch_qty: Decimal,
    ) -> Result<(), String> {
        let Some(ref ctx) = request.reduce_only_ctx else {
            return Err(
                "REDUCE_ONLY_UNVERIFIED: reduce-only or exit order missing ReduceOnlyVerificationContext"
                    .to_string(),
            );
        };
        if request.quantity <= Decimal::ZERO {
            return Err("REDUCE_ONLY_NON_POSITIVE_QTY: quantity must be > 0".to_string());
        }
        if ctx.open_position_qty < Decimal::ZERO || ctx.reserved_same_side_qty < Decimal::ZERO {
            return Err(format!(
                "REDUCE_ONLY_OVERCOMMIT: negative capacity symbol={} open_position_qty={} reserved_same_side_qty={}",
                request.symbol, ctx.open_position_qty, ctx.reserved_same_side_qty
            ));
        }
        let available = (ctx.open_position_qty - ctx.reserved_same_side_qty).max(Decimal::ZERO);
        if extra_batch_qty + request.quantity > available {
            return Err(format!(
                "REDUCE_ONLY_OVERCOMMIT: symbol={} requested={} extra_batch={} available={}",
                request.symbol, request.quantity, extra_batch_qty, available
            ));
        }
        Ok(())
    }

    fn validate_reduce_only_batch_leg<'a>(
        guard: &mut PlanGateMemoryState,
        request: &'a RustPlanGateOrderRequest,
        batch_ro: &mut AHashMap<(String, String), (Decimal, AHashMap<String, Decimal>)>,
    ) -> Result<BatchLegValidation<'a>, String> {
        let key = (request.symbol.clone(), request.order_side.clone());
        let entry = batch_ro
            .entry(key)
            .or_insert_with(|| (Decimal::ZERO, AHashMap::new()));
        let group_opt = request
            .reduce_only_ctx
            .as_ref()
            .and_then(|c| c.batch_exclusion_group.as_deref())
            .map(str::trim)
            .filter(|g| !g.is_empty());
        let extra = match group_opt {
            Some(g) => {
                entry.0
                    + entry
                        .1
                        .iter()
                        .filter(|(k, _)| k.as_str() != g)
                        .map(|(_, v)| *v)
                        .sum::<Decimal>()
            }
            None => entry.0 + entry.1.values().copied().sum::<Decimal>(),
        };
        if let Err(reason) = Self::verify_reduce_only_capacity(request, extra) {
            let item_opt = guard.items_by_symbol.get(&request.symbol);
            let item_id_opt = item_opt.map(|i| i.item_id.clone());
            let plan_id_opt = item_opt.map(|i| i.plan_id.clone());
            enqueue_denied_mutation(
                guard,
                request,
                &reason,
                "WARN",
                (item_id_opt.as_deref(), plan_id_opt.as_deref()),
            );
            return Err(reason);
        }
        match group_opt {
            Some(g) => {
                entry
                    .1
                    .entry(g.to_string())
                    .and_modify(|m| *m = (*m).max(request.quantity))
                    .or_insert(request.quantity);
            }
            None => {
                entry.0 += request.quantity;
            }
        }
        let item_opt = guard.items_by_symbol.get(&request.symbol);
        Ok(BatchLegValidation::Bypass {
            client_order_id: request.client_order_id.as_str(),
            item_id: item_opt.map(|i| i.item_id.clone()),
            plan_id: item_opt.map(|i| i.plan_id.clone()),
        })
    }

    fn validate_batch_legs<'a>(
        guard: &mut PlanGateMemoryState,
        requests: &'a [RustPlanGateOrderRequest],
    ) -> Result<Vec<BatchLegValidation<'a>>, String> {
        let mut batch_added: AHashMap<String, Decimal> = AHashMap::new();
        let mut batch_ro: AHashMap<(String, String), (Decimal, AHashMap<String, Decimal>)> =
            AHashMap::new();
        let mut seen_cids: AHashSet<&str> = AHashSet::with_capacity(requests.len());
        let mut validated = Vec::with_capacity(requests.len());

        for request in requests {
            if request.intent_mode.is_exit_or_reduce_only() {
                validated.push(Self::validate_reduce_only_batch_leg(guard, request, &mut batch_ro)?);
                continue;
            }
            if !request.client_order_id.is_empty() && !seen_cids.insert(request.client_order_id.as_str()) {
                let item_opt = guard.items_by_symbol.get(&request.symbol);
                let item_id_opt = item_opt.map(|i| i.item_id.clone());
                let plan_id_opt = item_opt.map(|i| i.plan_id.clone());
                let reason = format!(
                    "DUPLICATE_CLIENT_ORDER_ID: duplicate entry client_order_id '{}' in batch",
                    request.client_order_id
                );
                enqueue_denied_mutation(
                    guard,
                    request,
                    &reason,
                    "WARN",
                    (item_id_opt.as_deref(), plan_id_opt.as_deref()),
                );
                return Err(reason);
            }
            let extra_qty = batch_added.get(&request.symbol).copied().unwrap_or(Decimal::ZERO);
            match validate_entry_request_locked(guard, request, extra_qty) {
                Ok(admission) => {
                    *batch_added.entry(request.symbol.clone()).or_insert(Decimal::ZERO) += request.quantity;
                    validated.push(BatchLegValidation::Admit(request, admission));
                }
                Err((reason, severity, err_item_id, err_plan_id)) => {
                    enqueue_denied_mutation(
                        guard,
                        request,
                        &reason,
                        severity,
                        (err_item_id.as_deref(), err_plan_id.as_deref()),
                    );
                    return Err(reason);
                }
            }
        }
        Ok(validated)
    }

    /// Evaluates a multi-leg batch (e.g., `SubmitOrderList`) using two-phase atomic check-then-reserve.
    ///
    /// # Errors
    ///
    /// Returns the denial reason for the first failing leg, leaving reservations unchanged.
    pub fn evaluate_and_reserve_batch(
        &self,
        requests: &[RustPlanGateOrderRequest],
    ) -> Result<Vec<RustPlanGateDecision>, String> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let mut guard = self.state.write();
        let validated = Self::validate_batch_legs(&mut guard, requests)?;
        let mut decisions = Vec::with_capacity(validated.len());
        for leg in validated {
            match leg {
                BatchLegValidation::Bypass {
                    client_order_id,
                    item_id,
                    plan_id,
                } => {
                    if !client_order_id.is_empty() {
                        guard.admitted_exit_cids.insert(client_order_id.to_string());
                    }
                    decisions.push(RustPlanGateDecision {
                        allowed: true,
                        reason: None,
                        is_exit_bypass: true,
                        derived_limit_price: None,
                        item_id,
                        plan_id,
                        new_reserved_qty: None,
                        added_notional_usd: None,
                    });
                }
                BatchLegValidation::Admit(req, admission) => {
                    decisions.push(commit_entry_admission_locked(&mut guard, req, admission));
                }
            }
        }
        Ok(decisions)
    }

    /// Validates an entry order modification (`!is_reduce_only`), denying upward quantity edits,
    /// freeze/outage/expiration states, and limit/trigger/stop-loss/budget violations.
    ///
    /// # Errors
    ///
    /// Returns the exact denial reason if the modification is prohibited.
    pub fn validate_entry_modify(&self, req: &EntryModifyRequest) -> Result<(), String> {
        validate_entry_modify_locked(&self.state.read(), req)
    }

    /// Idempotently rolls back the reservation previously recorded for `client_order_id`
    /// when a downstream `RiskEngine` check denies the order. Returns the released quantity.
    pub fn on_order_denied_rollback(&self, client_order_id: &str) -> Decimal {
        on_order_denied_rollback_locked(&mut self.state.write(), client_order_id)
    }

    /// Reconciles an active entry reservation downward when the venue confirms a quantity
    /// reduction (`OrderUpdated`), releasing `(prior_qty - new_qty)` back to symbol capacity.
    pub fn reconcile_order_updated(
        &self,
        client_order_id: &str,
        symbol: &str,
        new_qty: Decimal,
    ) -> Decimal {
        reconcile_order_updated_locked(&mut self.state.write(), client_order_id, symbol, new_qty)
    }

    /// Reconciles a terminal entry order (`Canceled | Expired | Rejected | Denied`) by
    /// removing it from `admitted_entry_reservations` and releasing only unfilled capacity.
    pub fn reconcile_terminal_order(
        &self,
        client_order_id: &str,
        symbol: &str,
        filled_qty: Decimal,
    ) -> Decimal {
        reconcile_terminal_order_locked(&mut self.state.write(), client_order_id, symbol, filled_qty)
    }

    /// Releases up to `quantity` for a specific `client_order_id`.
    pub fn release_order_reservation(
        &self,
        client_order_id: &str,
        symbol: &str,
        quantity: Decimal,
    ) -> Decimal {
        release_order_reservation_locked(
            &mut self.state.write(),
            client_order_id,
            symbol,
            quantity,
        )
    }

    /// Releases reserved entry quantity in $O(1)$ memory and enqueues an async DB update.
    pub fn release_reservation(&self, symbol: &str, quantity: Decimal) -> Decimal {
        if quantity <= Decimal::ZERO {
            return self.reserved_qty(symbol);
        }
        let mut guard = self.state.write();
        let updated = release_reservation_locked(&mut guard, symbol, quantity);
        if updated == Decimal::ZERO {
            guard.admitted_entry_reservations.retain(|_, (sym, _)| sym != symbol);
        }
        updated
    }

    /// Drains up to `max_items` pending JSON mutation payloads for async DB persistence.
    pub fn drain_pending_mutations(&self, max_items: usize) -> Vec<String> {
        drain_pending_mutations_locked(&mut self.state.write(), max_items)
    }
}
