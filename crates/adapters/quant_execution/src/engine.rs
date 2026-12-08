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

    fn validate_batch_legs<'a>(
        guard: &mut PlanGateMemoryState,
        requests: &'a [RustPlanGateOrderRequest],
    ) -> Result<Vec<BatchLegValidation<'a>>, String> {
        let mut batch_added: AHashMap<String, Decimal> = AHashMap::new();
        let mut seen_cids: AHashSet<&str> = AHashSet::with_capacity(requests.len());
        let mut validated = Vec::with_capacity(requests.len());

        for request in requests {
            if request.intent_mode.is_exit_or_reduce_only() {
                let item_opt = guard.items_by_symbol.get(&request.symbol);
                validated.push(BatchLegValidation::Bypass {
                    client_order_id: request.client_order_id.as_str(),
                    item_id: item_opt.map(|i| i.item_id.clone()),
                    plan_id: item_opt.map(|i| i.plan_id.clone()),
                });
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

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use crate::models::{RustOrderIntentMode, RustStopFloorPolicy};

    use super::*;

    fn sample_envelope() -> RustPlanItemEnvelope {
        RustPlanItemEnvelope {
            item_id: "00000000-0000-0000-0000-000000000101".to_string(),
            plan_id: "00000000-0000-0000-0000-000000000202".to_string(),
            symbol: "NVDA".to_string(),
            side: "LONG".to_string(),
            status: "ARMED".to_string(),
            target_qty: dec!(100),
            approved_qty_cap: dec!(100),
            target_notional_usd: dec!(10000),
            filled_qty: dec!(0),
            valid_until_ns: 2_000_000_000_000_000_000,
            valid_until_iso: "2033-05-18T03:33:20+00:00".to_string(),
            limit_collar_pct: dec!(1.0),
            limit_collar_atr: dec!(0.5),
            initial_stop_price: dec!(95.00),
            max_risk_budget_usd: dec!(500.00),
            daily_atr_14: None,
            quote_stale_ns: 0,
        }
    }

    fn sample_request(qty: Decimal) -> RustPlanGateOrderRequest {
        RustPlanGateOrderRequest {
            client_order_id: "O-1".to_string(),
            strategy_id: "STRAT-1".to_string(),
            instrument_id: "NVDA.ALPACA".to_string(),
            symbol: "NVDA".to_string(),
            venue: "ALPACA".to_string(),
            order_side: "BUY".to_string(),
            order_type: "LIMIT".to_string(),
            quantity: qty,
            intent_mode: RustOrderIntentMode::EntryCollarMarket,
            evaluation_ts_ns: 1_700_000_000_000_000_000,
            evaluation_ts_iso: "2023-11-14T22:13:20+00:00".to_string(),
            limit_price: Some(dec!(100.50)),
            reference_price: Some(dec!(100.00)),
            atr: Some(dec!(2.0)),
            cache_open_entry_qty: dec!(0),
            cache_filled_entry_qty: dec!(0),
            stop_loss_price: Some(dec!(96.00)),
            stop_floor_policy: RustStopFloorPolicy::StrictPlanInitialStop,
        }
    }

    #[test]
    fn test_o1_admit_and_cap_enforcement() {
        let engine = RustPlanGateEngine::new(false, String::new());
        engine.upsert_plan_item(sample_envelope(), false);

        let d1 = engine.evaluate_and_reserve(&sample_request(dec!(60)));
        assert!(d1.allowed);
        assert_eq!(engine.reserved_qty("NVDA"), dec!(60));

        let mut req2 = sample_request(dec!(50));
        req2.client_order_id = "O-2".to_string();
        let d2 = engine.evaluate_and_reserve(&req2);
        assert!(!d2.allowed);
        assert!(d2.reason.unwrap().contains("QTY_CAP_EXCEEDED"));
        assert_eq!(engine.reserved_qty("NVDA"), dec!(60));

        let released = engine.release_reservation("NVDA", dec!(20));
        assert_eq!(released, dec!(40));

        let mut req3 = sample_request(dec!(50));
        req3.client_order_id = "O-3".to_string();
        let d3 = engine.evaluate_and_reserve(&req3);
        assert!(d3.allowed);
        assert_eq!(engine.reserved_qty("NVDA"), dec!(90));
        assert_eq!(engine.drain_pending_mutations(10).len(), 4);
    }

    #[test]
    fn test_exit_bypasses_freeze_and_outage() {
        let engine = RustPlanGateEngine::new(true, "manual freeze".to_string());
        engine.set_backend_unavailable(true, "db down".to_string());

        let mut req = sample_request(dec!(50));
        req.intent_mode = RustOrderIntentMode::ReduceOnlyOrder;
        let decision = engine.evaluate_and_reserve(&req);
        assert!(decision.allowed);
        assert!(decision.is_exit_bypass);
    }

    #[test]
    fn test_long_effective_stop_floor_scales_below_implied_ref_and_enforces_strict_above() {
        let engine = RustPlanGateEngine::new(false, String::new());
        // implied_plan_ref_price = 10000 / 100 = 100.00, initial_stop_price = 95.00 => max_plan_stop_dist = 5.00
        engine.upsert_plan_item(sample_envelope(), false);

        // 0. Default StrictPlanInitialStop rejects stop 76.00 < plan_item.initial_stop_price 95.00 even when ref=80.00
        let mut req_strict_reject = sample_request(dec!(20));
        req_strict_reject.reference_price = Some(dec!(80.00));
        req_strict_reject.limit_price = Some(dec!(80.20));
        req_strict_reject.stop_loss_price = Some(dec!(76.00));
        let d_strict_reject = engine.evaluate_and_reserve(&req_strict_reject);
        assert!(!d_strict_reject.allowed);
        assert!(d_strict_reject
            .reason
            .unwrap_or_default()
            .contains("STOP_LOSS_BELOW_PLAN_FLOOR"));

        // 1. Entry below implied_plan_ref_price (e.g. earlier backtest bar at 80.00) with CollarTranslatedDistance:
        // effective_stop_floor = max(0.01, 80.00 - 5.00) = 75.00
        let mut req_below_ok = sample_request(dec!(20));
        req_below_ok.stop_floor_policy = RustStopFloorPolicy::CollarTranslatedDistance;
        req_below_ok.reference_price = Some(dec!(80.00));
        req_below_ok.limit_price = Some(dec!(80.20));
        req_below_ok.stop_loss_price = Some(dec!(76.00));
        let d_below_ok = engine.evaluate_and_reserve(&req_below_ok);
        assert!(
            d_below_ok.allowed,
            "expected stop 76.00 >= effective_stop_floor 75.00 to be admitted, got {:?}",
            d_below_ok.reason
        );

        // 2. Entry at 80.00 with stop_loss_price = 74.50 (< 75.00 effective_stop_floor) must be denied
        let mut req_below_bad = sample_request(dec!(20));
        req_below_bad.client_order_id = "O-2".to_string();
        req_below_bad.stop_floor_policy = RustStopFloorPolicy::CollarTranslatedDistance;
        req_below_bad.reference_price = Some(dec!(80.00));
        req_below_bad.limit_price = Some(dec!(80.20));
        req_below_bad.stop_loss_price = Some(dec!(74.50));
        let d_below_bad = engine.evaluate_and_reserve(&req_below_bad);
        assert!(!d_below_bad.allowed);
        let reason_below_bad = d_below_bad.reason.unwrap_or_default();
        assert!(reason_below_bad.contains("STOP_LOSS_BELOW_PLAN_FLOOR"));
        assert!(reason_below_bad.contains("75"));

        // 3. Entry >= implied_plan_ref_price (100.20 >= 100.00):
        // effective_stop_floor remains strictly plan_item.initial_stop_price (95.00)
        let mut req_above_bad = sample_request(dec!(20));
        req_above_bad.client_order_id = "O-3".to_string();
        req_above_bad.stop_floor_policy = RustStopFloorPolicy::CollarTranslatedDistance;
        req_above_bad.reference_price = Some(dec!(100.20));
        req_above_bad.limit_price = Some(dec!(100.40));
        req_above_bad.stop_loss_price = Some(dec!(94.80));
        let d_above_bad = engine.evaluate_and_reserve(&req_above_bad);
        assert!(!d_above_bad.allowed);
        let reason_above_bad = d_above_bad.reason.unwrap_or_default();
        assert!(reason_above_bad.contains("STOP_LOSS_BELOW_PLAN_FLOOR"));
        assert!(reason_above_bad.contains("95.00"));
    }

    #[test]
    fn test_short_effective_stop_ceiling_scales_above_implied_ref_and_enforces_strict_below() {
        let engine = RustPlanGateEngine::new(false, String::new());
        let mut env = sample_envelope();
        env.side = "SHORT".to_string();
        // implied_plan_ref_price = 100.00, initial_stop_price = 105.00 => max_plan_stop_dist = 5.00
        env.initial_stop_price = dec!(105.00);
        engine.upsert_plan_item(env, false);

        // 0. Default StrictPlanInitialStop rejects SHORT stop 124.00 > plan_item.initial_stop_price 105.00
        let mut req_strict_reject = sample_request(dec!(20));
        req_strict_reject.order_side = "SELL".to_string();
        req_strict_reject.reference_price = Some(dec!(120.00));
        req_strict_reject.limit_price = Some(dec!(119.80));
        req_strict_reject.stop_loss_price = Some(dec!(124.00));
        let d_strict_reject = engine.evaluate_and_reserve(&req_strict_reject);
        assert!(!d_strict_reject.allowed);
        assert!(d_strict_reject
            .reason
            .unwrap_or_default()
            .contains("STOP_LOSS_ABOVE_PLAN_CEILING"));

        // 1. Entry above implied_plan_ref_price (120.00 > 100.00) with CollarTranslatedDistance:
        // effective_stop_ceiling = 120.00 + 5.00 = 125.00
        let mut req_above_ok = sample_request(dec!(20));
        req_above_ok.stop_floor_policy = RustStopFloorPolicy::CollarTranslatedDistance;
        req_above_ok.order_side = "SELL".to_string();
        req_above_ok.reference_price = Some(dec!(120.00));
        req_above_ok.limit_price = Some(dec!(119.80));
        req_above_ok.stop_loss_price = Some(dec!(124.00));
        let d_above_ok = engine.evaluate_and_reserve(&req_above_ok);
        assert!(
            d_above_ok.allowed,
            "expected SHORT stop 124.00 <= effective_stop_ceiling 125.00 to be admitted, got {:?}",
            d_above_ok.reason
        );

        // 2. Entry at 120.00 with stop_loss_price = 125.50 (> 125.00 effective_stop_ceiling) must be denied
        let mut req_above_bad = sample_request(dec!(20));
        req_above_bad.client_order_id = "O-2".to_string();
        req_above_bad.stop_floor_policy = RustStopFloorPolicy::CollarTranslatedDistance;
        req_above_bad.order_side = "SELL".to_string();
        req_above_bad.reference_price = Some(dec!(120.00));
        req_above_bad.limit_price = Some(dec!(119.80));
        req_above_bad.stop_loss_price = Some(dec!(125.50));
        let d_above_bad = engine.evaluate_and_reserve(&req_above_bad);
        assert!(!d_above_bad.allowed);
        let reason_above_bad = d_above_bad.reason.unwrap_or_default();
        assert!(reason_above_bad.contains("STOP_LOSS_ABOVE_PLAN_CEILING"));
        assert!(reason_above_bad.contains("125"));

        // 3. Entry <= implied_plan_ref_price (99.80 <= 100.00):
        // effective_stop_ceiling remains strictly plan_item.initial_stop_price (105.00)
        let mut req_below_bad = sample_request(dec!(20));
        req_below_bad.client_order_id = "O-3".to_string();
        req_below_bad.stop_floor_policy = RustStopFloorPolicy::CollarTranslatedDistance;
        req_below_bad.order_side = "SELL".to_string();
        req_below_bad.reference_price = Some(dec!(99.80));
        req_below_bad.limit_price = Some(dec!(99.60));
        req_below_bad.stop_loss_price = Some(dec!(105.20));
        let d_below_bad = engine.evaluate_and_reserve(&req_below_bad);
        assert!(!d_below_bad.allowed);
        let reason_below_bad = d_below_bad.reason.unwrap_or_default();
        assert!(reason_below_bad.contains("STOP_LOSS_ABOVE_PLAN_CEILING"));
        assert!(reason_below_bad.contains("105.00"));
    }

    #[test]
    fn test_release_reservation_tracks_notional_and_zeros_when_ref_price_differs() {
        let engine = RustPlanGateEngine::new(false, String::new());
        // Plan item implied ref price = 10000 / 100 = 100.00
        engine.upsert_plan_item(sample_envelope(), false);

        // Admit 60 shares at entry ref_price = 100.40 (added_notional = 6024.00 != 6000.00)
        let mut req = sample_request(dec!(60));
        req.reference_price = Some(dec!(100.40));
        req.limit_price = Some(dec!(100.50));
        let d1 = engine.evaluate_and_reserve(&req);
        assert!(d1.allowed);
        assert_eq!(d1.added_notional_usd.as_deref(), Some("6024.00"));
        assert_eq!(engine.reserved_qty("NVDA"), dec!(60));
        let _ = engine.drain_pending_mutations(10);

        // Simulate sync_from_db / upsert_plan_item with preserve_higher_reservation=true
        // where DB filled_qty is still 0 (or 60): reserved_notional_by_symbol must stay 6024.00
        engine.upsert_plan_item(sample_envelope(), true);
        {
            let guard = engine.state.read();
            assert_eq!(
                guard.reserved_notional_by_symbol.get("NVDA").copied(),
                Some(dec!(6024.00))
            );
        }

        // Partial release of 20 shares: proportional notional 6024.00 * (20/60) = 2008.00 released, 4016.00 remaining
        let rem_partial = engine.release_reservation("NVDA", dec!(20));
        assert_eq!(rem_partial, dec!(40));
        let mut_partial = engine.drain_pending_mutations(10);
        assert_eq!(mut_partial.len(), 1);
        let parsed_partial: serde_json::Value = serde_json::from_str(&mut_partial[0]).unwrap();
        assert_eq!(parsed_partial["kind"], "RELEASE_RESERVATION");
        assert_eq!(parsed_partial["new_reserved_qty"], "40");
        assert_eq!(parsed_partial["released_notional_usd"], "2008.00");

        // Full release of remaining 40 shares: releases remaining 4016.00 and resets reserved_notional_by_symbol to exact 0
        let rem_full = engine.release_reservation("NVDA", dec!(40));
        assert_eq!(rem_full, dec!(0));
        let mut_full = engine.drain_pending_mutations(10);
        assert_eq!(mut_full.len(), 1);
        let parsed_full: serde_json::Value = serde_json::from_str(&mut_full[0]).unwrap();
        assert_eq!(parsed_full["kind"], "RELEASE_RESERVATION");
        assert_eq!(parsed_full["new_reserved_qty"], "0");
        assert_eq!(parsed_full["released_notional_usd"], "4016.00");

        // Verify internal reserved_notional_by_symbol is exact 0 and item status reverted to ARMED
        {
            let guard = engine.state.read();
            assert_eq!(
                guard.reserved_notional_by_symbol.get("NVDA").copied(),
                Some(Decimal::ZERO)
            );
            assert_eq!(
                guard.items_by_symbol.get("NVDA").map(|i| i.status.as_str()),
                Some("ARMED")
            );
        }

        // Subsequent full-cap 100 share entry is admitted cleanly
        let mut req2 = sample_request(dec!(100));
        req2.client_order_id = "O-2".to_string();
        let d2 = engine.evaluate_and_reserve(&req2);
        assert!(d2.allowed);
        assert_eq!(engine.reserved_qty("NVDA"), dec!(100));
    }
}
