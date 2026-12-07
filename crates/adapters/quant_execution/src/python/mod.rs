// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! Python (`PyO3`) bindings for `nautilus-quant-execution`.

#![expect(
    clippy::missing_errors_doc,
    reason = "errors documented on underlying Rust methods"
)]

use std::str::FromStr;

use nautilus_core::python::to_pyvalue_err;
use pyo3::prelude::*;
use rust_decimal::Decimal;

use crate::{
    engine::RustPlanGateEngine,
    guards::{PdtAccountGuardState, SecurityBorrowEligibility},
    models::{
        CANONICAL_EXIT_INTENTS, CANONICAL_EXIT_TAGS, DEFAULT_QUOTE_STALE_SECS,
        RustPlanGateDecision, RustPlanGateOrderRequest, RustPlanItemEnvelope, RustStopFloorPolicy,
    },
};

fn parse_dec(raw: &str, field_name: &str) -> PyResult<Decimal> {
    Decimal::from_str(raw.trim()).map_err(|e| {
        to_pyvalue_err(format!(
            "Invalid decimal for '{field_name}' ('{raw}'): {e}"
        ))
    })
}

fn parse_opt_dec(raw: Option<&str>, field_name: &str) -> PyResult<Option<Decimal>> {
    match raw {
        Some(s) if !s.trim().is_empty() => Ok(Some(parse_dec(s, field_name)?)),
        _ => Ok(None),
    }
}

#[pymethods]
impl RustPlanItemEnvelope {
    #[new]
    #[pyo3(signature = (
        item_id,
        plan_id,
        symbol,
        side,
        status,
        target_qty,
        approved_qty_cap,
        target_notional_usd,
        filled_qty,
        valid_until_ns,
        valid_until_iso,
        limit_collar_pct,
        limit_collar_atr,
        initial_stop_price = "0",
        max_risk_budget_usd = "0",
        daily_atr_14 = None,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        item_id: String,
        plan_id: String,
        symbol: String,
        side: String,
        status: String,
        target_qty: &str,
        approved_qty_cap: &str,
        target_notional_usd: &str,
        filled_qty: &str,
        valid_until_ns: i64,
        valid_until_iso: String,
        limit_collar_pct: &str,
        limit_collar_atr: &str,
        initial_stop_price: &str,
        max_risk_budget_usd: &str,
        daily_atr_14: Option<&str>,
    ) -> PyResult<Self> {
        Ok(Self {
            item_id,
            plan_id,
            symbol,
            side,
            status,
            target_qty: parse_dec(target_qty, "target_qty")?,
            approved_qty_cap: parse_dec(approved_qty_cap, "approved_qty_cap")?,
            target_notional_usd: parse_dec(target_notional_usd, "target_notional_usd")?,
            filled_qty: parse_dec(filled_qty, "filled_qty")?,
            valid_until_ns,
            valid_until_iso,
            limit_collar_pct: parse_dec(limit_collar_pct, "limit_collar_pct")?,
            limit_collar_atr: parse_dec(limit_collar_atr, "limit_collar_atr")?,
            initial_stop_price: parse_dec(initial_stop_price, "initial_stop_price")?,
            max_risk_budget_usd: parse_dec(max_risk_budget_usd, "max_risk_budget_usd")?,
            daily_atr_14: parse_opt_dec(daily_atr_14, "daily_atr_14")?,
            quote_stale_ns: 0,
        })
    }

    #[getter]
    fn item_id(&self) -> &str {
        &self.item_id
    }

    #[getter]
    fn plan_id(&self) -> &str {
        &self.plan_id
    }

    #[getter]
    fn symbol(&self) -> &str {
        &self.symbol
    }

    #[getter]
    fn side(&self) -> &str {
        &self.side
    }

    #[getter]
    fn status(&self) -> &str {
        &self.status
    }

    #[getter]
    fn daily_atr_14(&self) -> Option<String> {
        self.daily_atr_14.map(|d| d.to_string())
    }

    #[getter]
    fn quote_stale_ns(&self) -> u64 {
        self.quote_stale_ns
    }

    #[pyo3(name = "with_quote_stale_ns")]
    fn py_with_quote_stale_ns(&self, quote_stale_ns: u64) -> Self {
        self.clone().with_quote_stale_ns(quote_stale_ns)
    }
}

#[pymethods]
impl RustPlanGateOrderRequest {
    #[new]
    #[pyo3(signature = (
        client_order_id,
        strategy_id,
        instrument_id,
        symbol,
        venue,
        order_side,
        order_type,
        quantity,
        is_reduce_only,
        evaluation_ts_ns,
        evaluation_ts_iso,
        limit_price = None,
        reference_price = None,
        atr = None,
        collar_market_order = true,
        is_exit_intent = false,
        cache_open_entry_qty = "0",
        cache_filled_entry_qty = "0",
        stop_loss_price = None,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        client_order_id: String,
        strategy_id: String,
        instrument_id: String,
        symbol: String,
        venue: String,
        order_side: String,
        order_type: String,
        quantity: &str,
        is_reduce_only: bool,
        evaluation_ts_ns: i64,
        evaluation_ts_iso: String,
        limit_price: Option<&str>,
        reference_price: Option<&str>,
        atr: Option<&str>,
        collar_market_order: bool,
        is_exit_intent: bool,
        cache_open_entry_qty: &str,
        cache_filled_entry_qty: &str,
        stop_loss_price: Option<&str>,
    ) -> PyResult<Self> {
        Ok(Self {
            client_order_id,
            strategy_id,
            instrument_id,
            symbol,
            venue,
            order_side,
            order_type,
            quantity: parse_dec(quantity, "quantity")?,
            is_reduce_only,
            evaluation_ts_ns,
            evaluation_ts_iso,
            limit_price: parse_opt_dec(limit_price, "limit_price")?,
            reference_price: parse_opt_dec(reference_price, "reference_price")?,
            atr: parse_opt_dec(atr, "atr")?,
            collar_market_order,
            is_exit_intent,
            cache_open_entry_qty: parse_dec(cache_open_entry_qty, "cache_open_entry_qty")?,
            cache_filled_entry_qty: parse_dec(cache_filled_entry_qty, "cache_filled_entry_qty")?,
            stop_loss_price: parse_opt_dec(stop_loss_price, "stop_loss_price")?,
            stop_floor_policy: RustStopFloorPolicy::StrictPlanInitialStop,
        })
    }

    #[getter]
    fn stop_floor_policy(&self) -> RustStopFloorPolicy {
        self.stop_floor_policy
    }

    #[pyo3(name = "with_stop_floor_policy")]
    fn py_with_stop_floor_policy(&self, policy: RustStopFloorPolicy) -> Self {
        self.clone().with_stop_floor_policy(policy)
    }
}

#[pymethods]
impl RustPlanGateDecision {
    #[getter]
    fn allowed(&self) -> bool {
        self.allowed
    }

    #[getter]
    fn reason(&self) -> Option<&str> {
        self.reason.as_deref()
    }

    #[getter]
    fn is_exit_bypass(&self) -> bool {
        self.is_exit_bypass
    }

    #[getter]
    fn derived_limit_price(&self) -> Option<&str> {
        self.derived_limit_price.as_deref()
    }

    #[getter]
    fn item_id(&self) -> Option<&str> {
        self.item_id.as_deref()
    }

    #[getter]
    fn plan_id(&self) -> Option<&str> {
        self.plan_id.as_deref()
    }

    #[getter]
    fn new_reserved_qty(&self) -> Option<&str> {
        self.new_reserved_qty.as_deref()
    }

    #[getter]
    fn added_notional_usd(&self) -> Option<&str> {
        self.added_notional_usd.as_deref()
    }
}

#[pymethods]
impl RustPlanGateEngine {
    #[new]
    #[pyo3(signature = (entry_freeze = false, entry_freeze_reason = ""))]
    fn py_new(entry_freeze: bool, entry_freeze_reason: &str) -> Self {
        Self::new(entry_freeze, entry_freeze_reason.to_string())
    }

    #[pyo3(name = "set_entry_freeze")]
    #[pyo3(signature = (active, reason = ""))]
    fn py_set_entry_freeze(&self, active: bool, reason: &str) {
        self.set_entry_freeze(active, reason.to_string());
    }

    #[getter]
    #[pyo3(name = "entry_freeze")]
    fn py_entry_freeze(&self) -> bool {
        self.entry_freeze()
    }

    #[getter]
    #[pyo3(name = "entry_freeze_reason")]
    fn py_entry_freeze_reason(&self) -> String {
        self.entry_freeze_reason()
    }

    #[pyo3(name = "set_backend_unavailable")]
    #[pyo3(signature = (unavailable, reason = ""))]
    fn py_set_backend_unavailable(&self, unavailable: bool, reason: &str) {
        self.set_backend_unavailable(unavailable, reason.to_string());
    }

    #[getter]
    #[pyo3(name = "backend_unavailable")]
    fn py_backend_unavailable(&self) -> bool {
        self.backend_unavailable()
    }

    #[pyo3(name = "set_symbol_borrow_eligibility")]
    fn py_set_symbol_borrow_eligibility(&self, symbol: &str, shortable: bool, easy_to_borrow: bool) {
        self.set_symbol_borrow_eligibility(
            symbol,
            SecurityBorrowEligibility {
                shortable,
                easy_to_borrow,
            },
        );
    }

    #[pyo3(name = "set_pdt_account_state")]
    fn py_set_pdt_account_state(&self, day_trade_count: u32, equity_above_pdt_floor: bool) {
        self.set_pdt_account_state(PdtAccountGuardState {
            day_trade_count,
            equity_above_pdt_floor,
        });
    }

    #[pyo3(name = "upsert_plan_item")]
    #[pyo3(signature = (item, preserve_higher_reservation = false))]
    fn py_upsert_plan_item(&self, item: RustPlanItemEnvelope, preserve_higher_reservation: bool) {
        self.upsert_plan_item(item, preserve_higher_reservation);
    }

    #[pyo3(name = "remove_plan_item")]
    fn py_remove_plan_item(&self, symbol: &str) {
        self.remove_plan_item(symbol);
    }

    #[pyo3(name = "clear_plan_items")]
    fn py_clear_plan_items(&self) {
        self.clear_plan_items();
    }

    #[pyo3(name = "reserved_qty")]
    fn py_reserved_qty(&self, symbol: &str) -> String {
        self.reserved_qty(symbol).to_string()
    }

    #[pyo3(name = "evaluate_and_reserve")]
    fn py_evaluate_and_reserve(&self, request: &RustPlanGateOrderRequest) -> RustPlanGateDecision {
        self.evaluate_and_reserve(request)
    }

    #[pyo3(name = "release_reservation")]
    fn py_release_reservation(&self, symbol: &str, quantity: &str) -> PyResult<String> {
        let qty = parse_dec(quantity, "quantity")?;
        Ok(self.release_reservation(symbol, qty).to_string())
    }

    #[pyo3(name = "release_order_reservation")]
    fn py_release_order_reservation(
        &self,
        client_order_id: &str,
        symbol: &str,
        quantity: &str,
    ) -> PyResult<String> {
        let qty = parse_dec(quantity, "quantity")?;
        Ok(self
            .release_order_reservation(client_order_id, symbol, qty)
            .to_string())
    }

    #[pyo3(name = "reconcile_order_updated")]
    fn py_reconcile_order_updated(
        &self,
        client_order_id: &str,
        symbol: &str,
        new_qty: &str,
    ) -> PyResult<String> {
        let qty = parse_dec(new_qty, "new_qty")?;
        Ok(self
            .reconcile_order_updated(client_order_id, symbol, qty)
            .to_string())
    }

    #[pyo3(name = "reconcile_terminal_order")]
    fn py_reconcile_terminal_order(
        &self,
        client_order_id: &str,
        symbol: &str,
        filled_qty: &str,
    ) -> PyResult<String> {
        let qty = parse_dec(filled_qty, "filled_qty")?;
        Ok(self
            .reconcile_terminal_order(client_order_id, symbol, qty)
            .to_string())
    }

    #[pyo3(name = "has_admitted_reservation")]
    fn py_has_admitted_reservation(&self, client_order_id: &str) -> bool {
        self.has_admitted_reservation(client_order_id)
    }

    #[pyo3(name = "as_pre_trade_risk_gate")]
    fn py_as_pre_trade_risk_gate(&self) -> nautilus_risk::gate::PyPreTradeRiskGateHandle {
        nautilus_risk::gate::PyPreTradeRiskGateHandle(std::sync::Arc::new(self.clone()))
    }

    #[pyo3(name = "drain_pending_mutations")]
    #[pyo3(signature = (max_items = 256))]
    fn py_drain_pending_mutations(&self, max_items: usize) -> Vec<String> {
        self.drain_pending_mutations(max_items)
    }
}

/// Returns canonical exit `intent` strings shared with Python execution layers.
#[pyfunction]
#[must_use]
pub fn canonical_exit_intent_tags() -> Vec<&'static str> {
    CANONICAL_EXIT_INTENTS.to_vec()
}

/// Returns canonical exit order `tags` shared with Python execution layers.
#[pyfunction]
#[must_use]
pub fn canonical_exit_order_tags() -> Vec<&'static str> {
    CANONICAL_EXIT_TAGS.to_vec()
}

/// Returns the canonical default L1 quote staleness ceiling in seconds (`15`).
#[pyfunction]
#[must_use]
pub const fn default_quote_stale_secs() -> u64 {
    DEFAULT_QUOTE_STALE_SECS
}

/// Exposed through `nautilus_trader._libnautilus.quant_execution`.
#[pymodule]
pub fn quant_execution(_: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<RustPlanItemEnvelope>()?;
    m.add_class::<RustPlanGateOrderRequest>()?;
    m.add_class::<RustPlanGateDecision>()?;
    m.add_class::<RustPlanGateEngine>()?;
    m.add_class::<RustStopFloorPolicy>()?;
    m.add_function(wrap_pyfunction!(canonical_exit_intent_tags, m)?)?;
    m.add_function(wrap_pyfunction!(canonical_exit_order_tags, m)?)?;
    m.add_function(wrap_pyfunction!(default_quote_stale_secs, m)?)?;
    Ok(())
}
