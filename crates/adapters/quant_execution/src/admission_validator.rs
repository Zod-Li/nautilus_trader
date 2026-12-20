// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! Entry admission and entry modification invariant validation for `RustPlanGateEngine`.

use rust_decimal::Decimal;

use crate::{
    guards::{
        EntryRiskBudgetInput, StopLossCheckInput, check_entry_risk_budget,
        check_optional_entry_guards, validate_entry_stop_loss_price,
    },
    models::{
        EntryModifyRequest, ModifyOrderDeltas, RustPlanGateOrderRequest, RustPlanItemEnvelope,
        RustStopFloorPolicy,
    },
    reservation_ledger::{EntryDenial, PlanGateMemoryState, ValidatedEntryAdmission},
};

pub(crate) const ADMISSIBLE_STATUSES: [&str; 3] = ["ARMED", "TRIGGERED", "PARTIALLY_FILLED"];

fn format_freeze_error(guard: &PlanGateMemoryState) -> String {
    if guard.entry_freeze_reason.is_empty() {
        "ENTRY_FREEZE_ACTIVE: global ENTRY_FREEZE is active".to_string()
    } else {
        format!(
            "ENTRY_FREEZE_ACTIVE: global ENTRY_FREEZE is active ({})",
            guard.entry_freeze_reason
        )
    }
}

fn check_collar_bound(
    side: &str,
    price_label: &str,
    price: Decimal,
    worst_limit_px: Decimal,
    ref_price: Decimal,
) -> Result<(), String> {
    if side.eq_ignore_ascii_case("LONG") && price > worst_limit_px {
        return Err(format!(
            "COLLAR_LIMIT_VIOLATION: BUY {price_label} ({price}) exceeds worst_limit_price ({worst_limit_px}) from reference_price ({ref_price})"
        ));
    }
    if side.eq_ignore_ascii_case("SHORT") && price < worst_limit_px {
        return Err(format!(
            "COLLAR_LIMIT_VIOLATION: SELL {price_label} ({price}) below worst_limit_price ({worst_limit_px}) from reference_price ({ref_price})"
        ));
    }
    Ok(())
}

fn implied_plan_reference_price(plan_item: &RustPlanItemEnvelope) -> Decimal {
    if plan_item.target_qty > Decimal::ZERO {
        plan_item.target_notional_usd / plan_item.target_qty
    } else {
        Decimal::ZERO
    }
}

fn check_modify_qty_and_trigger(deltas: &ModifyOrderDeltas) -> Result<(), String> {
    if let Some(nq) = deltas.new_qty {
        if nq > deltas.current_qty {
            return Err("ENTRY_UPWARD_MODIFY_PROHIBITED".to_string());
        }
        if nq <= Decimal::ZERO {
            return Err(format!(
                "INVALID_QUANTITY: order quantity must be > 0, got {nq}"
            ));
        }
    }
    if let Some(trig_px) = deltas.new_trigger_price
        && trig_px <= Decimal::ZERO
    {
        return Err(format!(
            "INVALID_TRIGGER_PRICE: trigger_price ({trig_px}) must be > 0"
        ));
    }
    Ok(())
}

fn require_admissible_modify_item<'a>(
    guard: &'a PlanGateMemoryState,
    req: &EntryModifyRequest,
) -> Result<&'a RustPlanItemEnvelope, String> {
    if guard.backend_unavailable {
        return Err(format!(
            "BACKEND_UNAVAILABLE: {}",
            guard.backend_unavailable_reason
        ));
    }
    if guard.entry_freeze {
        return Err(format_freeze_error(guard));
    }
    let Some(plan_item) = guard.items_by_symbol.get(&req.symbol) else {
        return Err(format!(
            "NO_LOCKED_PLAN_ITEM: no LOCKED PlanItemContract found for symbol {}",
            req.symbol
        ));
    };
    if !ADMISSIBLE_STATUSES.contains(&plan_item.status.as_str()) {
        return Err(format!(
            "PLAN_ITEM_STATUS_NOT_ADMISSIBLE: PlanItem {} for {} has status '{}' (must be in ('ARMED', 'TRIGGERED', 'PARTIALLY_FILLED'))",
            plan_item.item_id, req.symbol, plan_item.status
        ));
    }
    if plan_item.valid_until_ns <= 0
        || req.market_ctx.evaluation_ts_ns <= 0
        || req.market_ctx.evaluation_ts_ns > plan_item.valid_until_ns
    {
        return Err(format!(
            "PLAN_ITEM_EXPIRED: invalid or expired evaluation_ts ({}, ns={}) / valid_until ({}, ns={})",
            req.market_ctx.evaluation_ts_iso,
            req.market_ctx.evaluation_ts_ns,
            plan_item.valid_until_iso,
            plan_item.valid_until_ns
        ));
    }
    Ok(plan_item)
}

fn check_modify_price_collars(
    plan_item: &RustPlanItemEnvelope,
    deltas: &ModifyOrderDeltas,
    ref_price: Decimal,
    worst_limit_px: Decimal,
) -> Result<(), String> {
    if let Some(limit_px) = deltas.new_limit_price {
        if limit_px <= Decimal::ZERO {
            return Err(format!(
                "INVALID_LIMIT_PRICE: limit_price ({limit_px}) must be > 0"
            ));
        }
        check_collar_bound(
            &plan_item.side,
            "limit_price",
            limit_px,
            worst_limit_px,
            ref_price,
        )?;
    }
    if let Some(trig_px) = deltas.new_trigger_price {
        check_collar_bound(
            &plan_item.side,
            "trigger_price",
            trig_px,
            worst_limit_px,
            ref_price,
        )?;
    }
    Ok(())
}

fn check_modify_risk_budget(
    guard: &PlanGateMemoryState,
    req: &EntryModifyRequest,
    plan_item: &RustPlanItemEnvelope,
    worst_limit_px: Decimal,
    ref_price: Decimal,
) -> Result<(), String> {
    let implied_plan_ref_price = implied_plan_reference_price(plan_item);
    let effective_limit_px = req.deltas.new_limit_price.or(req.deltas.current_limit_price);
    let eff_stop_px = req
        .market_ctx
        .stop_loss_price
        .or((plan_item.initial_stop_price > Decimal::ZERO).then_some(plan_item.initial_stop_price));
    let budget_check_px_opt = effective_limit_px
        .filter(|px| *px > Decimal::ZERO)
        .or_else(|| (ref_price > Decimal::ZERO).then_some(ref_price));
    let Some((stop_px, check_px)) = eff_stop_px
        .zip(budget_check_px_opt)
        .filter(|_| plan_item.max_risk_budget_usd > Decimal::ZERO)
    else {
        return Ok(());
    };
    let eff_order_qty = req.deltas.new_qty.unwrap_or(req.deltas.current_qty);
    let sym_reserved = guard
        .reserved_qty_by_symbol
        .get(&req.symbol)
        .copied()
        .unwrap_or(Decimal::ZERO);
    let qty_reduction = (req.deltas.current_qty - eff_order_qty).max(Decimal::ZERO);
    let projected_qty = sym_reserved.saturating_sub(qty_reduction).max(eff_order_qty);
    let collar_allowance = (worst_limit_px - ref_price).abs() + Decimal::new(1, 2);
    let budget_ref_price = if implied_plan_ref_price > Decimal::ZERO
        && (implied_plan_ref_price - check_px).abs() <= collar_allowance
    {
        implied_plan_ref_price
    } else {
        check_px
    };
    let trade_risk_usd = (budget_ref_price - stop_px).abs() * projected_qty;
    if trade_risk_usd > plan_item.max_risk_budget_usd {
        return Err(format!(
            "RISK_BUDGET_EXCEEDED: single-trade risk (|{budget_ref_price} - {stop_px}| * {projected_qty} = {trade_risk_usd}) exceeds max_risk_budget_usd ({})",
            plan_item.max_risk_budget_usd
        ));
    }
    Ok(())
}

pub(crate) fn validate_entry_modify_locked(
    guard: &PlanGateMemoryState,
    req: &EntryModifyRequest,
) -> Result<(), String> {
    check_modify_qty_and_trigger(&req.deltas)?;
    let plan_item = require_admissible_modify_item(guard, req)?;
    if req.deltas.new_limit_price.is_none()
        && req.deltas.new_trigger_price.is_none()
        && req.market_ctx.stop_loss_price.is_none()
        && req.deltas.new_qty.is_none()
    {
        return Ok(());
    }
    let implied_plan_ref_price = implied_plan_reference_price(plan_item);
    let ref_price = req
        .market_ctx
        .reference_price
        .unwrap_or(implied_plan_ref_price);
    if ref_price <= Decimal::ZERO {
        return Err(format!(
            "INVALID_REFERENCE_PRICE: reference_price must be > 0, got {ref_price}"
        ));
    }
    let worst_limit_px = plan_item.compute_worst_limit_price(ref_price, req.market_ctx.atr);
    check_modify_price_collars(plan_item, &req.deltas, ref_price, worst_limit_px)?;
    let entry_ref_price = req
        .deltas
        .new_limit_price
        .or(req.deltas.current_limit_price)
        .filter(|px| *px > Decimal::ZERO)
        .unwrap_or(ref_price);
    if let Some(stop_px) = req.market_ctx.stop_loss_price {
        validate_entry_stop_loss_price(StopLossCheckInput {
            side: &plan_item.side,
            stop_px,
            entry_ref_price,
            implied_plan_ref_price,
            initial_stop_price: plan_item.initial_stop_price,
            policy: RustStopFloorPolicy::StrictPlanInitialStop,
        })?;
    }
    check_modify_risk_budget(guard, req, plan_item, worst_limit_px, ref_price)
}

fn require_admissible_entry_item<'a>(
    guard: &'a PlanGateMemoryState,
    request: &RustPlanGateOrderRequest,
) -> Result<(&'a RustPlanItemEnvelope, Option<String>, Option<String>), EntryDenial> {
    let item_opt = guard.items_by_symbol.get(&request.symbol);
    let item_id_opt = item_opt.map(|i| i.item_id.clone());
    let plan_id_opt = item_opt.map(|i| i.plan_id.clone());
    if guard.backend_unavailable {
        let reason = format!("BACKEND_UNAVAILABLE: {}", guard.backend_unavailable_reason);
        return Err((reason, "CRITICAL", item_id_opt, plan_id_opt));
    }
    if guard.entry_freeze {
        return Err((format_freeze_error(guard), "CRITICAL", item_id_opt, plan_id_opt));
    }
    let Some(plan_item) = item_opt else {
        let reason = format!(
            "NO_LOCKED_PLAN_ITEM: no LOCKED PlanItemContract found for symbol {}",
            request.symbol
        );
        return Err((reason, "WARN", None, None));
    };
    if !ADMISSIBLE_STATUSES.contains(&plan_item.status.as_str()) {
        let reason = format!(
            "PLAN_ITEM_STATUS_NOT_ADMISSIBLE: PlanItem {} for {} has status '{}' (must be in ('ARMED', 'TRIGGERED', 'PARTIALLY_FILLED'))",
            plan_item.item_id, request.symbol, plan_item.status
        );
        return Err((reason, "WARN", item_id_opt, plan_id_opt));
    }
    if let Some(owner) = guard
        .owner_strategy_by_symbol
        .get(&request.symbol.trim().to_ascii_uppercase())
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        && request.strategy_id.trim() != owner
    {
        let reason = format!(
            "STRATEGY_OWNER_MISMATCH: strategy_id '{}' does not own symbol {} (expected '{}')",
            request.strategy_id, request.symbol, owner
        );
        return Err((reason, "WARN", item_id_opt, plan_id_opt));
    }
    if plan_item.valid_until_ns <= 0
        || request.evaluation_ts_ns <= 0
        || request.evaluation_ts_ns > plan_item.valid_until_ns
    {
        let reason = format!(
            "PLAN_ITEM_EXPIRED: invalid or expired evaluation_ts ({}, ns={}) / valid_until ({}, ns={})",
            request.evaluation_ts_iso,
            request.evaluation_ts_ns,
            plan_item.valid_until_iso,
            plan_item.valid_until_ns
        );
        return Err((reason, "WARN", item_id_opt, plan_id_opt));
    }
    Ok((plan_item, item_id_opt, plan_id_opt))
}

fn check_entry_side_and_qty(
    guard: &PlanGateMemoryState,
    request: &RustPlanGateOrderRequest,
    plan_item: &RustPlanItemEnvelope,
    extra_reserved_qty: Decimal,
    ids: (&Option<String>, &Option<String>),
) -> Result<Decimal, EntryDenial> {
    let expected_side = if plan_item.side.eq_ignore_ascii_case("LONG") {
        "BUY"
    } else {
        "SELL"
    };
    let normalized_req_side = if request.order_side.contains("BUY") {
        "BUY"
    } else if request.order_side.contains("SELL") {
        "SELL"
    } else {
        request.order_side.as_str()
    };
    if normalized_req_side != expected_side {
        let reason = format!(
            "SIDE_MISMATCH: order side {} does not match plan side '{}'",
            request.order_side, plan_item.side
        );
        return Err((reason, "WARN", ids.0.clone(), ids.1.clone()));
    }
    check_optional_entry_guards(
        &request.symbol,
        &plan_item.side,
        &guard.borrow_eligibility_by_symbol,
        guard.pdt_account_state,
    )
    .map_err(|reason| (reason, "WARN", ids.0.clone(), ids.1.clone()))?;
    if request.quantity <= Decimal::ZERO {
        let reason = format!("INVALID_QUANTITY: order quantity must be > 0, got {}", request.quantity);
        return Err((reason, "WARN", ids.0.clone(), ids.1.clone()));
    }
    if !request.client_order_id.is_empty()
        && guard.admitted_entry_reservations.contains_key(&request.client_order_id)
    {
        let reason = format!(
            "DUPLICATE_CLIENT_ORDER_ID: entry reservation already exists for '{}'",
            request.client_order_id
        );
        return Err((reason, "WARN", ids.0.clone(), ids.1.clone()));
    }
    let prior_reserved = guard
        .reserved_qty_by_symbol
        .get(&request.symbol)
        .copied()
        .unwrap_or(plan_item.filled_qty);
    let cache_total = request.cache_filled_entry_qty + request.cache_open_entry_qty;
    let effective_prior_qty = prior_reserved.max(cache_total) + extra_reserved_qty;
    let projected_total_qty = effective_prior_qty + request.quantity;
    if projected_total_qty > plan_item.approved_qty_cap {
        let reason = format!(
            "QTY_CAP_EXCEEDED: order_qty ({}) + prior_qty ({}) = {} > approved_qty_cap ({})",
            request.quantity, effective_prior_qty, projected_total_qty, plan_item.approved_qty_cap
        );
        return Err((reason, "WARN", ids.0.clone(), ids.1.clone()));
    }
    Ok(projected_total_qty)
}

fn check_entry_collar_price(
    request: &RustPlanGateOrderRequest,
    plan_item: &RustPlanItemEnvelope,
    ref_price: Decimal,
    worst_limit_px: Decimal,
) -> Result<Option<String>, String> {
    if let Some(limit_px) = request.limit_price {
        if limit_px <= Decimal::ZERO {
            return Err(format!("INVALID_LIMIT_PRICE: limit_price ({limit_px}) must be > 0"));
        }
        check_collar_bound(&plan_item.side, "limit_price", limit_px, worst_limit_px, ref_price)?;
        return Ok(None);
    }
    if request.intent_mode.allows_collar_market_entry() {
        return Ok(Some(worst_limit_px.to_string()));
    }
    Err(format!(
        "UNCOLLARED_MARKET_ENTRY_DENIED: uncollared {} entry orders are prohibited; supply an explicit collared limit price or enable collar_market_orders",
        request.order_type
    ))
}

pub(crate) fn validate_entry_request_locked(
    guard: &PlanGateMemoryState,
    request: &RustPlanGateOrderRequest,
    extra_reserved_qty: Decimal,
) -> Result<ValidatedEntryAdmission, EntryDenial> {
    let (plan_item, item_id_opt, plan_id_opt) = require_admissible_entry_item(guard, request)?;
    let projected_total_qty = check_entry_side_and_qty(
        guard,
        request,
        plan_item,
        extra_reserved_qty,
        (&item_id_opt, &plan_id_opt),
    )?;

    let implied_plan_ref_price = implied_plan_reference_price(plan_item);
    let ref_price = request.reference_price.unwrap_or(implied_plan_ref_price);
    if ref_price <= Decimal::ZERO {
        let reason = format!("INVALID_REFERENCE_PRICE: reference_price must be > 0, got {ref_price}");
        return Err((reason, "WARN", item_id_opt, plan_id_opt));
    }

    let worst_limit_px = plan_item.compute_worst_limit_price(ref_price, request.atr);
    let derived_limit_price = check_entry_collar_price(request, plan_item, ref_price, worst_limit_px)
        .map_err(|reason| (reason, "WARN", item_id_opt.clone(), plan_id_opt.clone()))?;

    let entry_ref_price = if ref_price > Decimal::ZERO {
        ref_price
    } else {
        request.limit_price.filter(|px| *px > Decimal::ZERO).unwrap_or(Decimal::ZERO)
    };
    if let Some(stop_px) = request.stop_loss_price {
        validate_entry_stop_loss_price(StopLossCheckInput {
            side: &plan_item.side,
            stop_px,
            entry_ref_price,
            implied_plan_ref_price,
            initial_stop_price: plan_item.initial_stop_price,
            policy: request.stop_floor_policy,
        })
        .map_err(|reason| (reason, "WARN", item_id_opt.clone(), plan_id_opt.clone()))?;
    }

    check_entry_risk_budget(EntryRiskBudgetInput {
        request_stop_px: request.stop_loss_price,
        initial_stop_price: plan_item.initial_stop_price,
        max_risk_budget_usd: plan_item.max_risk_budget_usd,
        entry_ref_price,
        implied_plan_ref_price,
        worst_limit_px,
        ref_price,
        projected_total_qty,
    })
    .map_err(|reason| (reason, "WARN", item_id_opt, plan_id_opt))?;

    Ok(ValidatedEntryAdmission {
        item_id: plan_item.item_id.clone(),
        plan_id: plan_item.plan_id.clone(),
        derived_limit_price,
        ref_price,
        projected_total_qty,
    })
}
