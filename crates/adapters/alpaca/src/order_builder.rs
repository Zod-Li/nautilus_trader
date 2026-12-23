// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Pure request construction, multi-leg `OrderList` mapping (`Simple`/`OCO`/`OTO`/`Bracket`),
//! and fail-closed `reduce_only` exit position validation for `AlpacaExecutionClient`.

use std::collections::{HashMap, HashSet};

use nautilus_common::{cache::Cache, messages::execution::ModifyOrder};
use nautilus_model::{
    enums::{ContingencyType, OrderSide, OrderType, PositionSide, TrailingOffsetType},
    identifiers::{AccountId, ClientOrderId, InstrumentId, OrderListId},
    orders::{Order, OrderAny},
};
use rust_decimal::Decimal;

use crate::{
    common::enums::{AlpacaOrderClass, AlpacaOrderSide, AlpacaOrderType, AlpacaTimeInForce},
    error::{AlpacaError, AlpacaResult},
    http::models::{
        AlpacaOrderRequest, AlpacaOrderResponse, AlpacaReplaceOrderRequest, AlpacaStopLossSpec,
        AlpacaTakeProfitSpec,
    },
};

fn net_signed_open_position(
    cache: &Cache,
    instrument_id: &InstrumentId,
    account_id: AccountId,
) -> Option<Decimal> {
    let open_positions = cache.positions_open(None, Some(instrument_id), None, Some(&account_id), None);
    if open_positions.is_empty() {
        return None;
    }
    let mut net_signed = Decimal::ZERO;
    for pos in open_positions {
        match pos.side {
            PositionSide::Long => net_signed += pos.quantity.as_decimal(),
            PositionSide::Short => net_signed -= pos.quantity.as_decimal(),
            _ => {}
        }
    }
    Some(net_signed)
}

fn requires_reduce_only_guard(order: &OrderAny) -> bool {
    order.is_reduce_only()
        && matches!(
            order.order_type(),
            OrderType::Market
                | OrderType::Limit
                | OrderType::MarketToLimit
                | OrderType::StopMarket
                | OrderType::StopLimit
                | OrderType::TrailingStopMarket
                | OrderType::TrailingStopLimit
        )
}

fn is_shared_contingency(order: &OrderAny) -> bool {
    matches!(
        order.contingency_type(),
        Some(ContingencyType::Oco | ContingencyType::Ouo)
    )
}

fn is_mutually_shared_contingency(a: &OrderAny, b: &OrderAny) -> bool {
    if a.client_order_id() == b.client_order_id() {
        return false;
    }
    is_shared_contingency(a)
        && a.contingency_type() == b.contingency_type()
        && a.linked_order_ids()
            .is_some_and(|ids| ids.contains(&b.client_order_id()))
        && b.linked_order_ids()
            .is_some_and(|ids| ids.contains(&a.client_order_id()))
}

struct ReservedOrderFilter {
    side: OrderSide,
    account_id: AccountId,
    exclude_cid: ClientOrderId,
    exclude_order_list_id: Option<OrderListId>,
}

fn should_skip_reserved_order(open: &OrderAny, filter: &ReservedOrderFilter) -> bool {
    if open.client_order_id() == filter.exclude_cid || open.order_side() != filter.side {
        return true;
    }
    if let Some(ord_acc) = open.account_id()
        && ord_acc != filter.account_id
    {
        return true;
    }
    filter.exclude_order_list_id.is_some() && filter.exclude_order_list_id == open.order_list_id()
}

fn working_same_side_reserved_qty(
    cache: &Cache,
    instrument_id: &InstrumentId,
    filter: &ReservedOrderFilter,
) -> Decimal {
    let mut seen: HashSet<ClientOrderId> = HashSet::new();
    let mut collected = Vec::new();
    for ord in cache
        .orders_open(None, Some(instrument_id), None, None, None)
        .into_iter()
        .chain(cache.orders_inflight(None, Some(instrument_id), None, None, None))
    {
        if should_skip_reserved_order(&ord, filter) || !seen.insert(ord.client_order_id()) {
            continue;
        }
        if ord.leaves_qty().as_decimal() > Decimal::ZERO {
            collected.push(ord);
        }
    }
    let mut cliques: Vec<(Vec<&OrderAny>, Decimal)> = Vec::new();
    for ord in &collected {
        let ord_ref: &OrderAny = &**ord;
        let leaves = ord_ref.leaves_qty().as_decimal();
        if let Some((members, max_qty)) = cliques
            .iter_mut()
            .find(|(members, _)| members.iter().all(|m| is_mutually_shared_contingency(ord_ref, m)))
        {
            members.push(ord_ref);
            *max_qty = (*max_qty).max(leaves);
        } else {
            cliques.push((vec![ord_ref], leaves));
        }
    }
    cliques.into_iter().map(|(_, max_q)| max_q).sum()
}

fn available_exit_capacity(net_signed: Decimal, side: OrderSide, reserved: Decimal) -> Decimal {
    match side {
        OrderSide::Sell if net_signed > Decimal::ZERO => (net_signed - reserved).max(Decimal::ZERO),
        OrderSide::Buy if net_signed < Decimal::ZERO => (net_signed.abs() - reserved).max(Decimal::ZERO),
        _ => Decimal::ZERO,
    }
}

/// Validates every single `reduce_only` exit order against open/closed positions in `cache`
/// (with zero `parent_order_id` exemption), deducting deduplicated open + inflight same-side
/// working orders (`Oco | Ouo` grouped by `max`) to prevent oversell / short flips (`LRC-A R-2`).
///
/// # Errors
///
/// Returns a deterministic denial reason if the `reduce_only` exit exceeds available open position
/// capacity, opposes the open position, or targets an already-closed position.
pub(crate) fn validate_naked_reduce_only_exit(
    cache: &Cache,
    order: &OrderAny,
    client_account_id: AccountId,
) -> Result<(), &'static str> {
    if !requires_reduce_only_guard(order) {
        return Ok(());
    }
    let instrument_id = order.instrument_id();
    let account_id = order.account_id().unwrap_or(client_account_id);
    let Some(net_signed) = net_signed_open_position(cache, &instrument_id, account_id) else {
        let closed = cache.positions_closed(None, Some(&instrument_id), None, Some(&account_id), None);
        return Err(if closed.is_empty() {
            "REDUCE_ONLY_NO_POSITION: no open position exists for reduce_only exit submission"
        } else {
            "REDUCE_ONLY_POSITION_CLOSED: position already closed before reduce_only exit submission"
        });
    };
    let filter = ReservedOrderFilter {
        side: order.order_side(),
        account_id,
        exclude_cid: order.client_order_id(),
        exclude_order_list_id: order.order_list_id(),
    };
    let reserved = working_same_side_reserved_qty(cache, &instrument_id, &filter);
    let available = available_exit_capacity(net_signed, order.order_side(), reserved);
    if order.quantity().as_decimal() <= available {
        return Ok(());
    }
    Err(if reserved > Decimal::ZERO {
        "REDUCE_ONLY_OPEN_ORDER_OVERCOMMIT: reduce_only exit plus working same-side orders exceeds open position"
    } else {
        "REDUCE_ONLY_POSITION_MISMATCH: reduce_only exit order exceeds or opposes open position"
    })
}

fn is_exempt_oto_bracket_child(orders: &[OrderAny], child: &OrderAny) -> bool {
    if !matches!(orders.len(), 2 | 3) {
        return false;
    }
    let parent = &orders[0];
    !parent.is_reduce_only()
        && child.parent_order_id() == Some(parent.client_order_id())
        && child.order_side() != parent.order_side()
        && child.instrument_id() == parent.instrument_id()
        && child.quantity() == parent.quantity()
}

fn validate_two_leg_oco_shape(orders: &[OrderAny]) -> Result<(), &'static str> {
    if orders.len() != 2 {
        return Ok(());
    }
    let both_oco = orders[0].contingency_type() == Some(ContingencyType::Oco)
        && orders[1].contingency_type() == Some(ContingencyType::Oco);
    if !both_oco {
        return Ok(());
    }
    let valid_pair = orders[0].instrument_id() == orders[1].instrument_id()
        && orders[0].order_side() == orders[1].order_side()
        && orders[0].quantity() == orders[1].quantity();
    if valid_pair {
        Ok(())
    } else {
        Err("REDUCE_ONLY_OCO_MISMATCH: 2-leg OCO orders must share instrument, side, and equal quantity")
    }
}

fn validate_batch_capacity(
    cache: &Cache,
    orders: &[OrderAny],
    non_shared_by_key: HashMap<(InstrumentId, OrderSide, AccountId), Decimal>,
) -> Result<(), &'static str> {
    let Some(first) = orders.first() else {
        return Ok(());
    };
    let list_id = first.order_list_id();
    let first_cid = first.client_order_id();
    for ((instrument_id, side, account_id), batch_qty) in non_shared_by_key {
        let Some(net_signed) = net_signed_open_position(cache, &instrument_id, account_id) else {
            return Err("REDUCE_ONLY_NO_POSITION: no open position exists for reduce_only exit submission");
        };
        let filter = ReservedOrderFilter {
            side,
            account_id,
            exclude_cid: first_cid,
            exclude_order_list_id: list_id,
        };
        let reserved = working_same_side_reserved_qty(cache, &instrument_id, &filter);
        if batch_qty > available_exit_capacity(net_signed, side, reserved) {
            return Err("REDUCE_ONLY_OPEN_ORDER_OVERCOMMIT: batch reduce_only exits exceed available open position");
        }
    }
    Ok(())
}

/// Validates every `reduce_only` exit order within a submitted `OrderList`.
/// OTO/Bracket children are exempted ONLY when all 4 parent-match invariants hold;
/// 2-leg OCO pairs are never exempt and must share instrument, side, and quantity.
pub(crate) fn validate_order_list_reduce_only_exits(
    cache: &Cache,
    orders: &[OrderAny],
    client_account_id: AccountId,
) -> Result<(), &'static str> {
    validate_two_leg_oco_shape(orders)?;
    let mut non_shared_by_key: HashMap<(InstrumentId, OrderSide, AccountId), Decimal> = HashMap::new();
    for order in orders {
        if is_exempt_oto_bracket_child(orders, order) {
            continue;
        }
        validate_naked_reduce_only_exit(cache, order, client_account_id)?;
        if !requires_reduce_only_guard(order) || is_shared_contingency(order) {
            continue;
        }
        let eff_acc = order.account_id().unwrap_or(client_account_id);
        let key = (order.instrument_id(), order.order_side(), eff_acc);
        *non_shared_by_key.entry(key).or_insert(Decimal::ZERO) += order.quantity().as_decimal();
    }
    validate_batch_capacity(cache, orders, non_shared_by_key)
}

fn resolve_trailing_offsets(order: &OrderAny) -> AlpacaResult<(Option<Decimal>, Option<Decimal>)> {
    if order.order_type() != OrderType::TrailingStopMarket {
        return Ok((None, None));
    }
    let offset = order.trailing_offset().ok_or_else(|| {
        AlpacaError::Parse(format!(
            "trailing stop order {} requires a trailing_offset",
            order.client_order_id()
        ))
    })?;
    match order.trailing_offset_type() {
        Some(TrailingOffsetType::Price) | None => Ok((Some(offset), None)),
        Some(TrailingOffsetType::BasisPoints) => Ok((None, Some(offset / Decimal::from(100)))),
        Some(other) => Err(AlpacaError::UnsupportedOrderType(format!(
            "unsupported trailing_offset_type {other:?} for order {}",
            order.client_order_id()
        ))),
    }
}

/// Builds a single-leg [`AlpacaOrderRequest`] (`order_class: "simple"`).
///
/// # Errors
///
/// Returns [`AlpacaError`] if the order side, type, time-in-force, or trailing offset is unsupported.
pub fn build_single_order_request(order: &OrderAny) -> AlpacaResult<AlpacaOrderRequest> {
    let side = AlpacaOrderSide::try_from(order.order_side())?;
    let order_type = AlpacaOrderType::try_from(order.order_type())?;
    let time_in_force = AlpacaTimeInForce::try_from(order.time_in_force())?;
    let (trail_price, trail_percent) = resolve_trailing_offsets(order)?;

    Ok(AlpacaOrderRequest {
        symbol: order.instrument_id().symbol.as_str().to_string(),
        qty: order.quantity().as_decimal(),
        side,
        order_type,
        time_in_force,
        limit_price: order.price().map(|p| p.as_decimal()),
        stop_price: order.trigger_price().map(|p| p.as_decimal()),
        trail_price,
        trail_percent,
        extended_hours: false,
        client_order_id: order.client_order_id().as_str().to_string(),
        order_class: Some(AlpacaOrderClass::Simple),
        take_profit: None,
        stop_loss: None,
    })
}

fn extract_take_profit_spec(leg: &OrderAny) -> AlpacaResult<AlpacaTakeProfitSpec> {
    let limit_px = leg.price().ok_or_else(|| {
        AlpacaError::Parse(format!(
            "take-profit leg {} requires a limit price",
            leg.client_order_id()
        ))
    })?;
    Ok(AlpacaTakeProfitSpec {
        limit_price: limit_px.as_decimal(),
    })
}

fn extract_stop_loss_spec(leg: &OrderAny) -> AlpacaResult<AlpacaStopLossSpec> {
    let stop_px = leg.trigger_price().ok_or_else(|| {
        AlpacaError::Parse(format!(
            "stop-loss leg {} requires a trigger_price",
            leg.client_order_id()
        ))
    })?;
    Ok(AlpacaStopLossSpec {
        stop_price: stop_px.as_decimal(),
        limit_price: leg.price().map(|p| p.as_decimal()),
    })
}

fn split_tp_sl_legs<'a>(
    leg_a: &'a OrderAny,
    leg_b: &'a OrderAny,
    context: &str,
) -> AlpacaResult<(&'a OrderAny, &'a OrderAny)> {
    match (leg_a.order_type(), leg_b.order_type()) {
        (OrderType::Limit, OrderType::StopMarket | OrderType::StopLimit) => Ok((leg_a, leg_b)),
        (OrderType::StopMarket | OrderType::StopLimit, OrderType::Limit) => Ok((leg_b, leg_a)),
        (t1, t2) => Err(AlpacaError::Parse(format!(
            "{context} requires one Limit leg and one StopMarket/StopLimit leg, got ({t1}, {t2})"
        ))),
    }
}

fn build_oco_order_request(first: &OrderAny, second: &OrderAny) -> AlpacaResult<AlpacaOrderRequest> {
    if first.instrument_id() != second.instrument_id()
        || first.order_side() != second.order_side()
        || first.quantity() != second.quantity()
    {
        return Err(AlpacaError::Parse(format!(
            "OCO OrderList legs must share instrument_id, order_side, and quantity: ({}, {:?}, {}) vs ({}, {:?}, {})",
            first.instrument_id(),
            first.order_side(),
            first.quantity(),
            second.instrument_id(),
            second.order_side(),
            second.quantity(),
        )));
    }
    let (tp_leg, sl_leg) = split_tp_sl_legs(first, second, "OCO OrderList")?;
    let take_profit = extract_take_profit_spec(tp_leg)?;
    let stop_loss = extract_stop_loss_spec(sl_leg)?;
    Ok(AlpacaOrderRequest {
        symbol: tp_leg.instrument_id().symbol.as_str().to_string(),
        qty: tp_leg.quantity().as_decimal(),
        side: AlpacaOrderSide::try_from(first.order_side())?,
        order_type: AlpacaOrderType::Limit,
        time_in_force: AlpacaTimeInForce::try_from(first.time_in_force())?,
        limit_price: None,
        stop_price: None,
        trail_price: None,
        trail_percent: None,
        extended_hours: false,
        client_order_id: tp_leg.client_order_id().as_str().to_string(),
        order_class: Some(AlpacaOrderClass::Oco),
        take_profit: Some(take_profit),
        stop_loss: Some(stop_loss),
    })
}

fn build_oto_order_request(first: &OrderAny, second: &OrderAny) -> AlpacaResult<AlpacaOrderRequest> {
    let mut req = build_single_order_request(first)?;
    req.order_class = Some(AlpacaOrderClass::Oto);
    match second.order_type() {
        OrderType::Limit => req.take_profit = Some(extract_take_profit_spec(second)?),
        OrderType::StopMarket | OrderType::StopLimit => {
            if req.time_in_force == AlpacaTimeInForce::Day {
                return Err(AlpacaError::Parse(
                    "Alpaca DAY parent OTO with stop_loss is forbidden; submit a GTC protective stop"
                        .to_string(),
                ));
            }
            req.stop_loss = Some(extract_stop_loss_spec(second)?);
        }
        other => {
            return Err(AlpacaError::Parse(format!(
                "OTO child leg must be Limit, StopMarket, or StopLimit, got {other}"
            )));
        }
    }
    Ok(req)
}

fn build_bracket_order_request(
    parent: &OrderAny,
    leg_a: &OrderAny,
    leg_b: &OrderAny,
) -> AlpacaResult<AlpacaOrderRequest> {
    let (tp_leg, sl_leg) = split_tp_sl_legs(leg_a, leg_b, "Bracket OrderList child legs")?;
    let mut req = build_single_order_request(parent)?;
    if req.time_in_force == AlpacaTimeInForce::Day {
        return Err(AlpacaError::Parse(
            "Alpaca DAY parent Bracket with stop_loss is forbidden; submit a GTC protective stop"
                .to_string(),
        ));
    }
    req.order_class = Some(AlpacaOrderClass::Bracket);
    req.take_profit = Some(extract_take_profit_spec(tp_leg)?);
    req.stop_loss = Some(extract_stop_loss_spec(sl_leg)?);
    Ok(req)
}

/// Maps a 1..=3 leg Nautilus `OrderList` into an [`AlpacaOrderRequest`] (`Simple`/`OCO`/`OTO`/`Bracket`).
///
/// # Errors
///
/// Returns [`AlpacaError`] if leg count is outside `1..=3` or leg order types/prices are invalid.
pub fn build_order_list_request(orders: &[OrderAny]) -> AlpacaResult<AlpacaOrderRequest> {
    match orders.len() {
        1 => build_single_order_request(&orders[0]),
        2 if orders[0].order_side() == orders[1].order_side() => {
            build_oco_order_request(&orders[0], &orders[1])
        }
        2 => build_oto_order_request(&orders[0], &orders[1]),
        3 => build_bracket_order_request(&orders[0], &orders[1], &orders[2]),
        n => Err(AlpacaError::Parse(format!(
            "Alpaca OrderList supports 1..=3 orders (Simple/OCO/OTO/Bracket), got {n} orders"
        ))),
    }
}

/// Builds an [`AlpacaReplaceOrderRequest`] from a Nautilus [`ModifyOrder`] command.
#[must_use]
pub(crate) fn build_replace_order_request(cmd: &ModifyOrder) -> AlpacaReplaceOrderRequest {
    AlpacaReplaceOrderRequest {
        qty: cmd.quantity.map(|q| q.as_decimal()),
        time_in_force: None,
        limit_price: cmd.price.map(|p| p.as_decimal()),
        stop_price: cmd.trigger_price.map(|p| p.as_decimal()),
        trail: None,
        client_order_id: None,
    }
}

/// Matches a child order in an `OrderList` submission to an unused response leg index.
#[must_use]
pub(crate) fn match_order_list_child_leg_index(
    child_order: &OrderAny,
    idx: usize,
    top_idx: usize,
    resp_legs: &[AlpacaOrderResponse],
    used_leg_indices: &[bool],
) -> Option<usize> {
    let child_ot = child_order.order_type();
    if let Some((pos, _)) = resp_legs
        .iter()
        .enumerate()
        .find(|(leg_idx, leg)| !used_leg_indices[*leg_idx] && OrderType::from(leg.order_type) == child_ot)
    {
        return Some(pos);
    }
    let is_stop_child = matches!(
        child_ot,
        OrderType::StopMarket | OrderType::StopLimit | OrderType::TrailingStopMarket
    );
    if is_stop_child
        && let Some((pos, _)) = resp_legs.iter().enumerate().find(|(leg_idx, leg)| {
            !used_leg_indices[*leg_idx]
                && matches!(
                    leg.order_type,
                    AlpacaOrderType::Stop | AlpacaOrderType::StopLimit | AlpacaOrderType::TrailingStop
                )
        })
    {
        return Some(pos);
    }
    let fallback_idx = if idx > top_idx { idx - 1 } else { idx };
    if fallback_idx < resp_legs.len() && !used_leg_indices[fallback_idx] {
        return Some(fallback_idx);
    }
    resp_legs
        .iter()
        .enumerate()
        .find(|(leg_idx, _)| !used_leg_indices[*leg_idx])
        .map(|(leg_idx, _)| leg_idx)
}
