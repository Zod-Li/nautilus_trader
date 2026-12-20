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

use nautilus_common::{cache::Cache, messages::execution::ModifyOrder};
use nautilus_model::{
    enums::{OrderSide, OrderType, PositionSide, TrailingOffsetType},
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

fn net_signed_open_position(cache: &Cache, instrument_id: &nautilus_model::identifiers::InstrumentId) -> Option<Decimal> {
    let open_positions = cache.positions_open(None, Some(instrument_id), None, None, None);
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

fn requires_naked_reduce_only_guard(order: &OrderAny) -> bool {
    let is_unparented_stop = order.parent_order_id().is_none()
        && matches!(
            order.order_type(),
            OrderType::StopMarket
                | OrderType::StopLimit
                | OrderType::TrailingStopMarket
                | OrderType::TrailingStopLimit
        );
    order.is_reduce_only()
        && (matches!(order.order_type(), OrderType::Market | OrderType::Limit | OrderType::MarketToLimit)
            || is_unparented_stop)
}

/// Validates unparented `reduce_only` exit orders against open/closed positions in `cache`.
///
/// # Errors
///
/// Returns a deterministic denial reason if the `reduce_only` exit exceeds or opposes the open
/// position or targets an already-closed position.
pub(crate) fn validate_naked_reduce_only_exit(
    cache: &Cache,
    order: &OrderAny,
) -> Result<(), &'static str> {
    if !requires_naked_reduce_only_guard(order) {
        return Ok(());
    }

    let instrument_id = order.instrument_id();
    if let Some(net_signed) = net_signed_open_position(cache, &instrument_id) {
        let order_qty = order.quantity().as_decimal();
        let valid_reduce = match order.order_side() {
            OrderSide::Sell => net_signed > Decimal::ZERO && order_qty <= net_signed,
            OrderSide::Buy => net_signed < Decimal::ZERO && order_qty <= net_signed.abs(),
        };
        return if valid_reduce {
            Ok(())
        } else {
            Err("REDUCE_ONLY_POSITION_MISMATCH: reduce_only exit order exceeds or opposes open position")
        };
    }
    if !cache
        .positions_closed(None, Some(&instrument_id), None, None, None)
        .is_empty()
    {
        return Err(
            "REDUCE_ONLY_POSITION_CLOSED: position already closed before reduce_only exit submission",
        );
    }
    Err("REDUCE_ONLY_NO_POSITION: no open position exists for reduce_only exit submission")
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
