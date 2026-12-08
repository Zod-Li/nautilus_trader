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

//! Domain parser converting Alpaca `trade_updates` payloads into strongly typed
//! [`AlpacaExecutionUpdate`] domain events (`OrderStatusReport` + optional `FillReport`).

use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus, OrderType},
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;

use super::messages::{AlpacaTradeEventKind, AlpacaTradeUpdatePayload};
use crate::{
    error::{AlpacaError, AlpacaResult},
    fees::{AlpacaRegFeeSchedule, IncrementalFillFeeInput},
    http::parse::{
        decimal_to_price, decimal_to_quantity, parse_alpaca_trade_id, parse_order_status_report,
        parse_rfc3339_to_unix_nanos,
    },
};

/// Strongly typed domain execution update emitted by the Alpaca `trade_updates` WebSocket handler.
#[derive(Debug, Clone, PartialEq)]
pub struct AlpacaExecutionUpdate {
    /// Trade update lifecycle event kind (`New`, `Fill`, `PartialFill`, `Canceled`, `Expired`, `Rejected`, `Replaced`, `DoneForDay`).
    pub event_kind: AlpacaTradeEventKind,
    /// Client order ID.
    pub client_order_id: ClientOrderId,
    /// Venue order ID.
    pub venue_order_id: VenueOrderId,
    /// Prior venue order ID replaced by this order (`replaces`), when produced by `PATCH /v2/orders/{id}`.
    pub replaces: Option<VenueOrderId>,
    /// Instrument identifier.
    pub instrument_id: InstrumentId,
    /// Order side (`Buy` or `Sell`).
    pub order_side: OrderSide,
    /// Order type (`Market`, `Limit`, `StopMarket`, `StopLimit`, `TrailingStopMarket`).
    pub order_type: OrderType,
    /// Normalized Nautilus order status.
    pub order_status: OrderStatus,
    /// Total order quantity.
    pub order_qty: Quantity,
    /// Cumulative filled quantity (`cum_qty`).
    pub cum_qty: Quantity,
    /// Remaining open quantity (`leaves_qty`).
    pub leaves_qty: Quantity,
    /// Incremental fill quantity (`last_qty`) on `Fill` / `PartialFill` events.
    pub last_qty: Option<Quantity>,
    /// Incremental fill price (`last_px`) on `Fill` / `PartialFill` events.
    pub last_px: Option<Price>,
    /// Cumulative average fill price (`avg_px`) when available.
    pub avg_px: Option<Decimal>,
    /// Resulting position quantity after this execution event, if reported by Alpaca.
    pub position_qty: Option<Decimal>,
    /// Trade execution ID (`TradeId`) on `Fill` / `PartialFill` events.
    pub trade_id: Option<TradeId>,
    /// Event timestamp in UTC nanoseconds (`ts_event`).
    pub ts_event: UnixNanos,
    /// Local initialization timestamp in UTC nanoseconds (`ts_init`).
    pub ts_init: UnixNanos,
    /// Normalized Nautilus [`OrderStatusReport`].
    pub order_report: OrderStatusReport,
    /// Normalized Nautilus [`FillReport`] (populated on `Fill` and `PartialFill`).
    pub fill_report: Option<FillReport>,
}

fn compute_ws_fill_commission(
    payload: &AlpacaTradeUpdatePayload,
    order_side: OrderSide,
    raw_qty: Decimal,
    raw_px: Decimal,
) -> AlpacaResult<Money> {
    let prior_cum_qty = (payload.order.filled_qty - raw_qty).max(Decimal::ZERO);
    let prior_cum_notional = match payload.order.filled_avg_price {
        Some(avg) if prior_cum_qty > Decimal::ZERO => {
            (payload.order.filled_qty * avg - raw_qty * raw_px).max(Decimal::ZERO)
        }
        _ => prior_cum_qty * raw_px,
    };
    AlpacaRegFeeSchedule::default().compute_fill_money(IncrementalFillFeeInput {
        side: order_side,
        fill_qty: raw_qty,
        fill_px: raw_px,
        prior_cum_qty,
        prior_cum_notional,
    })
}

struct WsFillBuildContext {
    account_id: AccountId,
    instrument_id: InstrumentId,
    venue_order_id: VenueOrderId,
    client_order_id: ClientOrderId,
    order_side: OrderSide,
    order_type: OrderType,
    price_precision: u8,
    size_precision: u8,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
}

fn build_ws_fill_fields(
    payload: &AlpacaTradeUpdatePayload,
    ctx: &WsFillBuildContext,
) -> AlpacaResult<(Option<Quantity>, Option<Price>, Option<TradeId>, Option<FillReport>)> {
    let raw_qty = payload
        .qty
        .filter(|q| *q > Decimal::ZERO)
        .or_else(|| (payload.order.filled_qty > Decimal::ZERO).then_some(payload.order.filled_qty))
        .ok_or_else(|| {
            AlpacaError::Parse(format!(
                "trade_update {:?} for order {} missing positive fill qty",
                payload.event, ctx.venue_order_id
            ))
        })?;
    let raw_px = payload
        .price
        .filter(|p| *p > Decimal::ZERO)
        .or_else(|| payload.order.filled_avg_price.filter(|p| *p > Decimal::ZERO))
        .or_else(|| payload.order.limit_price.filter(|p| *p > Decimal::ZERO))
        .or_else(|| payload.order.stop_price.filter(|p| *p > Decimal::ZERO))
        .ok_or_else(|| {
            AlpacaError::Parse(format!(
                "trade_update {:?} for order {} missing positive fill price",
                payload.event, ctx.venue_order_id
            ))
        })?;

    let fill_qty = decimal_to_quantity(raw_qty, ctx.size_precision)?;
    let fill_px = decimal_to_price(raw_px, ctx.price_precision)?;
    let exec_trade_id = payload
        .execution_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|exec_id| parse_alpaca_trade_id("", exec_id))
        .transpose()?;
    let report_trade_id = match exec_trade_id {
        Some(tid) => tid,
        None => parse_alpaca_trade_id("", &format!("{}-{}", ctx.venue_order_id, ctx.ts_event.as_u64()))?,
    };
    let liquidity_side = match ctx.order_type {
        OrderType::Limit => LiquiditySide::Maker,
        _ => LiquiditySide::Taker,
    };
    let commission = compute_ws_fill_commission(payload, ctx.order_side, raw_qty, raw_px)?;
    let mut report = FillReport::new(
        ctx.account_id,
        ctx.instrument_id,
        ctx.venue_order_id,
        report_trade_id,
        ctx.order_side,
        fill_qty,
        fill_px,
        commission,
        liquidity_side,
        Some(ctx.client_order_id),
        None,
        ctx.ts_event,
        ctx.ts_init,
        Some(UUID4::new()),
    );
    report.avg_px = payload.order.filled_avg_price;

    Ok((Some(fill_qty), Some(fill_px), exec_trade_id, Some(report)))
}

const fn map_ws_event_status(event: AlpacaTradeEventKind, fallback: OrderStatus) -> OrderStatus {
    match event {
        AlpacaTradeEventKind::New
        | AlpacaTradeEventKind::Calculated
        | AlpacaTradeEventKind::Stopped
        | AlpacaTradeEventKind::Replaced => OrderStatus::Accepted,
        AlpacaTradeEventKind::Fill => OrderStatus::Filled,
        AlpacaTradeEventKind::PartialFill => OrderStatus::PartiallyFilled,
        AlpacaTradeEventKind::Canceled | AlpacaTradeEventKind::DoneForDay => OrderStatus::Canceled,
        AlpacaTradeEventKind::Expired => OrderStatus::Expired,
        AlpacaTradeEventKind::Rejected | AlpacaTradeEventKind::Suspended => OrderStatus::Rejected,
        AlpacaTradeEventKind::PendingNew => OrderStatus::Submitted,
        AlpacaTradeEventKind::PendingCancel => OrderStatus::PendingCancel,
        AlpacaTradeEventKind::PendingReplace => OrderStatus::PendingUpdate,
        _ => fallback,
    }
}

fn resolve_ws_client_order_id(
    payload: &AlpacaTradeUpdatePayload,
    order_report: &mut OrderStatusReport,
) -> AlpacaResult<ClientOrderId> {
    if let Some(cid) = order_report.client_order_id {
        return Ok(cid);
    }
    let fallback_id = payload.order.id.trim();
    if fallback_id.is_empty() {
        return Err(AlpacaError::Parse("trade_update order is missing client_order_id and id".to_string()));
    }
    let cid = ClientOrderId::new_checked(fallback_id)
        .map_err(|e| AlpacaError::Parse(format!("invalid fallback client_order_id '{fallback_id}': {e}")))?;
    order_report.client_order_id = Some(cid);
    Ok(cid)
}

fn resolve_ws_replace_lineage(
    payload: &AlpacaTradeUpdatePayload,
    order_report: &mut OrderStatusReport,
) -> Option<VenueOrderId> {
    let mut replaces = payload.order.replaces.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(VenueOrderId::new);
    if payload.event == AlpacaTradeEventKind::Replaced
        && let Some(replaced_by_str) = payload.order.replaced_by.as_deref().map(str::trim).filter(|s| !s.is_empty())
    {
        replaces = Some(order_report.venue_order_id);
        order_report.venue_order_id = VenueOrderId::new(replaced_by_str);
    }
    replaces
}

fn extract_non_fill_qty_px(
    payload: &AlpacaTradeUpdatePayload,
    size_precision: u8,
    price_precision: u8,
) -> AlpacaResult<(Option<Quantity>, Option<Price>, Option<TradeId>, Option<FillReport>)> {
    let opt_qty = payload.qty.filter(|q| *q > Decimal::ZERO).map(|q| decimal_to_quantity(q, size_precision)).transpose()?;
    let opt_px = payload.price.filter(|p| *p > Decimal::ZERO).map(|p| decimal_to_price(p, price_precision)).transpose()?;
    Ok((opt_qty, opt_px, None, None))
}

/// Parses an [`AlpacaTradeUpdatePayload`] into a validated [`AlpacaExecutionUpdate`].
///
/// # Errors
///
/// Returns [`AlpacaError`] if order identifiers, timestamps, or decimal prices/quantities are invalid,
/// or if a `Fill` / `PartialFill` frame is missing incremental fill price (`price`) or quantity (`qty`).
pub fn parse_trade_update_payload(
    payload: &AlpacaTradeUpdatePayload,
    account_id: AccountId,
    venue: &str,
    price_precision: u8,
    size_precision: u8,
    ts_init: UnixNanos,
) -> AlpacaResult<AlpacaExecutionUpdate> {
    let mut order_report = parse_order_status_report(&payload.order, account_id, venue, ts_init)?;
    let ts_event = match payload.timestamp.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(ts_str) => parse_rfc3339_to_unix_nanos(ts_str)?,
        None => order_report.ts_last,
    };
    order_report.ts_last = ts_event;
    order_report.order_status = map_ws_event_status(payload.event, order_report.order_status);

    let client_order_id = resolve_ws_client_order_id(payload, &mut order_report)?;
    let replaces = resolve_ws_replace_lineage(payload, &mut order_report);
    let (venue_order_id, instrument_id) = (order_report.venue_order_id, order_report.instrument_id);
    let (order_side, order_type) = (OrderSide::from(payload.order.side), order_report.order_type);
    let leaves_dec = (payload.order.qty.unwrap_or(payload.order.filled_qty) - payload.order.filled_qty).max(Decimal::ZERO);
    let leaves_qty = decimal_to_quantity(leaves_dec, size_precision)?;

    let (last_qty, last_px, trade_id, fill_report) = if matches!(payload.event, AlpacaTradeEventKind::Fill | AlpacaTradeEventKind::PartialFill) {
        let fill_ctx = WsFillBuildContext {
            account_id, instrument_id, venue_order_id, client_order_id,
            order_side, order_type, price_precision, size_precision, ts_event, ts_init,
        };
        build_ws_fill_fields(payload, &fill_ctx)?
    } else {
        extract_non_fill_qty_px(payload, size_precision, price_precision)?
    };

    Ok(AlpacaExecutionUpdate {
        event_kind: payload.event,
        client_order_id,
        venue_order_id,
        replaces,
        instrument_id,
        order_side,
        order_type,
        order_status: order_report.order_status,
        order_qty: order_report.quantity,
        cum_qty: order_report.filled_qty,
        leaves_qty,
        last_qty,
        last_px,
        avg_px: payload.order.filled_avg_price,
        position_qty: payload.position_qty,
        trade_id,
        ts_event,
        ts_init,
        order_report,
        fill_report,
    })
}
