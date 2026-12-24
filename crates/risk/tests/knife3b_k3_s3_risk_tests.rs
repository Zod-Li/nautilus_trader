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

//! Blind-TDD integration tests for Knife #3B `K3-S3` (`P1-09` & `P2-08`) in `nautilus-risk`:
//! 1. Cross-command `PositionQtyReservation` prevents overselling before `OrderSubmitted` hits `Cache`.
//! 2. `SubmitOrderList` with OCO legs (`ContingencyType::Oco`) reserves `max(leg_qty)` once, not sum.
//! 3. Leak-free reservation release across all three paths:
//!    (a) terminal order events in `RiskEngine::process` (`Denied`/`Rejected`/`Canceled`/`Expired`/`Filled`),
//!    (b) promotion to `Cache` without double-counting,
//!    (c) `RiskEngine::reset()`.
//! 4. `linked_oto_entry_capacity_raw`:
//!    - standalone `SubmitOrder` with `parent_order_id` on 0 position gets 0 capacity (denied);
//!    - `SubmitOrderList` OTO parent `Buy 100` + two non-OCO/non-OUO `Sell 100` children rejects 2nd child;
//!    - `SubmitOrderList` OTO parent `Buy 100` + two OCO `Sell 100` children allows both;
//!    - `ModifyOrder` on one OTO child deducts sibling in-flight/reserved usage.

use std::{cell::RefCell, rc::Rc};

use ahash::{AHashMap, AHashSet};
use nautilus_common::{
    cache::Cache,
    clock::{Clock, VirtualClock},
    messages::execution::{BatchModifyOrders, ModifyOrder, SubmitOrder, SubmitOrderList, TradingCommand},
    msgbus::{
        self, MessagingSwitchboard,
        stubs::{TypedIntoMessageSavingHandler, get_typed_into_message_saving_handler},
    },
    throttler::RateLimit,
};
use nautilus_core::{DurationNanos, UUID4, UnixNanos};
use nautilus_model::{
    accounts::{Account, AccountAny, stubs::cash_account},
    enums::{ContingencyType, LiquiditySide, OmsType, OrderSide, OrderType, TimeInForce},
    events::{
        OrderAccepted, OrderCanceled, OrderDenied, OrderEventAny, OrderExpired,
        OrderFilled, OrderModifyRejected, OrderRejected, OrderSubmitted, OrderUpdated,
        account::stubs::cash_account_state_million_usd,
    },
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, OrderListId, PositionId, Symbol, TradeId,
        VenueOrderId,
        stubs::{client_id_binance, strategy_id_ema_cross, trader_id},
    },
    instruments::{Equity, Instrument, InstrumentAny},
    orders::{Order, OrderAny, OrderList, OrderTestBuilder},
    position::Position,
    types::{Currency, Money, Price, Quantity},
};
use nautilus_portfolio::Portfolio;
use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};
use ustr::Ustr;

fn register_process_handler() -> TypedIntoMessageSavingHandler<OrderEventAny> {
    let (handler, saving_handler) =
        get_typed_into_message_saving_handler::<OrderEventAny>(Some(Ustr::from("ExecEngine.process")));
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
    saving_handler
}

fn register_execute_handler() -> TypedIntoMessageSavingHandler<TradingCommand> {
    let (handler, saving_handler) = get_typed_into_message_saving_handler::<TradingCommand>(Some(
        Ustr::from("ExecEngine.queue_execute"),
    ));
    msgbus::register_trading_command_endpoint(
        MessagingSwitchboard::exec_engine_queue_execute(),
        handler,
    );
    saving_handler
}

fn build_risk_engine(cache: Cache) -> RiskEngine {
    let cache = Rc::new(RefCell::new(cache));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let portfolio = Portfolio::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        None,
    );
    let config = RiskEngineConfig {
        debug: false,
        bypass: false,
        max_order_submit: RateLimit::new(1000, DurationNanos::new(1_000_000_000)),
        max_order_modify: RateLimit::new(1000, DurationNanos::new(1_000_000_000)),
        max_notional_per_order: AHashMap::new(),
        full_position_exit_venues: AHashSet::new(),
    };
    RiskEngine::new(config, portfolio, clock, cache)
}

fn setup_no_quote_equity_cache() -> (Cache, InstrumentAny, AccountId) {
    let instrument = InstrumentAny::Equity(
        Equity::builder()
            .instrument_id(InstrumentId::from("AAPL.SIM"))
            .raw_symbol(Symbol::from("AAPL"))
            .currency(Currency::USD())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .lot_size(Quantity::from("1"))
            .min_quantity(Quantity::from("1"))
            .ts_event(UnixNanos::from(1_700_000_000_000_000_000u64))
            .ts_init(UnixNanos::from(1_700_000_000_000_000_000u64))
            .build()
            .unwrap(),
    );
    let acct = cash_account(cash_account_state_million_usd(
        "1000000 USD",
        "0 USD",
        "1000000 USD",
    ));
    let account_id = acct.id();
    let mut cache = Cache::default();
    cache.add_instrument(instrument.clone()).unwrap();
    cache.add_account(AccountAny::Cash(acct)).unwrap();
    (cache, instrument, account_id)
}

fn add_open_long_position(
    cache: &mut Cache,
    instrument: &InstrumentAny,
    account_id: AccountId,
    qty: &str,
) {
    let fill = OrderFilled::new(
        trader_id(),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("CID-POS-OPEN"),
        VenueOrderId::from("VEN-POS-OPEN"),
        account_id,
        TradeId::from("TRD-POS-OPEN"),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from(qty),
        Price::from("150.00"),
        Currency::USD(),
        LiquiditySide::Taker,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        false,
        Some(PositionId::from("POS-AAPL-1")),
        Some(Money::from("0.00 USD")),
        None,
    );
    let pos = Position::new(instrument, fill);
    cache
        .add_position(&pos, OmsType::Netting)
        .expect("add_position");
}

fn make_reduce_only_sell_limit(
    instrument_id: InstrumentId,
    cid: &str,
    qty: &str,
    price: &str,
    contingency: Option<ContingencyType>,
    order_list_id: Option<OrderListId>,
    linked: Option<Vec<ClientOrderId>>,
    parent: Option<ClientOrderId>,
) -> OrderAny {
    let mut binding = OrderTestBuilder::new(OrderType::Limit);
    let mut b = binding
        .instrument_id(instrument_id)
        .client_order_id(ClientOrderId::from(cid))
        .side(OrderSide::Sell)
        .quantity(Quantity::from(qty))
        .price(Price::from(price))
        .time_in_force(TimeInForce::Gtc)
        .reduce_only(true);
    if let Some(ct) = contingency {
        b = b.contingency_type(ct);
    }
    if let Some(olid) = order_list_id {
        b = b.order_list_id(olid);
    }
    if let Some(lo) = linked {
        b = b.linked_order_ids(lo);
    }
    if let Some(pid) = parent {
        b = b.parent_order_id(pid);
    }
    b.build()
}

fn make_reduce_only_sell_stop(
    instrument_id: InstrumentId,
    cid: &str,
    qty: &str,
    trigger: &str,
    contingency: Option<ContingencyType>,
    order_list_id: Option<OrderListId>,
    linked: Option<Vec<ClientOrderId>>,
    parent: Option<ClientOrderId>,
) -> OrderAny {
    let mut binding = OrderTestBuilder::new(OrderType::StopMarket);
    let mut b = binding
        .instrument_id(instrument_id)
        .client_order_id(ClientOrderId::from(cid))
        .side(OrderSide::Sell)
        .quantity(Quantity::from(qty))
        .trigger_price(Price::from(trigger))
        .time_in_force(TimeInForce::Gtc)
        .reduce_only(true);
    if let Some(ct) = contingency {
        b = b.contingency_type(ct);
    }
    if let Some(olid) = order_list_id {
        b = b.order_list_id(olid);
    }
    if let Some(lo) = linked {
        b = b.linked_order_ids(lo);
    }
    if let Some(pid) = parent {
        b = b.parent_order_id(pid);
    }
    b.build()
}

fn submit_order(risk_engine: &mut RiskEngine, order: OrderAny) {
    risk_engine
        .cache()
        .borrow_mut()
        .add_order(order.clone(), None, Some(client_id_binance()), false)
        .unwrap();
    let cmd = SubmitOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        order.instrument_id(),
        order.client_order_id(),
        order.init_event().clone(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
    );
    risk_engine.execute(TradingCommand::SubmitOrder(cmd));
}

fn submit_order_list(
    risk_engine: &mut RiskEngine,
    instrument_id: InstrumentId,
    list_id: OrderListId,
    orders: Vec<OrderAny>,
) {
    let cids: Vec<ClientOrderId> = orders.iter().map(|o| o.client_order_id()).collect();
    let order_list = OrderList::new(
        list_id,
        instrument_id,
        strategy_id_ema_cross(),
        cids,
        UnixNanos::from(1_700_000_000_000_000_000u64),
    );
    {
        let mut cache = risk_engine.cache().borrow_mut();
        for o in &orders {
            cache
                .add_order(o.clone(), None, Some(client_id_binance()), false)
                .unwrap();
        }
        cache.add_order_list(order_list.clone()).unwrap();
    }
    let cmd = SubmitOrderList::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        order_list,
        orders.iter().map(|o| o.init_event().clone()).collect(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
    );
    risk_engine.execute(TradingCommand::SubmitOrderList(cmd));
}

fn count_denied_for(events: &[OrderEventAny], cid: &str) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, OrderEventAny::Denied(d) if d.client_order_id == ClientOrderId::from(cid)))
        .count()
}

fn transition_order_to_submitted_and_accepted(
    risk_engine: &mut RiskEngine,
    account_id: AccountId,
    cid: &str,
) {
    let c = ClientOrderId::from(cid);
    let (tid, sid, iid) = {
        let cache = risk_engine.cache().borrow();
        let o = cache.order(&c).expect("order in cache");
        (o.trader_id(), o.strategy_id(), o.instrument_id())
    };
    let sub_ev = OrderEventAny::Submitted(OrderSubmitted::new(
        tid,
        sid,
        iid,
        c,
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
    ));
    {
        let mut cache = risk_engine.cache().borrow_mut();
        cache.update_order(&sub_ev).unwrap();
    }
    let acc_ev = OrderEventAny::Accepted(OrderAccepted::new(
        tid,
        sid,
        iid,
        c,
        VenueOrderId::from(format!("VEN-{cid}").as_str()),
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
    ));
    {
        let mut cache = risk_engine.cache().borrow_mut();
        cache.update_order(&acc_ev).unwrap();
    }
}

#[test]
fn test_k3_s3_cross_command_position_qty_reservation_blocks_oversell_before_cache_submit() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut risk_engine = build_risk_engine(cache);

    // First reduce-only sell 60 (OrderSubmitted NOT yet in Cache) -> allowed & reserves 60
    let o1 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-RES-1",
        "60",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, o1);
    assert_eq!(execute_handler.get_messages().len(), 1);
    assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-RES-1"), 0);

    // Second back-to-back reduce-only sell 60 BEFORE first hits Cache -> MUST be denied (60+60 > 100)
    let o2 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-RES-2",
        "60",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, o2);
    assert_eq!(execute_handler.get_messages().len(), 1);
    assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-RES-2"), 1);

    // Third sell 40 fits exact remaining capacity (60 + 40 == 100) -> allowed
    let o3 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-RES-3",
        "40",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, o3);
    assert_eq!(execute_handler.get_messages().len(), 2);
    assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-RES-3"), 0);

    // Fourth sell 1 exceeds capacity (60 + 40 + 1 > 100) -> denied
    let o4 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-RES-4",
        "1",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, o4);
    assert_eq!(execute_handler.get_messages().len(), 2);
    assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-RES-4"), 1);
}

#[test]
fn test_k3_s3_oco_list_reserves_max_leg_qty_once_not_sum() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut risk_engine = build_risk_engine(cache);

    // Asymmetric OCO list: Sell 70 TP + Sell 40 SL -> reserves max(70, 40) = 70 (NOT 110!)
    let oco_id = OrderListId::from("OL-K3S3-OCO-1");
    let tp = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-OCO-TP",
        "70",
        "165.00",
        Some(ContingencyType::Oco),
        Some(oco_id),
        Some(vec![ClientOrderId::from("K3S3-OCO-SL")]),
        None,
    );
    let sl = make_reduce_only_sell_stop(
        instrument.id(),
        "K3S3-OCO-SL",
        "40",
        "140.00",
        Some(ContingencyType::Oco),
        Some(oco_id),
        Some(vec![ClientOrderId::from("K3S3-OCO-TP")]),
        None,
    );
    submit_order_list(&mut risk_engine, instrument.id(), oco_id, vec![tp, sl]);
    assert_eq!(execute_handler.get_messages().len(), 1);
    assert!(process_handler.get_messages().is_empty());

    // Remaining unreserved qty = 100 - 70 = 30 -> Sell 31 MUST be denied, Sell 30 MUST pass
    let over = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-OCO-OVER",
        "31",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, over);
    assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-OCO-OVER"), 1);

    let fit = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-OCO-FIT",
        "30",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, fit);
    assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-OCO-FIT"), 0);
    assert_eq!(execute_handler.get_messages().len(), 2);
}

#[test]
fn test_k3_s3_reservation_release_all_three_paths_no_leak() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut risk_engine = build_risk_engine(cache);

    // Path (a): Release via RiskEngine::process on all 5 terminal events
    for (idx, kind) in ["denied", "rejected", "canceled", "expired", "filled"]
        .iter()
        .enumerate()
    {
        let cid_str = format!("K3S3-REL-{idx}");
        let order = make_reduce_only_sell_limit(
            instrument.id(),
            &cid_str,
            "80",
            "155.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut risk_engine, order.clone());
        let cid = order.client_order_id();
        let ev = match *kind {
            "denied" => OrderEventAny::Denied(OrderDenied::new(
                trader_id(),
                strategy_id_ema_cross(),
                instrument.id(),
                cid,
                Ustr::from("test denied"),
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
            )),
            "rejected" => OrderEventAny::Rejected(OrderRejected::new(
                trader_id(),
                strategy_id_ema_cross(),
                instrument.id(),
                cid,
                account_id,
                Ustr::from("test rejected"),
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                false,
            )),
            "canceled" => OrderEventAny::Canceled(OrderCanceled::new(
                trader_id(),
                strategy_id_ema_cross(),
                instrument.id(),
                cid,
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                None,
                Some(account_id),
                None,
            )),
            "expired" => OrderEventAny::Expired(OrderExpired::new(
                trader_id(),
                strategy_id_ema_cross(),
                instrument.id(),
                cid,
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                None,
                Some(account_id),
            )),
            "filled" => OrderEventAny::Filled(OrderFilled::new(
                trader_id(),
                strategy_id_ema_cross(),
                instrument.id(),
                cid,
                VenueOrderId::from(format!("VEN-REL-{idx}").as_str()),
                account_id,
                TradeId::from(format!("TRD-REL-{idx}").as_str()),
                OrderSide::Sell,
                OrderType::Limit,
                Quantity::from("80"),
                Price::from("155.00"),
                Currency::USD(),
                LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                Some(PositionId::from("POS-AAPL-1")),
                Some(Money::from("0.00 USD")),
                None,
            )),
            _ => unreachable!(),
        };
        risk_engine.process(ev);

        // Immediately verify full 100 capacity is freed (not stuck at 20)
        let probe_cid = format!("K3S3-REL-PROBE-{idx}");
        let probe = make_reduce_only_sell_limit(
            instrument.id(),
            &probe_cid,
            "100",
            "155.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut risk_engine, probe);
        assert_eq!(
            count_denied_for(&process_handler.get_messages(), &probe_cid),
            0,
            "reservation must be released after terminal event '{kind}'"
        );
        // Release the probe reservation via Canceled so next iteration starts clean
        risk_engine.process(OrderEventAny::Canceled(OrderCanceled::new(
            trader_id(),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from(probe_cid.as_str()),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            None,
            Some(account_id),
            None,
        )));
    }

    // Path (b): Order enters Cache (Submitted/Accepted) -> MUST NOT double-count with reservation!
    let cached_ord = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-CACHE-PROMOTE",
        "60",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, cached_ord);
    transition_order_to_submitted_and_accepted(&mut risk_engine, account_id, "K3S3-CACHE-PROMOTE");

    // With 60 now in Cache as Accepted, remaining capacity MUST be 40 (NOT 100 - 60 - 60 = 0!)
    let rem_fit = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-CACHE-FIT-40",
        "40",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut risk_engine, rem_fit);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-CACHE-FIT-40"),
        0,
        "promoted cache order must not double-count against reservation"
    );

    // Path (c): RiskEngine::reset() clears all in-flight reservations
    let (mut cache2, inst2, acct2) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache2, &inst2, acct2, "100");
    let mut engine2 = build_risk_engine(cache2);
    let pre_reset = make_reduce_only_sell_limit(
        inst2.id(),
        "K3S3-PRE-RESET",
        "80",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine2, pre_reset);
    let exec_before = execute_handler.get_messages().len();
    engine2.reset();

    let post_reset = make_reduce_only_sell_limit(
        inst2.id(),
        "K3S3-POST-RESET",
        "100",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine2, post_reset);
    assert_eq!(execute_handler.get_messages().len(), exec_before + 1);
    assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-POST-RESET"), 0);
}

#[test]
fn test_k3_s3_linked_oto_entry_capacity_standalone_non_oco_oco_and_modify() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();

    // 4a. Zero position + standalone SubmitOrder carrying parent_order_id -> 0 capacity -> DENIED
    {
        let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
        // Put an open Buy 100 parent order in cache, but submit the child as a standalone SubmitOrder
        let parent_ord = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from("K3S3-STANDALONE-P"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .price(Price::from("150.00"))
            .time_in_force(TimeInForce::Gtc)
            .contingency_type(ContingencyType::Oto)
            .linked_order_ids(vec![ClientOrderId::from("K3S3-STANDALONE-CHILD")])
            .build();
        cache
            .add_order(parent_ord, None, Some(client_id_binance()), false)
            .unwrap();
        let mut engine = build_risk_engine(cache);
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-STANDALONE-P");

        let standalone_child = make_reduce_only_sell_stop(
            instrument.id(),
            "K3S3-STANDALONE-CHILD",
            "50",
            "140.00",
            None,
            None,
            None,
            Some(ClientOrderId::from("K3S3-STANDALONE-P")),
        );
        submit_order(&mut engine, standalone_child);
        assert_eq!(
            count_denied_for(&process_handler.get_messages(), "K3S3-STANDALONE-CHILD"),
            1,
            "standalone SubmitOrder with parent_order_id on 0 position must be denied"
        );
    }

    // 4b. SubmitOrderList OTO parent Buy 100 + TWO non-OCO/non-OUO Sell 100 children -> 2nd child DENIED
    {
        let (cache, instrument, _account_id) = setup_no_quote_equity_cache();
        let mut engine = build_risk_engine(cache);
        let olid = OrderListId::from("OL-K3S3-OTO-NONOCO");
        let parent = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from("K3S3-OTO-P1"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .price(Price::from("150.00"))
            .time_in_force(TimeInForce::Gtc)
            .contingency_type(ContingencyType::Oto)
            .order_list_id(olid)
            .linked_order_ids(vec![
                ClientOrderId::from("K3S3-OTO-C1"),
                ClientOrderId::from("K3S3-OTO-C2"),
            ])
            .build();
        let c1 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-OTO-C1",
            "100",
            "165.00",
            None,
            Some(olid),
            None,
            Some(ClientOrderId::from("K3S3-OTO-P1")),
        );
        let c2 = make_reduce_only_sell_stop(
            instrument.id(),
            "K3S3-OTO-C2",
            "100",
            "140.00",
            None,
            Some(olid),
            None,
            Some(ClientOrderId::from("K3S3-OTO-P1")),
        );
        let exec_before = execute_handler.get_messages().len();
        submit_order_list(&mut engine, instrument.id(), olid, vec![parent, c1, c2]);
        assert_eq!(
            execute_handler.get_messages().len(),
            exec_before,
            "OTO list with two non-OCO Sell 100 children must be denied (cannot double-borrow parent qty)"
        );
        assert!(
            count_denied_for(&process_handler.get_messages(), "K3S3-OTO-C2") >= 1,
            "second non-OCO child must be denied"
        );
    }

    // 4c. SubmitOrderList OTO parent Buy 100 + TWO OCO Sell 100 children -> BOTH pass!
    {
        let (cache, instrument, _account_id) = setup_no_quote_equity_cache();
        let mut engine = build_risk_engine(cache);
        let olid = OrderListId::from("OL-K3S3-OTO-OCO");
        let parent = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from("K3S3-BRK-P"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .price(Price::from("150.00"))
            .time_in_force(TimeInForce::Gtc)
            .contingency_type(ContingencyType::Oto)
            .order_list_id(olid)
            .linked_order_ids(vec![
                ClientOrderId::from("K3S3-BRK-TP"),
                ClientOrderId::from("K3S3-BRK-SL"),
            ])
            .build();
        let tp = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-BRK-TP",
            "100",
            "165.00",
            Some(ContingencyType::Oco),
            Some(olid),
            Some(vec![ClientOrderId::from("K3S3-BRK-SL")]),
            Some(ClientOrderId::from("K3S3-BRK-P")),
        );
        let sl = make_reduce_only_sell_stop(
            instrument.id(),
            "K3S3-BRK-SL",
            "100",
            "140.00",
            Some(ContingencyType::Oco),
            Some(olid),
            Some(vec![ClientOrderId::from("K3S3-BRK-TP")]),
            Some(ClientOrderId::from("K3S3-BRK-P")),
        );
        let exec_before = execute_handler.get_messages().len();
        submit_order_list(&mut engine, instrument.id(), olid, vec![parent, tp, sl]);
        assert_eq!(
            execute_handler.get_messages().len(),
            exec_before + 1,
            "OTO parent Buy 100 + two OCO Sell 100 legs must pass"
        );
        assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-BRK-TP"), 0);
        assert_eq!(count_denied_for(&process_handler.get_messages(), "K3S3-BRK-SL"), 0);
    }

    // 4d. ModifyOrder on one OTO child MUST deduct non-OCO sibling usage (60 + 40 OK, 60 + 45 DENIED)
    {
        let (cache, instrument, account_id) = setup_no_quote_equity_cache();
        let mut engine = build_risk_engine(cache);
        let olid = OrderListId::from("OL-K3S3-OTO-MOD");
        let parent = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from("K3S3-MOD-P"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .price(Price::from("150.00"))
            .time_in_force(TimeInForce::Gtc)
            .contingency_type(ContingencyType::Oto)
            .order_list_id(olid)
            .linked_order_ids(vec![
                ClientOrderId::from("K3S3-MOD-SIB1"),
                ClientOrderId::from("K3S3-MOD-SIB2"),
            ])
            .build();
        let sib1 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-MOD-SIB1",
            "60",
            "165.00",
            None,
            Some(olid),
            None,
            Some(ClientOrderId::from("K3S3-MOD-P")),
        );
        let sib2 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-MOD-SIB2",
            "30",
            "170.00",
            None,
            Some(olid),
            None,
            Some(ClientOrderId::from("K3S3-MOD-P")),
        );
        let exec_before = execute_handler.get_messages().len();
        submit_order_list(&mut engine, instrument.id(), olid, vec![parent, sib1, sib2]);
        assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

        // Transition all 3 orders into open Accepted state in Cache
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-MOD-P");
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-MOD-SIB1");
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-MOD-SIB2");

        // Modify sib2 from 30 -> 45 (60 + 45 = 105 > 100) -> MUST be rejected/denied!
        let exec_pre_over = execute_handler.get_messages().len();
        let proc_pre_over = process_handler.get_messages().len();
        let mod_over = ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-MOD-SIB2"),
            Some(VenueOrderId::from("VEN-K3S3-MOD-SIB2")),
            Some(Quantity::from("45")),
            Some(Price::from("170.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        engine.execute(TradingCommand::ModifyOrder(mod_over));
        assert_eq!(
            execute_handler.get_messages().len(),
            exec_pre_over,
            "ModifyOrder increasing OTO child past (parent_qty - sibling_qty) must NOT pass"
        );
        assert!(
            process_handler.get_messages().len() > proc_pre_over,
            "ModifyOrder exceeding sibling-deducted OTO capacity must emit rejection/denied event"
        );

        // Modify sib2 from 30 -> 40 (60 + 40 == 100) -> MUST pass!
        let mod_fit = ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-MOD-SIB2"),
            Some(VenueOrderId::from("VEN-K3S3-MOD-SIB2")),
            Some(Quantity::from("40")),
            Some(Price::from("170.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        engine.execute(TradingCommand::ModifyOrder(mod_fit));
        assert_eq!(
            execute_handler.get_messages().len(),
            exec_pre_over + 1,
            "ModifyOrder within (parent_qty - sibling_qty) must pass"
        );
    }
}


// =================================================================================================
// Round-2 Hunt-and-Vote Regression Tests (K3-S3 nautilus-risk)
// =================================================================================================

#[test]
fn test_k3_s3_r2_modify_order_reservation_blocks_concurrent_submit_and_releases_on_update_or_reject() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut engine = build_risk_engine(cache);

    // Seed S1 (Sell 40, reduce_only=true) as Accepted in Cache
    let s1 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R2-MOD-S1",
        "40",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, s1);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R2-MOD-S1");

    // 1. ModifyOrder(S1, 40 -> 100) before OrderUpdated hits Cache -> reserves extra 60 (total 100)
    let exec_before = execute_handler.get_messages().len();
    let mod_s1 = ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R2-MOD-S1"),
        Some(VenueOrderId::from("VEN-K3S3-R2-MOD-S1")),
        Some(Quantity::from("100")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    );
    engine.execute(TradingCommand::ModifyOrder(mod_s1));
    assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

    // Back-to-back SubmitOrder(S2, 60, reduce_only=true) BEFORE OrderUpdated lands -> MUST be DENIED!
    let s2 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R2-MOD-S2",
        "60",
        "162.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, s2);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R2-MOD-S2"),
        1,
        "SubmitOrder(S2, 60) after in-flight ModifyOrder(S1, 40->100) must be denied"
    );

    // 2a. Deliver OrderModifyRejected for S1 -> releases the extra 60 reservation -> S3 (60) MUST pass!
    engine.process(OrderEventAny::ModifyRejected(OrderModifyRejected::new(
        trader_id(),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R2-MOD-S1"),
        Ustr::from("rejected by venue"),
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
        Some(VenueOrderId::from("VEN-K3S3-R2-MOD-S1")),
        Some(account_id),
    )));
    let s3 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R2-MOD-S3",
        "60",
        "162.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, s3);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R2-MOD-S3"),
        0,
        "OrderModifyRejected must release modify reservation so S3 (60) passes"
    );

    // Release S3 via Canceled, then test 2b: OrderUpdated release path (modify 40 -> 70, then OrderUpdated(70))
    engine.process(OrderEventAny::Canceled(OrderCanceled::new(
        trader_id(),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R2-MOD-S3"),
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
        None,
        Some(account_id),
        None,
    )));
    let mod_s1_70 = ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R2-MOD-S1"),
        Some(VenueOrderId::from("VEN-K3S3-R2-MOD-S1")),
        Some(Quantity::from("70")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    );
    engine.execute(TradingCommand::ModifyOrder(mod_s1_70));

    let (s1_tid, s1_sid) = {
        let c = engine.cache().borrow();
        let o = c.order(&ClientOrderId::from("K3S3-R2-MOD-S1")).unwrap();
        (o.trader_id(), o.strategy_id())
    };
    let upd_ev = OrderEventAny::Updated(OrderUpdated::new(
        s1_tid,
        s1_sid,
        instrument.id(),
        ClientOrderId::from("K3S3-R2-MOD-S1"),
        Quantity::from("70"),
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
        Some(VenueOrderId::from("VEN-K3S3-R2-MOD-S1")),
        Some(account_id),
        Some(Price::from("160.00")),
        None,
        None,
        false,
    ));
    engine.cache().borrow_mut().update_order(&upd_ev).unwrap();
    engine.process(upd_ev);

    // After OrderUpdated(70) lands in Cache & releases modify reservation, remaining capacity is 30 (not double-counted!)
    let s4 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R2-MOD-S4-FIT30",
        "30",
        "162.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, s4);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R2-MOD-S4-FIT30"),
        0,
        "OrderUpdated must release modify reservation without double-counting against updated Cache qty"
    );
}

#[test]
fn test_k3_s3_r2_batch_modify_oco_sibling_overcommit_rejected_and_single_oco_upsize_allowed() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();

    // Case A: BatchModifyOrders([O1(20->10), O2(20->90)]) with unmodified OCO sibling O_sib(80) -> MUST be DENIED!
    // Effective usage after batch = max(O1=10, O_sib=80) + O2=90 = 170 > Long 100!
    {
        let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &instrument, account_id, "100");
        let mut engine = build_risk_engine(cache);

        let oco_id = OrderListId::from("OL-K3S3-R2-BATCH-OCO");
        let o1 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R2-O1",
            "20",
            "165.00",
            Some(ContingencyType::Oco),
            Some(oco_id),
            Some(vec![ClientOrderId::from("K3S3-R2-OSIB")]),
            None,
        );
        let o_sib = make_reduce_only_sell_stop(
            instrument.id(),
            "K3S3-R2-OSIB",
            "80",
            "140.00",
            Some(ContingencyType::Oco),
            Some(oco_id),
            Some(vec![ClientOrderId::from("K3S3-R2-O1")]),
            None,
        );
        submit_order_list(&mut engine, instrument.id(), oco_id, vec![o1, o_sib]);
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R2-O1");
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R2-OSIB");

        let o2 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R2-O2",
            "20",
            "170.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o2);
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R2-O2");

        let exec_before = execute_handler.get_messages().len();
        let proc_before = process_handler.get_messages().len();
        let m1 = ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-R2-O1"),
            Some(VenueOrderId::from("VEN-K3S3-R2-O1")),
            Some(Quantity::from("10")),
            Some(Price::from("165.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        let m2 = ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-R2-O2"),
            Some(VenueOrderId::from("VEN-K3S3-R2-O2")),
            Some(Quantity::from("90")),
            Some(Price::from("170.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        let batch = BatchModifyOrders::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            vec![m1, m2],
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        engine.execute(TradingCommand::ModifyOrders(batch));
        assert_eq!(
            execute_handler.get_messages().len(),
            exec_before,
            "BatchModifyOrders resulting in max(10, 80) + 90 = 170 > 100 MUST be rejected"
        );
        assert!(
            process_handler.get_messages().len() > proc_before,
            "rejected BatchModifyOrders must emit OrderModifyRejected"
        );
    }

    // Case B: Legal single OCO leg upsize ModifyOrder(O1, 60->80) with O_sib=60 under Long 100 -> ALLOWED!
    {
        let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &instrument, account_id, "100");
        let mut engine = build_risk_engine(cache);

        let oco_id = OrderListId::from("OL-K3S3-R2-OCO-UPSIZE");
        let o1 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R2-UP-O1",
            "60",
            "165.00",
            Some(ContingencyType::Oco),
            Some(oco_id),
            Some(vec![ClientOrderId::from("K3S3-R2-UP-OSIB")]),
            None,
        );
        let o_sib = make_reduce_only_sell_stop(
            instrument.id(),
            "K3S3-R2-UP-OSIB",
            "60",
            "140.00",
            Some(ContingencyType::Oco),
            Some(oco_id),
            Some(vec![ClientOrderId::from("K3S3-R2-UP-O1")]),
            None,
        );
        submit_order_list(&mut engine, instrument.id(), oco_id, vec![o1, o_sib]);
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R2-UP-O1");
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R2-UP-OSIB");

        let exec_before = execute_handler.get_messages().len();
        let mod_up = ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-R2-UP-O1"),
            Some(VenueOrderId::from("VEN-K3S3-R2-UP-O1")),
            Some(Quantity::from("80")),
            Some(Price::from("165.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        engine.execute(TradingCommand::ModifyOrder(mod_up));
        assert_eq!(
            execute_handler.get_messages().len(),
            exec_before + 1,
            "single OCO leg upsize 60->80 with sibling 60 under Long 100 (max(80,60)=80<=100) MUST pass"
        );
    }
}

#[test]
fn test_k3_s3_r2_inflight_oto_child_does_not_lock_existing_position_exit_channel() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut engine = build_risk_engine(cache);

    // Submit unsubmitted OTO [P1(Buy 50), C1(Sell 50, reduce_only=true, parent=P1)] while holding Long 100
    let olid = OrderListId::from("OL-K3S3-R2-OTO-ADD");
    let p1 = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(instrument.id())
        .client_order_id(ClientOrderId::from("K3S3-R2-P1"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("50"))
        .price(Price::from("150.00"))
        .time_in_force(TimeInForce::Gtc)
        .contingency_type(ContingencyType::Oto)
        .order_list_id(olid)
        .linked_order_ids(vec![ClientOrderId::from("K3S3-R2-C1")])
        .build();
    let c1 = make_reduce_only_sell_stop(
        instrument.id(),
        "K3S3-R2-C1",
        "50",
        "140.00",
        None,
        Some(olid),
        None,
        Some(ClientOrderId::from("K3S3-R2-P1")),
    );
    let exec_before = execute_handler.get_messages().len();
    submit_order_list(&mut engine, instrument.id(), olid, vec![p1, c1]);
    assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

    // Immediately submit Exit(Sell 100, reduce_only=true) to flatten existing Long 100 -> MUST PASS!
    let exit_ord = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R2-EXIT-100",
        "100",
        "149.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, exit_ord);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R2-EXIT-100"),
        0,
        "in-flight OTO child backed by parent P1 must NOT lock existing Long 100 exit channel"
    );
    assert_eq!(execute_handler.get_messages().len(), exec_before + 2);
}

#[test]
fn test_k3_s3_r2_non_reduce_only_sell_reservation_blocks_subsequent_reduce_only_sell() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut engine = build_risk_engine(cache);

    // Submit non-reduce-only Sell 150 (Limit with price so cash/margin check has price) BEFORE it lands in Cache
    let non_ro_sell = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(instrument.id())
        .client_order_id(ClientOrderId::from("K3S3-R2-NONRO-SELL150"))
        .side(OrderSide::Sell)
        .quantity(Quantity::from("150"))
        .price(Price::from("155.00"))
        .time_in_force(TimeInForce::Gtc)
        .reduce_only(false)
        .build();
    let exec_before = execute_handler.get_messages().len();
    submit_order(&mut engine, non_ro_sell);
    assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

    // Back-to-back SubmitOrder(Sell 50, reduce_only=true) before Sell 150 hits Cache -> MUST be DENIED!
    let ro_sell = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R2-RO-SELL50",
        "50",
        "155.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, ro_sell);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R2-RO-SELL50"),
        1,
        "non-reduce-only Sell 150 reservation must block subsequent reduce-only Sell 50 before Cache sync"
    );
    assert_eq!(execute_handler.get_messages().len(), exec_before + 1);
}


// =================================================================================================
// Round-3 Hunt-and-Vote Regression Tests (K3-S3 nautilus-risk)
// =================================================================================================

#[test]
fn test_k3_s3_r3_batch_modify_expand_before_shrink_denied_order_independent() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut engine = build_risk_engine(cache);

    // Seed O1 (SELL 80, reduce_only) and O2 (SELL 20, reduce_only) as Accepted in Cache (80 + 20 == 100)
    let o1 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R3-BM-O1",
        "80",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o1);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R3-BM-O1");

    let o2 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R3-BM-O2",
        "20",
        "162.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o2);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R3-BM-O2");

    // BatchModifyOrders([Modify(O2: 20->60, reduce_only), Modify(O1: 80->40)]) — expand BEFORE shrink!
    // Must be DENIED regardless of order (peak unconfirmed exposure = 80 + 60 = 140 > 100).
    let exec_before = execute_handler.get_messages().len();
    let proc_before = process_handler.get_messages().len();
    let mod_o2_expand = ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R3-BM-O2"),
        Some(VenueOrderId::from("VEN-K3S3-R3-BM-O2")),
        Some(Quantity::from("60")),
        Some(Price::from("162.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    );
    let mod_o1_shrink = ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R3-BM-O1"),
        Some(VenueOrderId::from("VEN-K3S3-R3-BM-O1")),
        Some(Quantity::from("40")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    );
    let batch = BatchModifyOrders::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        vec![mod_o2_expand, mod_o1_shrink],
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    );
    engine.execute(TradingCommand::ModifyOrders(batch));

    assert_eq!(
        execute_handler.get_messages().len(),
        exec_before,
        "BatchModifyOrders([Modify(O2: 20->60), Modify(O1: 80->40)]) under Long 100 MUST be denied"
    );
    assert!(
        process_handler.get_messages().len() > proc_before,
        "denied BatchModifyOrders must emit OrderModifyRejected"
    );
}

#[test]
fn test_k3_s3_r3_modify_reservation_not_cleared_by_partial_fill_smaller_update_or_accepted() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();

    // Subcase A: Partial fill Filled(10) on O1 (order still open) must NOT clear ModifyOrder(O1, 100) reservation
    {
        let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &instrument, account_id, "100");
        let mut engine = build_risk_engine(cache);

        let o1 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R3-PF-O1",
            "40",
            "160.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o1);
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R3-PF-O1");

        let exec_before = execute_handler.get_messages().len();
        engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-R3-PF-O1"),
            Some(VenueOrderId::from("VEN-K3S3-R3-PF-O1")),
            Some(Quantity::from("100")),
            Some(Price::from("160.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        )));
        assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

        let (o1_tid, o1_sid) = {
            let c = engine.cache().borrow();
            let o = c.order(&ClientOrderId::from("K3S3-R3-PF-O1")).unwrap();
            (o.trader_id(), o.strategy_id())
        };
        let pf_ev = OrderEventAny::Filled(OrderFilled::new(
            o1_tid,
            o1_sid,
            instrument.id(),
            ClientOrderId::from("K3S3-R3-PF-O1"),
            VenueOrderId::from("VEN-K3S3-R3-PF-O1"),
            account_id,
            TradeId::from("TRD-R3-PF-10"),
            OrderSide::Sell,
            OrderType::Limit,
            Quantity::from("10"),
            Price::from("160.00"),
            Currency::USD(),
            LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            Some(PositionId::from("POS-AAPL-1")),
            Some(Money::from("0.00 USD")),
            None,
        ));
        engine.cache().borrow_mut().update_order(&pf_ev).unwrap();
        engine.process(pf_ev);

        let o2 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R3-PF-O2",
            "60",
            "161.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o2);
        assert_eq!(
            count_denied_for(&process_handler.get_messages(), "K3S3-R3-PF-O2"),
            1,
            "partial fill Filled(10) must NOT clear in-flight ModifyOrder(O1, 100) reservation; O2(SELL 60) must be denied"
        );
    }

    // Subcase B: Earlier smaller OrderUpdated(60) must NOT clear ModifyOrder(O1, 100) reservation
    {
        let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &instrument, account_id, "100");
        let mut engine = build_risk_engine(cache);

        let o1 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R3-SU-O1",
            "40",
            "160.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o1);
        transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R3-SU-O1");

        let exec_before = execute_handler.get_messages().len();
        engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-R3-SU-O1"),
            Some(VenueOrderId::from("VEN-K3S3-R3-SU-O1")),
            Some(Quantity::from("100")),
            Some(Price::from("160.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        )));
        assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

        let (o1_tid, o1_sid) = {
            let c = engine.cache().borrow();
            let o = c.order(&ClientOrderId::from("K3S3-R3-SU-O1")).unwrap();
            (o.trader_id(), o.strategy_id())
        };
        let smaller_upd = OrderEventAny::Updated(OrderUpdated::new(
            o1_tid,
            o1_sid,
            instrument.id(),
            ClientOrderId::from("K3S3-R3-SU-O1"),
            Quantity::from("60"),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            Some(VenueOrderId::from("VEN-K3S3-R3-SU-O1")),
            Some(account_id),
            Some(Price::from("160.00")),
            None,
            None,
            false,
        ));
        engine.cache().borrow_mut().update_order(&smaller_upd).unwrap();
        engine.process(smaller_upd);

        // Both SELL 60 AND SELL 40 must be denied because is_modify(100) must still be active!
        for (cid, qty) in [("K3S3-R3-SU-O2-60", "60"), ("K3S3-R3-SU-O2-40", "40")] {
            let o2 = make_reduce_only_sell_limit(
                instrument.id(),
                cid,
                qty,
                "161.00",
                None,
                None,
                None,
                None,
            );
            submit_order(&mut engine, o2);
            assert_eq!(
                count_denied_for(&process_handler.get_messages(), cid),
                1,
                "earlier smaller Updated(60) must NOT clear in-flight ModifyOrder(O1, 100) reservation; {cid} must be denied"
            );
        }
    }

    // Subcase C: OrderAccepted arriving after ModifyOrder(O1, 100) must NOT clear modify reservation
    {
        let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &instrument, account_id, "100");
        let mut engine = build_risk_engine(cache);

        let o1 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R3-ACC-O1",
            "40",
            "160.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o1);
        // Move O1 to Submitted (not yet Accepted)
        let (o1_tid, o1_sid) = {
            let c = engine.cache().borrow();
            let o = c.order(&ClientOrderId::from("K3S3-R3-ACC-O1")).unwrap();
            (o.trader_id(), o.strategy_id())
        };
        let sub_ev = OrderEventAny::Submitted(OrderSubmitted::new(
            o1_tid,
            o1_sid,
            instrument.id(),
            ClientOrderId::from("K3S3-R3-ACC-O1"),
            account_id,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
        ));
        engine.cache().borrow_mut().update_order(&sub_ev).unwrap();
        engine.process(sub_ev);

        // Issue ModifyOrder(O1, 100) while Submitted
        let exec_before = execute_handler.get_messages().len();
        engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from("K3S3-R3-ACC-O1"),
            None,
            Some(Quantity::from("100")),
            Some(Price::from("160.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        )));
        assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

        // Now OrderAccepted arrives for O1 -> must NOT clear is_modify(100)!
        let acc_ev = OrderEventAny::Accepted(OrderAccepted::new(
            o1_tid,
            o1_sid,
            instrument.id(),
            ClientOrderId::from("K3S3-R3-ACC-O1"),
            VenueOrderId::from("VEN-K3S3-R3-ACC-O1"),
            account_id,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
        ));
        engine.cache().borrow_mut().update_order(&acc_ev).unwrap();
        engine.process(acc_ev);

        let o2 = make_reduce_only_sell_limit(
            instrument.id(),
            "K3S3-R3-ACC-O2",
            "60",
            "161.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o2);
        assert_eq!(
            count_denied_for(&process_handler.get_messages(), "K3S3-R3-ACC-O2"),
            1,
            "OrderAccepted must NOT clear in-flight ModifyOrder(O1, 100) reservation; O2(SELL 60) must be denied"
        );
    }
}

#[test]
fn test_k3_s3_r3_modify_on_initialized_order_preserves_reservation_against_subsequent_submit() {
    let process_handler = register_process_handler();
    let _execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut engine = build_risk_engine(cache);

    // Submit O1 (SELL 40, reduce_only) and leave it in Initialized state (no Submitted/Accepted yet)
    let o1 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R3-INIT-O1",
        "40",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o1);
    assert_eq!(
        engine
            .cache()
            .borrow()
            .order(&ClientOrderId::from("K3S3-R3-INIT-O1"))
            .unwrap()
            .status(),
        nautilus_model::enums::OrderStatus::Initialized
    );

    // Issue ModifyOrder(O1, 100) while O1 is still Initialized
    engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R3-INIT-O1"),
        None,
        Some(Quantity::from("100")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    )));

    // Back-to-back SubmitOrder(O2, SELL 100, reduce_only) MUST be DENIED!
    let o2 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R3-INIT-O2",
        "100",
        "161.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o2);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R3-INIT-O2"),
        1,
        "ModifyOrder(O1, 100) while O1 is Initialized must NOT lose reservation; O2(SELL 100) must be denied"
    );
}

#[test]
fn test_k3_s3_r4_excess_reduce_only_order_legal_downsize_allowed() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();

    // Long 80 position with an existing excess reduce_only Sell Stop O1 (leaves_qty = 100) in Cache
    add_open_long_position(&mut cache, &instrument, account_id, "80");
    let o1 = make_reduce_only_sell_stop(
        instrument.id(),
        "K3S3-R4-DOWNSIZE-O1",
        "100",
        "140.00",
        None,
        None,
        None,
        None,
    );
    cache
        .add_order(o1, None, Some(client_id_binance()), false)
        .unwrap();
    let mut engine = build_risk_engine(cache);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R4-DOWNSIZE-O1");

    // Legal downsize ModifyOrder(O1, 100 -> 80) MUST be approved (not falsely rejected)
    let exec_before = execute_handler.get_messages().len();
    let proc_before = process_handler.get_messages().len();
    engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R4-DOWNSIZE-O1"),
        Some(VenueOrderId::from("VEN-K3S3-R4-DOWNSIZE-O1")),
        Some(Quantity::from("80")),
        None,
        Some(Price::from("140.00")),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    )));

    assert_eq!(
        execute_handler.get_messages().len(),
        exec_before + 1,
        "legal downsize of excess reduce_only stop O1 (100 -> 80) under Long 80 MUST be approved"
    );
    assert_eq!(
        process_handler.get_messages().len(),
        proc_before,
        "legal downsize of excess reduce_only stop must NOT emit OrderModifyRejected"
    );
}

#[test]
fn test_k3_s3_r4_locally_rejected_second_modify_preserves_first_inflight_modify_reservation() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut engine = build_risk_engine(cache);

    // Seed O1 (SELL 50, reduce_only) as Accepted in Cache
    let o1 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R4-2MOD-O1",
        "50",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o1);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R4-2MOD-O1");

    // Modify #1 (O1: 50 -> 80) passes and reserves 80 in-flight
    let exec_before = execute_handler.get_messages().len();
    engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R4-2MOD-O1"),
        Some(VenueOrderId::from("VEN-K3S3-R4-2MOD-O1")),
        Some(Quantity::from("80")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    )));
    assert_eq!(
        execute_handler.get_messages().len(),
        exec_before + 1,
        "Modify #1 (50 -> 80) under Long 100 must pass"
    );

    // Modify #2 (O1 -> 120) exceeds Long 100 -> rejected locally with OrderModifyRejected
    let proc_before_m2 = process_handler.get_messages().len();
    engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R4-2MOD-O1"),
        Some(VenueOrderId::from("VEN-K3S3-R4-2MOD-O1")),
        Some(Quantity::from("120")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    )));
    assert_eq!(
        execute_handler.get_messages().len(),
        exec_before + 1,
        "Modify #2 (O1 -> 120) must be rejected locally"
    );
    let m2_events = process_handler.get_messages();
    assert!(
        m2_events.len() > proc_before_m2,
        "Modify #2 must emit OrderModifyRejected"
    );
    // Check 1 (before bus echo): immediate SubmitOrder(O2_PRE, SELL 50, reduce_only) MUST be DENIED!
    let o2_pre = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R4-2MOD-O2-PRE",
        "50",
        "161.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o2_pre);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R4-2MOD-O2-PRE"),
        1,
        "before bus echo: locally rejected Modify #2 must NOT wipe out Modify #1's 80 reservation; O2_PRE(SELL 50) must be denied"
    );

    // Also route the locally emitted OrderModifyRejected back through engine.process (simulating
    // ExecEngine -> RiskEngine.process delivery in live runtime) to ensure it does not wipe out Modify #1's 80 reservation!
    for ev in &m2_events[proc_before_m2..] {
        if matches!(ev, OrderEventAny::ModifyRejected(_)) {
            engine.process(ev.clone());
        }
    }

    // Check 2 (after bus echo): immediate SubmitOrder(O2, SELL 50, reduce_only) MUST still be DENIED (80 + 50 = 130 > 100)!
    let o2 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R4-2MOD-O2",
        "50",
        "161.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o2);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R4-2MOD-O2"),
        1,
        "after ExecEngine->RiskEngine.process echo: locally rejected Modify #2 must NOT wipe out Modify #1's 80 reservation; O2(SELL 50) must be denied"
    );
}

#[test]
fn test_k3_s3_r5_throttler_rejected_upsize_modify_releases_position_qty_reservation() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");

    // Configure RiskEngine with max_order_modify = 1/sec so the 2nd modify is rejected by throttler
    let cache_rc = Rc::new(RefCell::new(cache));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let portfolio = Portfolio::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache_rc),
        None,
    );
    let config = RiskEngineConfig {
        debug: false,
        bypass: false,
        max_order_submit: RateLimit::new(1000, DurationNanos::new(1_000_000_000)),
        max_order_modify: RateLimit::new(1, DurationNanos::new(1_000_000_000)),
        max_notional_per_order: AHashMap::new(),
        full_position_exit_venues: AHashSet::new(),
    };
    let mut engine = RiskEngine::new(config, portfolio, clock, cache_rc);

    // Seed an unrelated BUY order to consume the 1/sec modify throttler token without touching sell capacity
    let filler_buy = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(instrument.id())
        .client_order_id(ClientOrderId::from("K3S3-R5-THR-BUY"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("10"))
        .price(Price::from("100.00"))
        .time_in_force(TimeInForce::Gtc)
        .build();
    submit_order(&mut engine, filler_buy);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R5-THR-BUY");

    // Seed reduce_only SELL 40 (60 of 100 Long closing capacity remains available)
    let o1 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R5-THR-O1",
        "40",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o1);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R5-THR-O1");

    // 1. Consume the 1/sec modify rate limit token on the unrelated BUY order
    let exec_before = execute_handler.get_messages().len();
    engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R5-THR-BUY"),
        Some(VenueOrderId::from("VEN-K3S3-R5-THR-BUY")),
        Some(Quantity::from("10")),
        Some(Price::from("101.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    )));
    assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

    // 2. Upsize ModifyOrder(O1: 40 -> 100) passes risk checks (100 <= 100) but is rejected by modify throttler
    let proc_before_thr = process_handler.get_messages().len();
    engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R5-THR-O1"),
        Some(VenueOrderId::from("VEN-K3S3-R5-THR-O1")),
        Some(Quantity::from("100")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    )));
    assert_eq!(
        execute_handler.get_messages().len(),
        exec_before + 1,
        "throttled upsize ModifyOrder(O1, 40->100) must NOT reach execution"
    );
    let thr_events = process_handler.get_messages();
    assert!(
        thr_events[proc_before_thr..].iter().any(|e| matches!(
            e,
            OrderEventAny::ModifyRejected(r) if r.client_order_id == ClientOrderId::from("K3S3-R5-THR-O1")
        )),
        "throttled upsize ModifyOrder must emit OrderModifyRejected"
    );

    // 3. Immediately submit legal closing order O2(SELL 60, reduce_only=true):
    //    If the throttled +60 reservation leaked, O2 would be falsely denied! It MUST PASS!
    let o2 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R5-THR-O2-FIT60",
        "60",
        "161.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o2);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R5-THR-O2-FIT60"),
        0,
        "throttler-rejected upsize ModifyOrder must release its incremental reservation so O2(SELL 60) passes"
    );
    assert_eq!(execute_handler.get_messages().len(), exec_before + 2);
}

#[test]
fn test_k3_s3_r5_downsize_modify_releases_closing_capacity_after_order_updated() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
    add_open_long_position(&mut cache, &instrument, account_id, "100");
    let mut engine = build_risk_engine(cache);

    // 1. Seed O1(SELL 100, reduce_only=true) as Accepted in Cache (uses full 100 Long capacity)
    let o1 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R5-DN-O1",
        "100",
        "160.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o1);
    transition_order_to_submitted_and_accepted(&mut engine, account_id, "K3S3-R5-DN-O1");

    // 2. Downsize ModifyOrder(O1: 100 -> 40) -> passes
    let exec_before = execute_handler.get_messages().len();
    engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument.id(),
        ClientOrderId::from("K3S3-R5-DN-O1"),
        Some(VenueOrderId::from("VEN-K3S3-R5-DN-O1")),
        Some(Quantity::from("40")),
        Some(Price::from("160.00")),
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
        None,
    )));
    assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

    // 3. Deliver OrderUpdated(O1, qty=40) to Cache and RiskEngine::process
    let (o1_tid, o1_sid) = {
        let c = engine.cache().borrow();
        let o = c.order(&ClientOrderId::from("K3S3-R5-DN-O1")).unwrap();
        (o.trader_id(), o.strategy_id())
    };
    let upd_ev = OrderEventAny::Updated(OrderUpdated::new(
        o1_tid,
        o1_sid,
        instrument.id(),
        ClientOrderId::from("K3S3-R5-DN-O1"),
        Quantity::from("40"),
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
        Some(VenueOrderId::from("VEN-K3S3-R5-DN-O1")),
        Some(account_id),
        Some(Price::from("160.00")),
        None,
        None,
        false,
    ));
    engine.cache().borrow_mut().update_order(&upd_ev).unwrap();
    engine.process(upd_ev);

    // 4. Freed 60 closing capacity MUST be usable by O2(SELL 60, reduce_only=true)!
    let o2 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R5-DN-O2-60",
        "60",
        "161.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o2);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R5-DN-O2-60"),
        0,
        "after OrderUpdated(40) lands in Cache, freed 60 closing capacity must allow O2(SELL 60)"
    );
    assert_eq!(execute_handler.get_messages().len(), exec_before + 2);

    // 5. Any further reduce_only sell (e.g. SELL 1) MUST be denied (40 + 60 + 1 = 101 > 100)
    let o3 = make_reduce_only_sell_limit(
        instrument.id(),
        "K3S3-R5-DN-O3-OVER1",
        "1",
        "162.00",
        None,
        None,
        None,
        None,
    );
    submit_order(&mut engine, o3);
    assert_eq!(
        count_denied_for(&process_handler.get_messages(), "K3S3-R5-DN-O3-OVER1"),
        1,
        "after 40 + 60 fills full Long 100 capacity, extra SELL 1 must be denied"
    );
}

#[test]
fn test_k3_s3_r6_throttled_second_modify_then_immediate_venue_modify_rejected_no_ghost_reservation() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();

    for echo_local_first in [false, true] {
        let (mut cache, instrument, account_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &instrument, account_id, "100");

        let cache_rc = Rc::new(RefCell::new(cache));
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let portfolio = Portfolio::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache_rc),
            None,
        );
        let config = RiskEngineConfig {
            debug: false,
            bypass: false,
            max_order_submit: RateLimit::new(1000, DurationNanos::new(1_000_000_000)),
            max_order_modify: RateLimit::new(1, DurationNanos::new(1_000_000_000)),
            max_notional_per_order: AHashMap::new(),
            full_position_exit_venues: AHashSet::new(),
        };
        let mut engine = RiskEngine::new(config, portfolio, clock, cache_rc);

        let tag = if echo_local_first { "ECHO" } else { "DIRECT" };
        let o1_cid = format!("K3S3-R6-{tag}-O1");
        let o1_vid = format!("VEN-{o1_cid}");
        let o1 = make_reduce_only_sell_limit(
            instrument.id(),
            &o1_cid,
            "40",
            "160.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o1);
        transition_order_to_submitted_and_accepted(&mut engine, account_id, &o1_cid);

        // 1. cmd1: ModifyOrder(O1: 40 -> 100) passes risk check & 1/sec throttler -> in-flight
        let exec_before = execute_handler.get_messages().len();
        engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from(o1_cid.as_str()),
            Some(VenueOrderId::from(o1_vid.as_str())),
            Some(Quantity::from("100")),
            Some(Price::from("160.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        )));
        assert_eq!(execute_handler.get_messages().len(), exec_before + 1);

        // 2. cmd2: ModifyOrder(O1: -> 60) passes risk check, rejected locally by MAX_ORDER_MODIFY_RATE throttler
        let proc_before_cmd2 = process_handler.get_messages().len();
        engine.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from(o1_cid.as_str()),
            Some(VenueOrderId::from(o1_vid.as_str())),
            Some(Quantity::from("60")),
            Some(Price::from("160.00")),
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        )));
        assert_eq!(
            execute_handler.get_messages().len(),
            exec_before + 1,
            "cmd2 must be locally rejected by modify rate throttler"
        );
        let all_msgs = process_handler.get_messages();
        let local_reject_ev = all_msgs[proc_before_cmd2..]
            .iter()
            .find(|e| {
                matches!(
                    e,
                    OrderEventAny::ModifyRejected(r) if r.client_order_id == ClientOrderId::from(o1_cid.as_str())
                )
            })
            .cloned()
            .expect("cmd2 must emit local OrderModifyRejected");

        if echo_local_first {
            // Optional local bus echo first (before venue reject)
            engine.process(local_reject_ev);
        }

        // 3. BEFORE any next execute(), venue returns OrderModifyRejected for cmd1 via RiskEngine::process
        let venue_reject_ev = OrderEventAny::ModifyRejected(OrderModifyRejected::new(
            trader_id(),
            strategy_id_ema_cross(),
            instrument.id(),
            ClientOrderId::from(o1_cid.as_str()),
            Ustr::from("venue rejected cmd1"),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            Some(VenueOrderId::from(o1_vid.as_str())),
            Some(account_id),
        ));
        engine.process(venue_reject_ev);

        // 4. Both cmd1 and cmd2 reservations MUST be completely cleared (no 100-share ghost reservation):
        //    New reduce_only Sell 60 (40 + 60 = 100) MUST PASS!
        let o2_cid = format!("K3S3-R6-{tag}-O2-FIT60");
        let o2 = make_reduce_only_sell_limit(
            instrument.id(),
            &o2_cid,
            "60",
            "161.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o2);
        assert_eq!(
            count_denied_for(&process_handler.get_messages(), &o2_cid),
            0,
            "[{tag}] venue OrderModifyRejected for cmd1 after locally-throttled cmd2 must clear all modify reservations so Sell 60 passes"
        );
        assert_eq!(execute_handler.get_messages().len(), exec_before + 2);

        // 5. Extra Sell 1 (40 + 60 + 1 = 101 > 100) MUST still be DENIED!
        let o3_cid = format!("K3S3-R6-{tag}-O3-OVER1");
        let o3 = make_reduce_only_sell_limit(
            instrument.id(),
            &o3_cid,
            "1",
            "162.00",
            None,
            None,
            None,
            None,
        );
        submit_order(&mut engine, o3);
        assert_eq!(
            count_denied_for(&process_handler.get_messages(), &o3_cid),
            1,
            "[{tag}] extra Sell 1 beyond 40 + 60 = 100 must still be denied"
        );
    }
}
