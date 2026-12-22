// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
// -------------------------------------------------------------------------------------------------

//! Blind TDD verification tests for Wave 1 `LRC-A` (`A-P2-1`) in `nautilus-risk`:
//! 1. `available_position_quantity` unions `orders_open ∪ orders_inflight` deduplicated by
//!    `ClientOrderId` (so `Submitted` in-flight orders are deducted AND `PendingUpdate`/`PendingCancel`
//!    orders present in both indexes are never double-subtracted).
//! 2. Margin and Cash `reduce_only` excess (both Sell against Long and Buy against Short, on
//!    Submit, Modify, and SubmitOrderList) is rejected with `REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:`.
//! 3. Legitimate OTO+OCO brackets and OCO sibling modifies continue to pass cleanly.

use std::{cell::RefCell, rc::Rc};

use ahash::{AHashMap, AHashSet};
use nautilus_common::{
    cache::Cache,
    clock::{Clock, VirtualClock},
    messages::execution::{ModifyOrder, SubmitOrder, SubmitOrderList, TradingCommand},
    msgbus::{
        self, MessagingSwitchboard,
        stubs::{TypedIntoMessageSavingHandler, get_typed_into_message_saving_handler},
    },
    throttler::RateLimit,
};
use nautilus_core::{DurationNanos, UUID4, UnixNanos};
use nautilus_model::{
    accounts::{AccountAny, CashAccount, MarginAccount},
    data::QuoteTick,
    enums::{
        AccountType, ContingencyType, LiquiditySide, OmsType, OrderSide, OrderType, TimeInForce,
    },
    events::{
        AccountState, OrderAccepted, OrderEventAny, OrderFilled, OrderPendingCancel,
        OrderSubmitted,
    },
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, OrderListId, PositionId, Symbol, TradeId,
        VenueOrderId,
        stubs::{client_id_binance, strategy_id_ema_cross, trader_id},
    },
    instruments::{Equity, Instrument, InstrumentAny},
    orders::{Order, OrderAny, OrderList, OrderTestBuilder},
    position::Position,
    types::{AccountBalance, Currency, Money, Price, Quantity},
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

fn make_aapl_cache(account_type: AccountType) -> (Cache, InstrumentAny, AccountId) {
    let ts = UnixNanos::from(1_700_000_000_000_000_000u64);
    let inst = InstrumentAny::Equity(
        Equity::builder()
            .instrument_id(InstrumentId::from("AAPL.ALPACA"))
            .raw_symbol(Symbol::from("AAPL"))
            .currency(Currency::USD())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .lot_size(Quantity::from("1"))
            .min_quantity(Quantity::from("1"))
            .ts_event(ts)
            .ts_init(ts)
            .build()
            .unwrap(),
    );
    let account_id = AccountId::from("ALPACA-001");
    let state = AccountState::new(
        account_id,
        account_type,
        vec![AccountBalance::new(
            Money::from("1000000 USD"),
            Money::from("0 USD"),
            Money::from("1000000 USD"),
        )],
        vec![],
        true,
        UUID4::new(),
        ts,
        ts,
        Some(Currency::USD()),
    );
    let account = match account_type {
        AccountType::Margin => AccountAny::Margin(MarginAccount::new(state, true)),
        AccountType::Cash => AccountAny::Cash(CashAccount::new(state, true, false)),
        _ => unreachable!(),
    };
    let mut cache = Cache::default();
    cache.add_instrument(inst.clone()).unwrap();
    cache.add_account(account).unwrap();
    cache
        .add_quote(QuoteTick::new(
            inst.id(),
            Price::from("149.95"),
            Price::from("150.00"),
            Quantity::from("1000"),
            Quantity::from("1000"),
            ts,
            ts,
        ))
        .unwrap();
    (cache, inst, account_id)
}

fn add_position(
    cache: &mut Cache,
    inst: &InstrumentAny,
    account_id: AccountId,
    side: OrderSide,
    qty: &str,
    pos_id: &str,
) {
    let fill = OrderFilled::new(
        trader_id(),
        strategy_id_ema_cross(),
        inst.id(),
        ClientOrderId::from(format!("CID-OPEN-{pos_id}").as_str()),
        VenueOrderId::from(format!("VEN-OPEN-{pos_id}").as_str()),
        account_id,
        TradeId::from(format!("TRD-OPEN-{pos_id}").as_str()),
        side,
        OrderType::Market,
        Quantity::from(qty),
        Price::from("150.00"),
        Currency::USD(),
        LiquiditySide::Taker,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
        Some(PositionId::from(pos_id)),
        Some(Money::from("0.00 USD")),
        None,
    );
    cache
        .add_position(&Position::new(inst, fill), OmsType::Netting)
        .unwrap();
}

fn add_submitted_order(
    cache: &mut Cache,
    inst_id: InstrumentId,
    account_id: AccountId,
    cid: &str,
    side: OrderSide,
    qty: &str,
) -> OrderAny {
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(inst_id)
        .client_order_id(ClientOrderId::from(cid))
        .side(side)
        .quantity(Quantity::from(qty))
        .price(Price::from("155.00"))
        .time_in_force(TimeInForce::Gtc)
        .reduce_only(true)
        .build();
    cache
        .add_order(order.clone(), None, Some(client_id_binance()), false)
        .unwrap();
    let sub = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
    ));
    order.apply(sub.clone()).unwrap();
    cache.update_order(&sub).unwrap();
    order
}

fn add_pending_cancel_order(
    cache: &mut Cache,
    inst_id: InstrumentId,
    account_id: AccountId,
    cid: &str,
    side: OrderSide,
    qty: &str,
) -> OrderAny {
    let mut order = add_submitted_order(cache, inst_id, account_id, cid, side, qty);
    let acc = OrderEventAny::Accepted(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        VenueOrderId::from(format!("VEN-{cid}").as_str()),
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
    ));
    order.apply(acc.clone()).unwrap();
    cache.update_order(&acc).unwrap();
    let pc = OrderEventAny::PendingCancel(OrderPendingCancel::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        Some(account_id),
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
        order.venue_order_id(),
    ));
    order.apply(pc.clone()).unwrap();
    cache.update_order(&pc).unwrap();
    order
}

fn submit_limit(
    engine: &mut RiskEngine,
    inst_id: InstrumentId,
    cid: &str,
    side: OrderSide,
    qty: &str,
    price: &str,
    reduce_only: bool,
) {
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(inst_id)
        .client_order_id(ClientOrderId::from(cid))
        .side(side)
        .quantity(Quantity::from(qty))
        .price(Price::from(price))
        .time_in_force(TimeInForce::Day)
        .reduce_only(reduce_only)
        .build();
    engine
        .cache()
        .borrow_mut()
        .add_order(order.clone(), None, Some(client_id_binance()), false)
        .unwrap();
    let cmd = SubmitOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        inst_id,
        order.client_order_id(),
        order.init_event().clone(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
    );
    engine.execute(TradingCommand::SubmitOrder(cmd));
}

#[test]
fn test_wave1_a_p2_1_margin_and_cash_reduce_only_excess_and_inflight_dedup() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();

    // 1) Margin account, ZERO position, ample $1M margin -> reduce_only Limit Sell MUST reject
    //    with `REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:` (never fall through to margin balance!).
    {
        let (cache, inst, _) = make_aapl_cache(AccountType::Margin);
        let mut engine = build_risk_engine(cache);
        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();

        submit_limit(&mut engine, inst.id(), "CID-M-FLAT-SELL", OrderSide::Sell, "10", "150.00", true);
        let denied = &process_handler.get_messages()[d0..];
        assert_eq!(denied.len(), 1);
        assert_eq!(execute_handler.get_messages().len(), e0);
        let reason = denied[0].message().expect("denial reason").as_str();
        assert!(
            reason.starts_with("REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:"),
            "expected REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:, got: {reason}"
        );
    }

    // 2) Margin account, Long 100 + Submitted (in-flight ONLY) Sell 60 -> available = 40.
    //    Sell 41 rejected with REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:; Sell 40 accepted.
    {
        let (mut cache, inst, acct_id) = make_aapl_cache(AccountType::Margin);
        add_position(&mut cache, &inst, acct_id, OrderSide::Buy, "100", "P-M-LONG");
        add_submitted_order(&mut cache, inst.id(), acct_id, "CID-INFLIGHT-60", OrderSide::Sell, "60");
        let mut engine = build_risk_engine(cache);

        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();
        submit_limit(&mut engine, inst.id(), "CID-M-SELL-41", OrderSide::Sell, "41", "150.00", true);
        let denied = &process_handler.get_messages()[d0..];
        assert_eq!(denied.len(), 1);
        assert!(
            denied[0]
                .message()
                .unwrap()
                .as_str()
                .starts_with("REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:")
        );
        assert_eq!(execute_handler.get_messages().len(), e0);

        submit_limit(&mut engine, inst.id(), "CID-M-SELL-40", OrderSide::Sell, "40", "150.00", true);
        assert_eq!(execute_handler.get_messages().len(), e0 + 1);
    }

    // 3) Margin account, Long 100 + PendingCancel Sell 60 (present in BOTH orders_open AND orders_inflight)
    //    -> dedup by ClientOrderId yields available = 40 (NOT 0!). Sell 40 passes, Sell 41 rejected!
    {
        let (mut cache, inst, acct_id) = make_aapl_cache(AccountType::Margin);
        add_position(&mut cache, &inst, acct_id, OrderSide::Buy, "100", "P-M-DEDUP");
        add_pending_cancel_order(&mut cache, inst.id(), acct_id, "CID-PC-60", OrderSide::Sell, "60");
        assert_eq!(
            cache.orders_open(None, Some(&inst.id()), None, Some(&acct_id), Some(OrderSide::Sell)).len(),
            1
        );
        assert_eq!(
            cache.orders_inflight(None, Some(&inst.id()), None, Some(&acct_id), Some(OrderSide::Sell)).len(),
            1
        );
        let mut engine = build_risk_engine(cache);

        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();
        submit_limit(&mut engine, inst.id(), "CID-M-DEDUP-41", OrderSide::Sell, "41", "150.00", true);
        assert_eq!(process_handler.get_messages().len(), d0 + 1);
        assert!(
            process_handler.get_messages()[d0]
                .message()
                .unwrap()
                .as_str()
                .starts_with("REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:")
        );
        assert_eq!(execute_handler.get_messages().len(), e0);

        submit_limit(&mut engine, inst.id(), "CID-M-DEDUP-40", OrderSide::Sell, "40", "150.00", true);
        assert_eq!(
            execute_handler.get_messages().len(),
            e0 + 1,
            "PendingCancel order in both orders_open and orders_inflight must NOT be double-subtracted"
        );
    }

    // 4) Margin account, Short 80 + Submitted Buy 30 -> available Short = 50.
    //    Reduce-only Buy 51 rejected with REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:; Buy 50 passes.
    {
        let (mut cache, inst, acct_id) = make_aapl_cache(AccountType::Margin);
        add_position(&mut cache, &inst, acct_id, OrderSide::Sell, "80", "P-M-SHORT");
        add_submitted_order(&mut cache, inst.id(), acct_id, "CID-INFLIGHT-BUY-30", OrderSide::Buy, "30");
        let mut engine = build_risk_engine(cache);

        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();
        submit_limit(&mut engine, inst.id(), "CID-M-BUY-51", OrderSide::Buy, "51", "150.00", true);
        assert_eq!(process_handler.get_messages().len(), d0 + 1);
        assert!(
            process_handler.get_messages()[d0]
                .message()
                .unwrap()
                .as_str()
                .starts_with("REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:")
        );

        submit_limit(&mut engine, inst.id(), "CID-M-BUY-50", OrderSide::Buy, "50", "150.00", true);
        assert_eq!(execute_handler.get_messages().len(), e0 + 1);
    }

    // 5) Cash account, Long 50 + Submitted Sell 20 -> reduce-only Sell 31 rejected, Sell 30 passes.
    {
        let (mut cache, inst, acct_id) = make_aapl_cache(AccountType::Cash);
        add_position(&mut cache, &inst, acct_id, OrderSide::Buy, "50", "P-C-LONG");
        add_submitted_order(&mut cache, inst.id(), acct_id, "CID-C-INFLIGHT-20", OrderSide::Sell, "20");
        let mut engine = build_risk_engine(cache);

        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();
        submit_limit(&mut engine, inst.id(), "CID-C-SELL-31", OrderSide::Sell, "31", "150.00", true);
        assert_eq!(process_handler.get_messages().len(), d0 + 1);
        assert!(
            process_handler.get_messages()[d0]
                .message()
                .unwrap()
                .as_str()
                .starts_with("REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:")
        );

        submit_limit(&mut engine, inst.id(), "CID-C-SELL-30", OrderSide::Sell, "30", "150.00", true);
        assert_eq!(execute_handler.get_messages().len(), e0 + 1);
    }
}

#[test]
fn test_wave1_a_p2_1_margin_modify_and_order_list_reduce_only_and_bracket_semantics() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();

    // 1) ModifyOrder upward beyond available position (with in-flight sibling) rejected with REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:
    {
        let (mut cache, inst, acct_id) = make_aapl_cache(AccountType::Margin);
        add_position(&mut cache, &inst, acct_id, OrderSide::Buy, "100", "P-MOD-1");
        add_submitted_order(&mut cache, inst.id(), acct_id, "CID-MOD-SIB-40", OrderSide::Sell, "40");

        let mut target = add_submitted_order(&mut cache, inst.id(), acct_id, "CID-MOD-TARGET", OrderSide::Sell, "50");
        let acc = OrderEventAny::Accepted(OrderAccepted::new(
            target.trader_id(),
            target.strategy_id(),
            target.instrument_id(),
            target.client_order_id(),
            VenueOrderId::from("VEN-MOD-TARGET"),
            acct_id,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
        ));
        target.apply(acc.clone()).unwrap();
        cache.update_order(&acc).unwrap();

        let mut engine = build_risk_engine(cache);
        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();

        // Remaining excluding target = 100 - 40 = 60. Modifying target 50 -> 61 MUST reject!
        let bad_mod = ModifyOrder::new(
            target.trader_id(),
            Some(client_id_binance()),
            target.strategy_id(),
            target.instrument_id(),
            target.client_order_id(),
            target.venue_order_id(),
            Some(Quantity::from("61")),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        engine.execute(TradingCommand::ModifyOrder(bad_mod));
        assert_eq!(process_handler.get_messages().len(), d0 + 1);
        assert!(
            process_handler.get_messages()[d0]
                .message()
                .unwrap()
                .as_str()
                .starts_with("REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:")
        );
        assert_eq!(execute_handler.get_messages().len(), e0);

        // Modifying target 50 -> 60 MUST succeed!
        let ok_mod = ModifyOrder::new(
            target.trader_id(),
            Some(client_id_binance()),
            target.strategy_id(),
            target.instrument_id(),
            target.client_order_id(),
            target.venue_order_id(),
            Some(Quantity::from("60")),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        engine.execute(TradingCommand::ModifyOrder(ok_mod));
        assert_eq!(execute_handler.get_messages().len(), e0 + 1);
    }

    // 2) SubmitOrderList: valid 3-leg OTO+OCO bracket on Margin (0 initial position) MUST pass,
    //    whereas unlinked double reduce-only Sell 60 + 60 against Long 100 MUST reject!
    {
        let (mut cache, inst, _) = make_aapl_cache(AccountType::Margin);
        let parent_cid = ClientOrderId::from("CID-BRK-ENTRY");
        let tp_cid = ClientOrderId::from("CID-BRK-TP");
        let sl_cid = ClientOrderId::from("CID-BRK-SL");
        let ol_id = OrderListId::from("OL-BRK-1");

        let entry = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(inst.id())
            .client_order_id(parent_cid)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .price(Price::from("150.00"))
            .contingency_type(ContingencyType::Oto)
            .order_list_id(ol_id)
            .linked_order_ids(vec![tp_cid, sl_cid])
            .build();
        let tp = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(inst.id())
            .client_order_id(tp_cid)
            .side(OrderSide::Sell)
            .quantity(Quantity::from("100"))
            .price(Price::from("165.00"))
            .reduce_only(true)
            .contingency_type(ContingencyType::Oco)
            .order_list_id(ol_id)
            .parent_order_id(parent_cid)
            .linked_order_ids(vec![sl_cid])
            .build();
        let sl = OrderTestBuilder::new(OrderType::StopMarket)
            .instrument_id(inst.id())
            .client_order_id(sl_cid)
            .side(OrderSide::Sell)
            .quantity(Quantity::from("100"))
            .trigger_price(Price::from("140.00"))
            .reduce_only(true)
            .contingency_type(ContingencyType::Oco)
            .order_list_id(ol_id)
            .parent_order_id(parent_cid)
            .linked_order_ids(vec![tp_cid])
            .build();

        for o in [&entry, &tp, &sl] {
            cache
                .add_order(o.clone(), None, Some(client_id_binance()), false)
                .unwrap();
        }

        let mut engine = build_risk_engine(cache);
        let e0 = execute_handler.get_messages().len();
        let d0 = process_handler.get_messages().len();

        let order_list = OrderList::new(
            ol_id,
            inst.id(),
            strategy_id_ema_cross(),
            vec![parent_cid, tp_cid, sl_cid],
            UnixNanos::default(),
        );
        let cmd = SubmitOrderList::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            order_list,
            vec![
                entry.init_event().clone(),
                tp.init_event().clone(),
                sl.init_event().clone(),
            ],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
        );
        engine.execute(TradingCommand::SubmitOrderList(cmd));
        assert_eq!(
            execute_handler.get_messages().len(),
            e0 + 1,
            "valid OTO+OCO bracket must pass; denials={:?}",
            &process_handler.get_messages()[d0..]
        );
    }

    {
        let (mut cache, inst, acct_id) = make_aapl_cache(AccountType::Margin);
        add_position(&mut cache, &inst, acct_id, OrderSide::Buy, "100", "P-UNLINKED-LIST");
        let l1 = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(inst.id())
            .client_order_id(ClientOrderId::from("CID-UL-1"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from("60"))
            .price(Price::from("155.00"))
            .reduce_only(true)
            .build();
        let l2 = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(inst.id())
            .client_order_id(ClientOrderId::from("CID-UL-2"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from("60"))
            .price(Price::from("156.00"))
            .reduce_only(true)
            .build();
        cache.add_order(l1.clone(), None, Some(client_id_binance()), false).unwrap();
        cache.add_order(l2.clone(), None, Some(client_id_binance()), false).unwrap();

        let mut engine = build_risk_engine(cache);
        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();
        let order_list = OrderList::new(
            OrderListId::from("OL-UL-1"),
            inst.id(),
            strategy_id_ema_cross(),
            vec![l1.client_order_id(), l2.client_order_id()],
            UnixNanos::default(),
        );
        let cmd = SubmitOrderList::new(
            trader_id(),
            Some(client_id_binance()),
            strategy_id_ema_cross(),
            order_list,
            vec![l1.init_event().clone(), l2.init_event().clone()],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
        );
        engine.execute(TradingCommand::SubmitOrderList(cmd));
        assert_eq!(execute_handler.get_messages().len(), e0);
        let denials = &process_handler.get_messages()[d0..];
        assert!(!denials.is_empty());
        assert!(
            denials.iter().any(|ev| ev
                .message()
                .is_some_and(|m| m.as_str().starts_with("REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:"))),
            "unlinked batch reduce-only excess must reject with REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION:, got {denials:?}"
        );
    }
}
