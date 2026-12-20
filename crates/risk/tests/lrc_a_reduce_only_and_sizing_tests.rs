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

//! Blind-TDD integration and property tests for `nautilus-risk`:
//! - `R-2`: `AccountRisk` no-market-price bypass ONLY when `order.is_reduce_only()`, an opposite
//!   position exists on the same account, and `order.quantity <= available_qty - open_same_side_orders`.
//! - Fixed-risk position sizing (`calculate_fixed_risk_position_size`) boundary and monotonicity checks.

use std::{cell::RefCell, rc::Rc};

use ahash::{AHashMap, AHashSet};
use nautilus_common::{
    cache::Cache,
    clock::{Clock, VirtualClock},
    messages::execution::{ModifyOrder, SubmitOrder, TradingCommand},
    msgbus::{
        self, MessagingSwitchboard,
        stubs::{TypedIntoMessageSavingHandler, get_typed_into_message_saving_handler},
    },
    throttler::RateLimit,
};
use nautilus_core::{DurationNanos, UUID4, UnixNanos};
use nautilus_model::{
    accounts::{Account, AccountAny, CashAccount, MarginAccount, WalletAccount, stubs::cash_account},
    enums::{AccountType, LiquiditySide, OmsType, OrderSide, OrderType, TimeInForce},
    events::{
        AccountState, OrderAccepted, OrderDeniedReason, OrderEventAny, OrderFilled, OrderSubmitted,
        account::stubs::cash_account_state_million_usd,
    },
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, PositionId, Symbol, TradeId, VenueOrderId,
        stubs::{client_id_binance, strategy_id_ema_cross, trader_id},
    },
    instruments::{
        Equity, Instrument, InstrumentAny,
        stubs::{crypto_perpetual_ethusdt, equity_aapl},
    },
    orders::{Order, OrderTestBuilder},
    position::Position,
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use nautilus_portfolio::Portfolio;
use nautilus_risk::{
    engine::{RiskEngine, config::RiskEngineConfig},
    sizing::calculate_fixed_risk_position_size,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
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
    // Intentionally do NOT add any quote/trade/bar so market price is absent (`no_market_price`)!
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

fn add_open_sell_stop(
    cache: &mut Cache,
    instrument_id: InstrumentId,
    account_id: AccountId,
    cid: &str,
    qty: &str,
) {
    let mut order = OrderTestBuilder::new(OrderType::StopMarket)
        .instrument_id(instrument_id)
        .client_order_id(ClientOrderId::from(cid))
        .side(OrderSide::Sell)
        .quantity(Quantity::from(qty))
        .trigger_price(Price::from("140.00"))
        .time_in_force(TimeInForce::Gtc)
        .reduce_only(true)
        .build();
    cache
        .add_order(order.clone(), None, Some(client_id_binance()), false)
        .unwrap();
    let submitted_ev = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
    ));
    order.apply(submitted_ev.clone()).unwrap();
    cache.update_order(&submitted_ev).unwrap();
    let accepted_ev = OrderEventAny::Accepted(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        VenueOrderId::from(cid),
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
    ));
    order.apply(accepted_ev.clone()).unwrap();
    cache.update_order(&accepted_ev).unwrap();
}

fn submit_market_order(
    risk_engine: &mut RiskEngine,
    instrument_id: InstrumentId,
    cid: &str,
    side: OrderSide,
    qty: &str,
    reduce_only: bool,
) {
    let order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(instrument_id)
        .client_order_id(ClientOrderId::from(cid))
        .side(side)
        .quantity(Quantity::from(qty))
        .reduce_only(reduce_only)
        .build();
    risk_engine
        .cache()
        .borrow_mut()
        .add_order(order.clone(), None, Some(client_id_binance()), false)
        .unwrap();
    let cmd = SubmitOrder::new(
        trader_id(),
        Some(client_id_binance()),
        strategy_id_ema_cross(),
        instrument_id,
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

#[test]
fn test_r2_reduce_only_no_market_price_bypass_contract_and_pbt() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();

    // 1. No position, no market price -> both non-reduce-only and reduce-only MUST deny.
    {
        let (cache, inst, _) = setup_no_quote_equity_cache();
        let mut engine = build_risk_engine(cache);

        let before_denials = process_handler.get_messages().len();
        let before_exec = execute_handler.get_messages().len();
        submit_market_order(&mut engine, inst.id(), "CID-NO-POS-NORM", OrderSide::Sell, "10", false);
        submit_market_order(&mut engine, inst.id(), "CID-NO-POS-RO", OrderSide::Sell, "10", true);

        let denied = &process_handler.get_messages()[before_denials..];
        assert_eq!(denied.len(), 2, "both orders without position/price must be denied");
        assert!(matches!(denied[0], OrderEventAny::Denied(_)));
        assert!(matches!(denied[1], OrderEventAny::Denied(_)));
        assert_eq!(execute_handler.get_messages().len(), before_exec);
    }

    // 2. Open Long 100, open same-side Sell stop 30 -> available remaining = 70.
    //    - Non-reduce-only Sell 10 (no price): DENIED
    //    - Reduce-only Buy 10 (same side as Long, no price): DENIED
    //    - Reduce-only Sell 71 (> 70 remaining, no price): DENIED
    //    - Reduce-only Sell 70 (<= 70 remaining, no price): ALLOWED!
    {
        let (mut cache, inst, acct_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &inst, acct_id, "100");
        add_open_sell_stop(&mut cache, inst.id(), acct_id, "CID-OPEN-STOP", "30");
        assert_eq!(
            cache.orders_open(None, Some(&inst.id()), None, Some(&acct_id), None).len(),
            1,
            "open sell stop must be indexed in cache.orders_open for account"
        );
        let mut engine = build_risk_engine(cache);

        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();

        submit_market_order(&mut engine, inst.id(), "CID-NOT-RO", OrderSide::Sell, "10", false);
        submit_market_order(&mut engine, inst.id(), "CID-SAME-SIDE", OrderSide::Buy, "10", true);
        submit_market_order(&mut engine, inst.id(), "CID-EXCEEDS-REM", OrderSide::Sell, "71", true);

        let denied_slice = process_handler.get_messages();
        let exec_slice = execute_handler.get_messages();
        assert_eq!(
            denied_slice.len() - d0,
            3,
            "expected 3 denials; denied={:?} exec={:?}",
            &denied_slice[d0..],
            &exec_slice[e0..]
        );
        assert_eq!(execute_handler.get_messages().len(), e0);

        submit_market_order(&mut engine, inst.id(), "CID-VALID-EXIT", OrderSide::Sell, "70", true);
        let msgs_after_valid = process_handler.get_messages();
        assert_eq!(
            execute_handler.get_messages().len(),
            e0 + 1,
            "reduce-only exit <= available_qty - open_same_side_orders must bypass no-market-price; denied msgs={:?}",
            &msgs_after_valid[d0..]
        );
    }

    // 3. Seeded SplitMix64 PBT across 60 randomized R-2 cases.
    let mut rng: u64 = 0x5232_2026_1217;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    for i in 0..60 {
        let pos_qty = (next_u64() % 400) + 1;
        let open_same = next_u64() % (pos_qty + 1);
        let req_qty = (next_u64() % (pos_qty + 100)) + 1;
        let reduce_only = (next_u64() & 1) == 1;
        let same_side = (next_u64() & 2) == 2;

        let (mut cache, inst, acct_id) = setup_no_quote_equity_cache();
        add_open_long_position(&mut cache, &inst, acct_id, &pos_qty.to_string());
        if open_same > 0 {
            add_open_sell_stop(&mut cache, inst.id(), acct_id, &format!("CID-PBT-OPEN-{i}"), &open_same.to_string());
        }
        let mut engine = build_risk_engine(cache);

        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();
        let side = if same_side { OrderSide::Buy } else { OrderSide::Sell };
        submit_market_order(
            &mut engine,
            inst.id(),
            &format!("CID-PBT-{i}"),
            side,
            &req_qty.to_string(),
            reduce_only,
        );

        let expect_allowed = reduce_only && !same_side && req_qty <= (pos_qty - open_same);
        let was_allowed = execute_handler.get_messages().len() == e0 + 1;
        let was_denied = process_handler.get_messages().len() == d0 + 1;
        assert_eq!(
            was_allowed, expect_allowed,
            "PBT R-2 mismatch i={i}: pos={pos_qty} open={open_same} req={req_qty} ro={reduce_only} same_side={same_side}"
        );
        assert_ne!(was_allowed, was_denied);
    }
}

#[test]
fn test_fixed_risk_position_sizing_boundaries_and_monotonicity_pbt() {
    let inst = InstrumentAny::Equity(equity_aapl());
    let equity = Money::from("100000.00 USD");

    // 1. Valid fixed-risk calculation
    let sz = calculate_fixed_risk_position_size(
        &inst,
        Price::from("100.00"),
        Price::from("95.00"),
        equity,
        dec!(0.01),
        dec!(0),
        dec!(1),
        None,
        dec!(1),
        1,
    )
    .expect("valid fixed risk sizing");
    assert_eq!(sz.as_decimal(), dec!(200));

    // 2. Hard limit clamps size
    let clamped = calculate_fixed_risk_position_size(
        &inst,
        Price::from("100.00"),
        Price::from("95.00"),
        equity,
        dec!(0.01),
        dec!(0),
        dec!(1),
        Some(dec!(50)),
        dec!(1),
        1,
    )
    .expect("hard_limit clamping");
    assert_eq!(clamped.as_decimal(), dec!(50));

    // 3. Invalid non-positive risk fails closed
    assert!(
        calculate_fixed_risk_position_size(
            &inst,
            Price::from("100.00"),
            Price::from("95.00"),
            equity,
            dec!(0),
            dec!(0),
            dec!(1),
            None,
            dec!(1),
            1,
        )
        .is_err()
    );

    // 4. Seeded monotonicity property across risk budgets
    let mut rng: u64 = 0x53_49_5A_45;
    for _ in 0..40 {
        rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let r1 = Decimal::from((rng % 50) + 1) / dec!(10000);
        let r2 = r1 + dec!(0.001);
        let q1 = calculate_fixed_risk_position_size(
            &inst,
            Price::from("100.00"),
            Price::from("98.00"),
            equity,
            r1,
            dec!(0),
            dec!(1),
            None,
            dec!(1),
            1,
        )
        .unwrap();
        let q2 = calculate_fixed_risk_position_size(
            &inst,
            Price::from("100.00"),
            Price::from("98.00"),
            equity,
            r2,
            dec!(0),
            dec!(1),
            None,
            dec!(1),
            1,
        )
        .unwrap();
        assert!(q2 >= q1, "higher risk budget must not shrink position size");
    }
}

fn accept_market_order_for_pbt(
    instrument_id: InstrumentId,
    account_id: AccountId,
    cid: &str,
    side: OrderSide,
    qty: &str,
    reduce_only: bool,
) -> nautilus_model::orders::OrderAny {
    let mut order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(instrument_id)
        .client_order_id(ClientOrderId::from(cid))
        .side(side)
        .quantity(Quantity::from(qty))
        .reduce_only(reduce_only)
        .build();
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
    ));
    order.apply(submitted).unwrap();
    let accepted = OrderEventAny::Accepted(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        VenueOrderId::from(format!("VEN-{cid}")),
        account_id,
        UUID4::new(),
        UnixNanos::default(),
        UnixNanos::default(),
        false,
    ));
    order.apply(accepted).unwrap();
    order
}

#[test]
fn test_r2_no_market_price_modify_and_submit_cash_margin_pbt() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let inst = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
    let account_id = AccountId::from("BINANCE-001");
    let expected_missing_price = OrderDeniedReason::MarketPriceUnavailable {
        order_type: OrderType::Market,
        instrument_id: inst.id(),
    }
    .to_string();

    let mut rng: u64 = 0x5030_4254_2026_1217;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    let mut r2_exempt_hits = 0usize;
    let mut r2_exempt_cash_hits = 0usize;
    let mut r2_exempt_margin_hits = 0usize;
    let mut r2_exempt_modify_hits = 0usize;
    let mut r2_exempt_submit_hits = 0usize;
    let mut cash_sell_asset_hits = 0usize;
    let mut cash_sell_modify_hits = 0usize;
    let mut cash_sell_submit_hits = 0usize;
    let mut cash_sell_with_pos_hits = 0usize;
    let mut missing_price_deny_hits = 0usize;

    for i in 0..160 {
        let stratum = i % 4;
        let is_margin = if stratum == 1 && (next_u64() % 4) != 0 {
            false
        } else {
            (next_u64() & 1) == 1
        };
        let is_modify = (next_u64() & 2) == 2;
        let (reduce_only, has_position, order_side, free_eth, pos_qty, open_same_side, req_qty) =
            match stratum {
                0 => {
                    // Stratified R-2 exempt candidates (both Submit and Modify, Cash and Margin, free_eth 0/1/1000).
                    let pos_qty = (next_u64() % 20) + 5;
                    let open_same_side = next_u64() % (pos_qty - 2);
                    let remaining = pos_qty - open_same_side;
                    let req_qty = if is_modify {
                        (next_u64() % (remaining - 1)) + 2
                    } else {
                        (next_u64() % remaining) + 1
                    };
                    let free_eth = match next_u64() % 3 {
                        0 => 0u64,
                        1 => 1u64,
                        _ => 1000u64,
                    };
                    (true, true, OrderSide::Sell, free_eth, pos_qty, open_same_side, req_qty)
                }
                1 => {
                    // Stratified Cash/Margin Sell uncovered / insufficient free balance cases.
                    let reduce_only = (next_u64() % 4) == 0;
                    let has_position = (next_u64() & 1) == 1;
                    let pos_qty = if has_position {
                        (next_u64() % 12) + 2
                    } else {
                        0
                    };
                    let open_same_side = if has_position {
                        next_u64() % (pos_qty + 1)
                    } else {
                        0
                    };
                    let req_qty = if is_modify {
                        (next_u64() % 20) + 2
                    } else {
                        (next_u64() % 20) + 1
                    };
                    let free_eth = match next_u64() % 4 {
                        0 | 1 => 0u64,
                        2 => 1u64,
                        _ => 1000u64,
                    };
                    (reduce_only, has_position, OrderSide::Sell, free_eth, pos_qty, open_same_side, req_qty)
                }
                2 => {
                    // Stratified Buy missing-price cases (never R-2 exempt against a Long position).
                    let reduce_only = (next_u64() & 1) == 1;
                    let has_position = (next_u64() & 2) == 2;
                    let pos_qty = if has_position {
                        (next_u64() % 20) + 2
                    } else {
                        0
                    };
                    let open_same_side = if has_position {
                        next_u64() % (pos_qty + 1)
                    } else {
                        0
                    };
                    let req_qty = if is_modify {
                        (next_u64() % 24) + 2
                    } else {
                        (next_u64() % 24) + 1
                    };
                    let free_eth = match next_u64() % 3 {
                        0 => 0u64,
                        1 => 1u64,
                        _ => 1000u64,
                    };
                    (reduce_only, has_position, OrderSide::Buy, free_eth, pos_qty, open_same_side, req_qty)
                }
                _ => {
                    // Boundary & general cases (e.g., reduce_only exceeding remaining by 1, no-position reduce_only).
                    let reduce_only = (next_u64() & 1) == 1;
                    let has_position = (next_u64() & 2) == 2;
                    let order_side = if (next_u64() % 4) == 0 {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    };
                    let free_eth = match next_u64() % 3 {
                        0 => 0u64,
                        1 => 1u64,
                        _ => 1000u64,
                    };
                    let pos_qty = if has_position {
                        (next_u64() % 20) + 2
                    } else {
                        0
                    };
                    let open_same_side = if has_position {
                        next_u64() % (pos_qty + 1)
                    } else {
                        0
                    };
                    let req_qty = if has_position && (next_u64() % 3) == 0 {
                        (pos_qty - open_same_side) + 1 + u64::from(is_modify && pos_qty == open_same_side)
                    } else if is_modify {
                        (next_u64() % 24) + 2
                    } else {
                        (next_u64() % 24) + 1
                    };
                    (reduce_only, has_position, order_side, free_eth, pos_qty, open_same_side, req_qty)
                }
            };

        let mut cache = Cache::default();
        cache.add_instrument(inst.clone()).unwrap();
        // Intentionally NO quote/trade/bar in cache (missing market price).

        let acct_type = if is_margin {
            AccountType::Margin
        } else {
            AccountType::Cash
        };
        let eth_str = format!("{free_eth} ETH");
        let state = AccountState::new(
            account_id,
            acct_type,
            vec![
                AccountBalance::new(
                    Money::from(&eth_str),
                    Money::from("0 ETH"),
                    Money::from(&eth_str),
                ),
                AccountBalance::new(
                    Money::from("100000 USDT"),
                    Money::from("0 USDT"),
                    Money::from("100000 USDT"),
                ),
            ],
            vec![],
            true,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            if is_margin { Some(Currency::USDT()) } else { None },
        );
        let account = if is_margin {
            AccountAny::Margin(MarginAccount::new(state, true))
        } else {
            AccountAny::Cash(CashAccount::new(state, true, false))
        };
        cache.add_account(account).unwrap();

        if has_position {
            let fill = OrderFilled::new(
                trader_id(),
                strategy_id_ema_cross(),
                inst.id(),
                ClientOrderId::from(format!("CID-POS-{i}")),
                VenueOrderId::from(format!("VEN-POS-{i}")),
                account_id,
                TradeId::from(format!("TRD-POS-{i}")),
                OrderSide::Buy,
                OrderType::Market,
                Quantity::from(format!("{pos_qty}.000")),
                Price::from("2000.00"),
                Currency::USDT(),
                LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                Some(PositionId::from(format!("P-PBT-{i}"))),
                Some(Money::from("0.00 USDT")),
                None,
            );
            let pos = Position::new(&inst, fill);
            cache.add_position(&pos, OmsType::Netting).unwrap();
        }

        if open_same_side > 0 {
            add_open_sell_stop(
                &mut cache,
                inst.id(),
                account_id,
                &format!("CID-OPEN-STOP-{i}"),
                &format!("{open_same_side}.000"),
            );
        }

        let target_order = if is_modify {
            let ord = accept_market_order_for_pbt(
                inst.id(),
                account_id,
                &format!("CID-MOD-{i}"),
                order_side,
                "1.000",
                reduce_only,
            );
            cache.add_order(ord.clone(), None, None, true).unwrap();
            Some(ord)
        } else {
            None
        };
        cache.build_index();

        let mut engine = build_risk_engine(cache);
        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();

        if let Some(ord) = &target_order {
            let modify = ModifyOrder::new(
                ord.trader_id(),
                None,
                ord.strategy_id(),
                ord.instrument_id(),
                ord.client_order_id(),
                ord.venue_order_id(),
                Some(Quantity::from(format!("{req_qty}.000"))),
                None,
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            );
            engine.execute(TradingCommand::ModifyOrder(modify));
        } else {
            submit_market_order(
                &mut engine,
                inst.id(),
                &format!("CID-SUB-{i}"),
                order_side,
                &format!("{req_qty}.000"),
                reduce_only,
            );
        }

        let proc_msgs = &process_handler.get_messages()[d0..];
        let exec_msgs = &execute_handler.get_messages()[e0..];
        let r2_exempt = reduce_only
            && has_position
            && order_side == OrderSide::Sell
            && req_qty + open_same_side <= pos_qty;

        // On Cash Sell without reduce_only, CashAccount checks base asset free balance before
        // market price when the sell is not covered by an open opposite position
        // (i.e. `!has_position`, or `req_qty + open_same_side > pos_qty`).
        // On covered Cash Modify (like upstream `case_2_cash_position`), Cash reduce_only without
        // position, and all Margin cases without R-2 exemption, it MUST return MarketPriceUnavailable
        // and never leak into CumulativeNotionalExceedsFreeBalance.
        let uncovered_by_position = !has_position || (req_qty + open_same_side > pos_qty);
        let cash_sell_asset_check = !is_margin
            && order_side == OrderSide::Sell
            && !reduce_only
            && uncovered_by_position
            && free_eth < req_qty;

        if r2_exempt {
            r2_exempt_hits += 1;
            if is_margin {
                r2_exempt_margin_hits += 1;
            } else {
                r2_exempt_cash_hits += 1;
            }
            if is_modify {
                r2_exempt_modify_hits += 1;
            } else {
                r2_exempt_submit_hits += 1;
            }
            assert_eq!(
                exec_msgs.len(),
                1,
                "iter={i} R-2 exempt should pass: margin={is_margin} modify={is_modify} pos={pos_qty} open={open_same_side} req={req_qty} free_eth={free_eth} proc={proc_msgs:?}"
            );
            assert!(proc_msgs.is_empty());
        } else {
            assert!(
                exec_msgs.is_empty(),
                "iter={i} non-exempt missing-price order must NOT pass: margin={is_margin} modify={is_modify} ro={reduce_only} pos={pos_qty} open={open_same_side} req={req_qty} side={order_side:?} free_eth={free_eth}"
            );
            assert_eq!(proc_msgs.len(), 1, "iter={i} expected 1 rejection event");
            let reason = proc_msgs[0].message().expect("rejection reason").as_str();
            if cash_sell_asset_check {
                cash_sell_asset_hits += 1;
                if is_modify {
                    cash_sell_modify_hits += 1;
                } else {
                    cash_sell_submit_hits += 1;
                }
                if has_position {
                    cash_sell_with_pos_hits += 1;
                }
                assert!(
                    reason.contains("CUMULATIVE_NOTIONAL_EXCEEDS_FREE_BALANCE"),
                    "iter={i} expected CumulativeNotionalExceedsFreeBalance for Cash Sell (margin={is_margin} modify={is_modify} ro={reduce_only} has_pos={has_position} pos={pos_qty} open={open_same_side} req={req_qty} free_eth={free_eth}), got: {reason}"
                );
            } else {
                missing_price_deny_hits += 1;
                assert_eq!(
                    reason, expected_missing_price,
                    "iter={i} leaked past MarketPriceUnavailable! margin={is_margin} modify={is_modify} ro={reduce_only} has_pos={has_position} pos={pos_qty} open={open_same_side} req={req_qty} side={order_side:?} free_eth={free_eth}"
                );
            }
        }
    }

    println!(
        "[cash_margin_pbt] iters=160 r2_exempt={r2_exempt_hits} (cash={r2_exempt_cash_hits}, margin={r2_exempt_margin_hits}, submit={r2_exempt_submit_hits}, modify={r2_exempt_modify_hits}) cash_sell_asset={cash_sell_asset_hits} (submit={cash_sell_submit_hits}, modify={cash_sell_modify_hits}, with_pos={cash_sell_with_pos_hits}) missing_price_deny={missing_price_deny_hits}"
    );
    assert!(r2_exempt_hits >= 25, "r2_exempt_hits={r2_exempt_hits} < 25");
    assert!(r2_exempt_cash_hits >= 10, "r2_exempt_cash_hits={r2_exempt_cash_hits} < 10");
    assert!(r2_exempt_margin_hits >= 10, "r2_exempt_margin_hits={r2_exempt_margin_hits} < 10");
    assert!(r2_exempt_submit_hits >= 10, "r2_exempt_submit_hits={r2_exempt_submit_hits} < 10");
    assert!(r2_exempt_modify_hits >= 10, "r2_exempt_modify_hits={r2_exempt_modify_hits} < 10");
    assert!(cash_sell_asset_hits >= 15, "cash_sell_asset_hits={cash_sell_asset_hits} < 15");
    assert!(cash_sell_modify_hits >= 5, "cash_sell_modify_hits={cash_sell_modify_hits} < 5");
    assert!(cash_sell_submit_hits >= 5, "cash_sell_submit_hits={cash_sell_submit_hits} < 5");
    assert!(cash_sell_with_pos_hits >= 5, "cash_sell_with_pos_hits={cash_sell_with_pos_hits} < 5");
    assert!(missing_price_deny_hits >= 25, "missing_price_deny_hits={missing_price_deny_hits} < 25");
}

#[test]
fn test_r2_no_market_price_modify_and_submit_wallet_pbt() {
    let process_handler = register_process_handler();
    let execute_handler = register_execute_handler();
    let inst = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
    let account_id = AccountId::from("BINANCE-001");
    let expected_missing_price = OrderDeniedReason::MarketPriceUnavailable {
        order_type: OrderType::Market,
        instrument_id: inst.id(),
    }
    .to_string();

    let mut rng: u64 = 0x5741_4C4C_4554_2026;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    let mut covered_reduce_only_wallet_hits = 0usize;
    let mut covered_reduce_only_wallet_modify_hits = 0usize;
    let mut sell_insufficient_free_hits = 0usize;
    let mut buy_hits = 0usize;
    let mut sell_sufficient_non_exempt_hits = 0usize;

    for i in 0..120 {
        let stratum = i % 4;
        let is_modify = (next_u64() & 1) == 1;
        let (reduce_only, has_position, order_side, free_eth, pos_qty, open_same_side, req_qty) =
            match stratum {
                0 => {
                    // Stratified Wallet R-2-shaped covered reduce-only Sell (free_eth >= req_qty, has_position, req + open <= pos).
                    // Under LRC-A R-2, AccountType::Wallet NEVER receives the no-market-price bypass!
                    let pos_qty = (next_u64() % 20) + 5;
                    let open_same_side = next_u64() % (pos_qty - 2);
                    let remaining = pos_qty - open_same_side;
                    let req_qty = if is_modify {
                        (next_u64() % (remaining - 1)) + 2
                    } else {
                        (next_u64() % remaining) + 1
                    };
                    (true, true, OrderSide::Sell, 1000u64, pos_qty, open_same_side, req_qty)
                }
                1 => {
                    // Stratified Wallet Sell with insufficient free ETH (free_eth < req_qty).
                    let reduce_only = (next_u64() & 1) == 1;
                    let has_position = (next_u64() & 2) == 2;
                    let pos_qty = if has_position {
                        (next_u64() % 20) + 2
                    } else {
                        0
                    };
                    let open_same_side = if has_position {
                        next_u64() % (pos_qty + 1)
                    } else {
                        0
                    };
                    let free_eth = next_u64() & 1;
                    let req_qty = (next_u64() % 20) + 2; // always > free_eth
                    (reduce_only, has_position, OrderSide::Sell, free_eth, pos_qty, open_same_side, req_qty)
                }
                2 => {
                    // Stratified Wallet Buy orders (Submit & Modify, with/without reduce_only/position).
                    let reduce_only = (next_u64() & 1) == 1;
                    let has_position = (next_u64() & 2) == 2;
                    let pos_qty = if has_position {
                        (next_u64() % 20) + 2
                    } else {
                        0
                    };
                    let open_same_side = if has_position {
                        next_u64() % (pos_qty + 1)
                    } else {
                        0
                    };
                    let req_qty = if is_modify {
                        (next_u64() % 24) + 2
                    } else {
                        (next_u64() % 24) + 1
                    };
                    let free_eth = match next_u64() % 3 {
                        0 => 0u64,
                        1 => 1u64,
                        _ => 1000u64,
                    };
                    (reduce_only, has_position, OrderSide::Buy, free_eth, pos_qty, open_same_side, req_qty)
                }
                _ => {
                    // Stratified Wallet Sell with sufficient free ETH, non-R2-shaped (!reduce_only or !has_position or > remaining).
                    let reduce_only = (next_u64() % 3) == 0;
                    let has_position = reduce_only && (next_u64() & 1) == 1;
                    let pos_qty = if has_position {
                        (next_u64() % 10) + 2
                    } else {
                        0
                    };
                    let open_same_side = if has_position {
                        next_u64() % (pos_qty + 1)
                    } else {
                        0
                    };
                    let req_qty = if has_position {
                        (pos_qty - open_same_side) + 1 + u64::from(is_modify && pos_qty == open_same_side)
                    } else if is_modify {
                        (next_u64() % 20) + 2
                    } else {
                        (next_u64() % 20) + 1
                    };
                    (reduce_only, has_position, OrderSide::Sell, 1000u64, pos_qty, open_same_side, req_qty)
                }
            };

        let mut cache = Cache::default();
        cache.add_instrument(inst.clone()).unwrap();

        let eth_str = format!("{free_eth} ETH");
        let state = AccountState::new(
            account_id,
            AccountType::Wallet,
            vec![
                AccountBalance::new(
                    Money::from(&eth_str),
                    Money::from("0 ETH"),
                    Money::from(&eth_str),
                ),
                AccountBalance::new(
                    Money::from("100000 USDT"),
                    Money::from("0 USDT"),
                    Money::from("100000 USDT"),
                ),
            ],
            vec![],
            true,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            None,
        );
        cache
            .add_account(AccountAny::Wallet(WalletAccount::new(state, true)))
            .unwrap();

        if has_position {
            let fill = OrderFilled::new(
                trader_id(),
                strategy_id_ema_cross(),
                inst.id(),
                ClientOrderId::from(format!("CID-W-POS-{i}")),
                VenueOrderId::from(format!("VEN-W-POS-{i}")),
                account_id,
                TradeId::from(format!("TRD-W-POS-{i}")),
                OrderSide::Buy,
                OrderType::Market,
                Quantity::from(format!("{pos_qty}.000")),
                Price::from("2000.00"),
                Currency::USDT(),
                LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                false,
                Some(PositionId::from(format!("P-W-PBT-{i}"))),
                Some(Money::from("0.00 USDT")),
                None,
            );
            let pos = Position::new(&inst, fill);
            cache.add_position(&pos, OmsType::Netting).unwrap();
        }

        if open_same_side > 0 {
            add_open_sell_stop(
                &mut cache,
                inst.id(),
                account_id,
                &format!("CID-W-OPEN-STOP-{i}"),
                &format!("{open_same_side}.000"),
            );
        }

        let target_order = if is_modify {
            let ord = accept_market_order_for_pbt(
                inst.id(),
                account_id,
                &format!("CID-W-MOD-{i}"),
                order_side,
                "1.000",
                reduce_only,
            );
            cache.add_order(ord.clone(), None, None, true).unwrap();
            Some(ord)
        } else {
            None
        };
        cache.build_index();

        let mut engine = build_risk_engine(cache);
        let d0 = process_handler.get_messages().len();
        let e0 = execute_handler.get_messages().len();

        if let Some(ord) = &target_order {
            let modify = ModifyOrder::new(
                ord.trader_id(),
                None,
                ord.strategy_id(),
                ord.instrument_id(),
                ord.client_order_id(),
                ord.venue_order_id(),
                Some(Quantity::from(format!("{req_qty}.000"))),
                None,
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            );
            engine.execute(TradingCommand::ModifyOrder(modify));
        } else {
            submit_market_order(
                &mut engine,
                inst.id(),
                &format!("CID-W-SUB-{i}"),
                order_side,
                &format!("{req_qty}.000"),
                reduce_only,
            );
        }

        let proc_msgs = &process_handler.get_messages()[d0..];
        let exec_msgs = &execute_handler.get_messages()[e0..];
        // Wallet accounts hold spot balances and enforce free base-asset checks on Sell
        // before market-price checks when free_eth < req_qty; they NEVER receive the R-2 bypass.
        let wallet_sell_insufficient_free = order_side == OrderSide::Sell && free_eth < req_qty;

        assert!(
            exec_msgs.is_empty(),
            "wallet iter={i} unpriced Wallet order must NEVER pass: modify={is_modify} ro={reduce_only} has_pos={has_position} pos={pos_qty} open={open_same_side} req={req_qty} side={order_side:?} free_eth={free_eth}"
        );
        assert_eq!(proc_msgs.len(), 1, "wallet iter={i} expected 1 rejection event");
        let reason = proc_msgs[0].message().expect("rejection reason").as_str();

        if wallet_sell_insufficient_free {
            sell_insufficient_free_hits += 1;
            assert!(
                reason.contains("CUMULATIVE_NOTIONAL_EXCEEDS_FREE_BALANCE"),
                "wallet iter={i} expected CumulativeNotionalExceedsFreeBalance (modify={is_modify} ro={reduce_only} has_pos={has_position} pos={pos_qty} open={open_same_side} req={req_qty} free_eth={free_eth}), got: {reason}"
            );
        } else {
            if order_side == OrderSide::Buy {
                buy_hits += 1;
            } else if reduce_only && has_position && req_qty + open_same_side <= pos_qty {
                covered_reduce_only_wallet_hits += 1;
                if is_modify {
                    covered_reduce_only_wallet_modify_hits += 1;
                }
            } else {
                sell_sufficient_non_exempt_hits += 1;
            }
            assert_eq!(
                reason, expected_missing_price,
                "wallet iter={i} expected MarketPriceUnavailable: modify={is_modify} ro={reduce_only} has_pos={has_position} pos={pos_qty} open={open_same_side} req={req_qty} side={order_side:?} free_eth={free_eth} reason={reason}"
            );
        }
    }

    println!(
        "[wallet_pbt] iters=120 covered_ro_wallet={covered_reduce_only_wallet_hits} (modify={covered_reduce_only_wallet_modify_hits}) sell_insufficient_free={sell_insufficient_free_hits} buy={buy_hits} sell_sufficient_non_exempt={sell_sufficient_non_exempt_hits}"
    );
    assert!(
        covered_reduce_only_wallet_hits >= 15,
        "covered_reduce_only_wallet_hits={covered_reduce_only_wallet_hits} < 15"
    );
    assert!(
        covered_reduce_only_wallet_modify_hits >= 5,
        "covered_reduce_only_wallet_modify_hits={covered_reduce_only_wallet_modify_hits} < 5"
    );
    assert!(
        sell_insufficient_free_hits >= 15,
        "sell_insufficient_free_hits={sell_insufficient_free_hits} < 15"
    );
    assert!(buy_hits >= 15, "buy_hits={buy_hits} < 15");
    assert!(
        sell_sufficient_non_exempt_hits >= 15,
        "sell_sufficient_non_exempt_hits={sell_sufficient_non_exempt_hits} < 15"
    );
}
