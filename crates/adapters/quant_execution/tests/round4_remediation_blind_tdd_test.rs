// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
// -------------------------------------------------------------------------------------------------

//! Blind behavioral regression tests for Round 4 `nautilus-quant-execution` fixes (`D5-P1-9`):
//! - `validate_entry_modify` enforces `stop_loss_price > 0`, LONG (`stop < entry_ref`) / SHORT
//!   (`stop > entry_ref`) directional ordering, and `STOP_LOSS_FLOOR_VIOLATION`
//!   (`effective_stop_floor` / `effective_stop_ceiling`), even when modifying ONLY
//!   `stop_loss_price` or ONLY `new_qty`.

use nautilus_common::{
    cache::Cache,
    messages::execution::{ModifyOrder, TradingCommand},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::QuoteTick,
    enums::{ContingencyType, OrderSide, OrderStatus, TimeInForce, TriggerType},
    events::{OrderAccepted, OrderEventAny, OrderSubmitted},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, StrategyId, Symbol,
        TraderId, VenueOrderId,
    },
    instruments::{Equity, Instrument, InstrumentAny},
    orders::{LimitOrder, Order, OrderAny, StopMarketOrder},
    types::{Currency, Price, Quantity},
};
use nautilus_quant_execution::{
    RustOrderIntentMode, RustPlanGateEngine, RustPlanGateOrderRequest, RustPlanItemEnvelope,
    models::{
        EntryModifyRequest, ModifyMarketContext, ModifyOrderDeltas,
        ReduceOnlyVerificationContext, RustStopFloorPolicy,
    },
};
use nautilus_risk::PreTradeRiskGate;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

const TS_NOW: u64 = 1_700_000_000_000_000_000;
const TS_FUTURE: i64 = 1_900_000_000_000_000_000;

fn make_equity(symbol: &str) -> InstrumentAny {
    Equity::builder()
        .instrument_id(InstrumentId::from(format!("{symbol}.ALPACA").as_str()))
        .raw_symbol(Symbol::from(symbol))
        .currency(Currency::USD())
        .price_precision(2)
        .price_increment(Price::from("0.01"))
        .lot_size(Quantity::from("1"))
        .ts_event(UnixNanos::from(TS_NOW))
        .ts_init(UnixNanos::from(TS_NOW))
        .build()
        .unwrap()
        .into_any()
}

fn make_quote(inst_id: InstrumentId, bid: &str, ask: &str) -> QuoteTick {
    QuoteTick::new(
        inst_id,
        Price::from(bid),
        Price::from(ask),
        Quantity::from("1000"),
        Quantity::from("1000"),
        UnixNanos::from(TS_NOW),
        UnixNanos::from(TS_NOW),
    )
}

fn make_item(
    symbol: &str,
    side: &str,
    target_qty: Decimal,
    target_notional: Decimal,
    initial_stop_price: Decimal,
    max_risk_budget_usd: Decimal,
) -> RustPlanItemEnvelope {
    RustPlanItemEnvelope {
        item_id: format!("item-{symbol}"),
        plan_id: "plan-r4".to_string(),
        symbol: symbol.to_string(),
        side: side.to_string(),
        status: "ARMED".to_string(),
        target_qty,
        approved_qty_cap: target_qty,
        target_notional_usd: target_notional,
        filled_qty: dec!(0),
        valid_until_ns: TS_FUTURE,
        valid_until_iso: "2030-01-01T00:00:00Z".to_string(),
        limit_collar_pct: dec!(0.50),
        limit_collar_atr: dec!(0.50),
        initial_stop_price,
        max_risk_budget_usd,
        daily_atr_14: Some(dec!(2.00)),
        quote_stale_ns: 0,
    }
}

fn make_modify_req(
    symbol: &str,
    new_qty: Option<Decimal>,
    current_qty: Decimal,
    current_limit_price: Option<Decimal>,
    stop_loss_price: Option<Decimal>,
) -> EntryModifyRequest {
    EntryModifyRequest {
        symbol: symbol.to_string(),
        deltas: ModifyOrderDeltas {
            new_qty,
            current_qty,
            new_limit_price: None,
            current_limit_price,
            new_trigger_price: None,
        },
        market_ctx: ModifyMarketContext {
            stop_loss_price,
            reference_price: None,
            atr: None,
            evaluation_ts_ns: TS_NOW as i64,
            evaluation_ts_iso: "2026-10-22T14:30:00Z".to_string(),
        },
    }
}

#[test]
fn test_round4_d5_p1_9_validate_entry_modify_enforces_stop_loss_when_only_stop_or_qty_modified() {
    let engine = RustPlanGateEngine::new(false, String::new());
    // LONG: implied_plan_ref = 100.00, initial_stop_price = 90.00, max_risk_budget_usd = 500
    engine.upsert_plan_item(
        make_item("AAPL", "LONG", dec!(10), dec!(1000), dec!(90.00), dec!(500)),
        false,
    );
    // SHORT: implied_plan_ref = 100.00, initial_stop_price = 110.00, max_risk_budget_usd = 500
    engine.upsert_plan_item(
        make_item("TSLA", "SHORT", dec!(10), dec!(1000), dec!(110.00), dec!(500)),
        false,
    );

    // 1) Modifying ONLY `stop_loss_price` (new_qty=None, new_limit_price=None, new_trigger_price=None)
    // 1a. LONG stop <= 0 -> INVALID_STOP_LOSS_PRICE
    for bad_stop in [dec!(0), dec!(-5.00)] {
        let err = engine
            .validate_entry_modify(&make_modify_req(
                "AAPL",
                None,
                dec!(10),
                Some(dec!(100.00)),
                Some(bad_stop),
            ))
            .expect_err("zero/negative stop must fail");
        assert!(err.contains("INVALID_STOP_LOSS_PRICE"), "got: {err}");
    }

    // 1b. LONG stop >= entry_ref -> INVALID_STOP_LOSS_PRICE
    for bad_long_stop in [dec!(100.00), dec!(102.00)] {
        let err = engine
            .validate_entry_modify(&make_modify_req(
                "AAPL",
                None,
                dec!(10),
                Some(dec!(100.00)),
                Some(bad_long_stop),
            ))
            .expect_err("LONG stop >= entry_ref must fail");
        assert!(err.contains("INVALID_STOP_LOSS_PRICE"), "got: {err}");
    }

    // 1c. LONG stop < effective_stop_floor (90.00) -> STOP_LOSS_FLOOR_VIOLATION
    let err_floor = engine
        .validate_entry_modify(&make_modify_req(
            "AAPL",
            None,
            dec!(10),
            Some(dec!(100.00)),
            Some(dec!(89.50)),
        ))
        .expect_err("LONG stop below initial_stop_price must fail");
    assert!(
        err_floor.contains("STOP_LOSS_FLOOR_VIOLATION"),
        "got: {err_floor}"
    );

    // 1d. LONG gap-down branch (`entry_ref <= initial_stop_price`):
    //     validate_entry_modify enforces StrictPlanInitialStop (90.00), so stop=79.00 (< 90.00)
    //     at current_limit_price=88.00 is rejected with STOP_LOSS_FLOOR_VIOLATION.
    let err_gap_floor = engine
        .validate_entry_modify(&make_modify_req(
            "AAPL",
            None,
            dec!(10),
            Some(dec!(88.00)),
            Some(dec!(77.50)),
        ))
        .expect_err("LONG gap-down stop below initial_stop_price must fail under StrictPlanInitialStop");
    assert!(
        err_gap_floor.contains("STOP_LOSS_FLOOR_VIOLATION"),
        "got: {err_gap_floor}"
    );
    let err_gap_strict = engine
        .validate_entry_modify(&make_modify_req(
            "AAPL",
            None,
            dec!(10),
            Some(dec!(88.00)),
            Some(dec!(79.00)),
        ))
        .expect_err("validate_entry_modify enforces StrictPlanInitialStop (79.00 < 90.00)");
    assert!(
        err_gap_strict.contains("STOP_LOSS_FLOOR_VIOLATION"),
        "got: {err_gap_strict}"
    );
    assert!(
        engine
            .validate_entry_modify(&make_modify_req(
                "AAPL",
                None,
                dec!(10),
                Some(dec!(98.00)),
                Some(dec!(91.00)),
            ))
            .is_ok()
    );

    //     Multi-period gap-down CollarTranslatedDistance (on evaluate_and_reserve):
    //     implied_plan_ref=100, initial_stop=90 => max_plan_stop_dist=10.
    //     With reference_price=88 (<=90), effective_stop_floor = 88 - 10 = 78.
    let gap_engine = RustPlanGateEngine::new(false, String::new());
    gap_engine.upsert_plan_item(
        make_item("AAPL", "LONG", dec!(10), dec!(1000), dec!(90.00), dec!(500)),
        false,
    );
    let gap_long_base = RustPlanGateOrderRequest {
        client_order_id: "GAP-L-1".to_string(),
        strategy_id: "STRAT-R4".to_string(),
        instrument_id: "AAPL.ALPACA".to_string(),
        symbol: "AAPL".to_string(),
        venue: "ALPACA".to_string(),
        order_side: "BUY".to_string(),
        order_type: "LIMIT".to_string(),
        quantity: dec!(5),
        intent_mode: RustOrderIntentMode::EntryCollarMarket,
        evaluation_ts_ns: TS_NOW as i64,
        evaluation_ts_iso: "2026-10-22T14:30:00Z".to_string(),
        limit_price: Some(dec!(88.00)),
        reference_price: Some(dec!(88.00)),
        atr: Some(dec!(2.00)),
        cache_open_entry_qty: dec!(0),
        cache_filled_entry_qty: dec!(0),
        stop_loss_price: Some(dec!(77.50)),
        stop_floor_policy: RustStopFloorPolicy::CollarTranslatedDistance,
        reduce_only_ctx: None,
    };
    let d_gap_bad = gap_engine.evaluate_and_reserve(&gap_long_base);
    assert!(!d_gap_bad.allowed);
    assert!(
        d_gap_bad
            .reason
            .unwrap_or_default()
            .contains("STOP_LOSS_BELOW_PLAN_FLOOR")
    );
    let mut gap_long_ok = gap_long_base;
    gap_long_ok.client_order_id = "GAP-L-2".to_string();
    gap_long_ok.stop_loss_price = Some(dec!(79.00));
    let d_gap_ok = gap_engine.evaluate_and_reserve(&gap_long_ok);
    assert!(
        d_gap_ok.allowed,
        "CollarTranslatedDistance should admit stop 79.00 >= 78.00, got {:?}",
        d_gap_ok.reason
    );

    // 1e. SHORT stop <= 0 / stop <= entry_ref / stop > effective_stop_ceiling
    let err_short_dir = engine
        .validate_entry_modify(&make_modify_req(
            "TSLA",
            None,
            dec!(10),
            Some(dec!(100.00)),
            Some(dec!(99.00)),
        ))
        .expect_err("SHORT stop <= entry_ref must fail");
    assert!(
        err_short_dir.contains("INVALID_STOP_LOSS_PRICE"),
        "got: {err_short_dir}"
    );

    let err_short_ceil = engine
        .validate_entry_modify(&make_modify_req(
            "TSLA",
            None,
            dec!(10),
            Some(dec!(100.00)),
            Some(dec!(111.00)),
        ))
        .expect_err("SHORT stop > effective_stop_ceiling must fail");
    assert!(
        err_short_ceil.contains("STOP_LOSS_FLOOR_VIOLATION"),
        "got: {err_short_ceil}"
    );

    // SHORT gap-up branch: validate_entry_modify enforces StrictPlanInitialStop (110.00),
    // while CollarTranslatedDistance translates ceiling = 112 + 10 = 122 on evaluate_and_reserve.
    let err_short_gap_ceil = engine
        .validate_entry_modify(&make_modify_req(
            "TSLA",
            None,
            dec!(10),
            Some(dec!(112.00)),
            Some(dec!(123.00)),
        ))
        .expect_err("SHORT gap-up stop above initial_stop_price must fail under StrictPlanInitialStop");
    assert!(
        err_short_gap_ceil.contains("STOP_LOSS_FLOOR_VIOLATION"),
        "got: {err_short_gap_ceil}"
    );
    let err_short_gap_strict = engine
        .validate_entry_modify(&make_modify_req(
            "TSLA",
            None,
            dec!(10),
            Some(dec!(112.00)),
            Some(dec!(120.00)),
        ))
        .expect_err("validate_entry_modify enforces StrictPlanInitialStop (120.00 > 110.00)");
    assert!(
        err_short_gap_strict.contains("STOP_LOSS_FLOOR_VIOLATION"),
        "got: {err_short_gap_strict}"
    );
    assert!(
        engine
            .validate_entry_modify(&make_modify_req(
                "TSLA",
                None,
                dec!(10),
                Some(dec!(102.00)),
                Some(dec!(109.00)),
            ))
            .is_ok()
    );

    gap_engine.upsert_plan_item(
        make_item("TSLA", "SHORT", dec!(10), dec!(1000), dec!(110.00), dec!(500)),
        false,
    );
    let gap_short_base = RustPlanGateOrderRequest {
        client_order_id: "GAP-S-1".to_string(),
        strategy_id: "STRAT-R4".to_string(),
        instrument_id: "TSLA.ALPACA".to_string(),
        symbol: "TSLA".to_string(),
        venue: "ALPACA".to_string(),
        order_side: "SELL".to_string(),
        order_type: "LIMIT".to_string(),
        quantity: dec!(5),
        intent_mode: RustOrderIntentMode::EntryCollarMarket,
        evaluation_ts_ns: TS_NOW as i64,
        evaluation_ts_iso: "2026-10-22T14:30:00Z".to_string(),
        limit_price: Some(dec!(112.00)),
        reference_price: Some(dec!(112.00)),
        atr: Some(dec!(2.00)),
        cache_open_entry_qty: dec!(0),
        cache_filled_entry_qty: dec!(0),
        stop_loss_price: Some(dec!(123.00)),
        stop_floor_policy: RustStopFloorPolicy::CollarTranslatedDistance,
        reduce_only_ctx: None,
    };
    let d_short_gap_bad = gap_engine.evaluate_and_reserve(&gap_short_base);
    assert!(!d_short_gap_bad.allowed);
    assert!(
        d_short_gap_bad
            .reason
            .unwrap_or_default()
            .contains("STOP_LOSS_ABOVE_PLAN_CEILING")
    );
    let mut gap_short_ok = gap_short_base;
    gap_short_ok.client_order_id = "GAP-S-2".to_string();
    gap_short_ok.stop_loss_price = Some(dec!(120.00));
    let d_short_gap_ok = gap_engine.evaluate_and_reserve(&gap_short_ok);
    assert!(
        d_short_gap_ok.allowed,
        "CollarTranslatedDistance should admit SHORT stop 120.00 <= 122.00, got {:?}",
        d_short_gap_ok.reason
    );

    // 2) Modifying ONLY `new_qty` (new_limit_price=None, new_trigger_price=None)
    //    must STILL validate stop_loss_price & risk budget!
    let err_qty_only_floor = engine
        .validate_entry_modify(&make_modify_req(
            "AAPL",
            Some(dec!(8)),
            dec!(10),
            Some(dec!(100.00)),
            Some(dec!(85.00)),
        ))
        .expect_err("qty-only modify with stop below floor must fail");
    assert!(
        err_qty_only_floor.contains("STOP_LOSS_FLOOR_VIOLATION"),
        "got: {err_qty_only_floor}"
    );

    let err_qty_only_dir = engine
        .validate_entry_modify(&make_modify_req(
            "AAPL",
            Some(dec!(8)),
            dec!(10),
            Some(dec!(100.00)),
            Some(dec!(101.00)),
        ))
        .expect_err("qty-only modify with LONG stop >= entry_ref must fail");
    assert!(
        err_qty_only_dir.contains("INVALID_STOP_LOSS_PRICE"),
        "got: {err_qty_only_dir}"
    );

    // Budget enforcement when modifying ONLY `new_qty` (`stop_loss_price = None`, uses `initial_stop_price`)
    let tight_budget_engine = RustPlanGateEngine::new(false, String::new());
    tight_budget_engine.upsert_plan_item(
        make_item("NVDA", "LONG", dec!(10), dec!(1000), dec!(90.00), dec!(50)),
        false,
    );
    let err_qty_budget = tight_budget_engine
        .validate_entry_modify(&make_modify_req(
            "NVDA",
            Some(dec!(8)),
            dec!(10),
            Some(dec!(100.00)),
            None,
        ))
        .expect_err("qty-only modify exceeding risk budget must fail");
    assert!(
        err_qty_budget.contains("RISK_BUDGET_EXCEEDED"),
        "got: {err_qty_budget}"
    );
    assert!(
        tight_budget_engine
            .validate_entry_modify(&make_modify_req(
                "NVDA",
                Some(dec!(5)),
                dec!(10),
                Some(dec!(100.00)),
                None,
            ))
            .is_ok()
    );
}

#[test]
fn test_round4_d5_p1_9_pretrade_risk_gate_qty_only_modify_command_enforces_stop_floor() {
    let inst = make_equity("AAPL");
    let mut cache = Cache::default();
    cache.add_instrument(inst.clone()).unwrap();
    cache
        .add_quote(make_quote(inst.id(), "99.90", "100.00"))
        .unwrap();

    let gate = RustPlanGateEngine::new(false, String::new());
    gate.upsert_plan_item(
        make_item("AAPL", "LONG", dec!(10), dec!(1000), dec!(90.00), dec!(500)),
        false,
    );

    let mut entry = OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("STRAT-001"),
        inst.id(),
        ClientOrderId::from("CID-R4-QTYMOD"),
        OrderSide::Buy,
        Quantity::from("10"),
        Price::from("100.00"),
        TimeInForce::Day,
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        Some(ContingencyType::Oto),
        Some(OrderListId::from("OL-R4-QTYMOD")),
        Some(vec![ClientOrderId::from("CID-R4-SL")]),
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
    ));
    let sub = OrderSubmitted::new(
        entry.trader_id(),
        entry.strategy_id(),
        entry.instrument_id(),
        entry.client_order_id(),
        AccountId::from("ALPACA-001"),
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        UnixNanos::from(TS_NOW),
    );
    entry.apply(OrderEventAny::Submitted(sub)).unwrap();
    let acc = OrderAccepted::new(
        entry.trader_id(),
        entry.strategy_id(),
        entry.instrument_id(),
        entry.client_order_id(),
        VenueOrderId::from("VEN-R4-QTYMOD"),
        AccountId::from("ALPACA-001"),
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        UnixNanos::from(TS_NOW),
        false,
    );
    entry.apply(OrderEventAny::Accepted(acc)).unwrap();
    assert_eq!(entry.status(), OrderStatus::Accepted);

    let sl = OrderAny::StopMarket(StopMarketOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("STRAT-001"),
        inst.id(),
        ClientOrderId::from("CID-R4-SL"),
        OrderSide::Sell,
        Quantity::from("10"),
        Price::from("85.00"),
        TriggerType::LastPrice,
        TimeInForce::Gtc,
        None,
        true,
        false,
        None,
        None,
        None,
        None,
        Some(OrderListId::from("OL-R4-QTYMOD")),
        None,
        Some(ClientOrderId::from("CID-R4-QTYMOD")),
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
    ));
    cache
        .add_order(entry.clone(), None, Some(ClientId::from("ALPACA")), false)
        .unwrap();
    cache
        .add_order(sl, None, Some(ClientId::from("ALPACA")), false)
        .unwrap();

    // Modify ONLY quantity (price=None, trigger_price=None) via PreTradeRiskGate::check_command
    let mod_cmd = TradingCommand::ModifyOrder(ModifyOrder::new(
        entry.trader_id(),
        Some(ClientId::from("ALPACA")),
        entry.strategy_id(),
        entry.instrument_id(),
        entry.client_order_id(),
        entry.venue_order_id(),
        Some(Quantity::from("8")),
        None,
        None,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        None,
        None,
    ));
    let err = gate
        .check_command(&mod_cmd, &cache, UnixNanos::from(TS_NOW))
        .expect_err("qty-only ModifyOrder with violating stop_loss_price must be denied");
    assert!(err.contains("STOP_LOSS_FLOOR_VIOLATION"), "got: {err}");
}

#[test]
fn test_w2_10_rust_order_intent_mode_bijection_and_contradiction_fail_closed() {
    let valid_cases = [
        (
            (false, false, false),
            RustOrderIntentMode::EntryExplicitLimit,
            "ENTRY_EXPLICIT_LIMIT",
            (false, false, false, false),
        ),
        (
            (false, false, true),
            RustOrderIntentMode::EntryCollarMarket,
            "ENTRY_COLLAR_MARKET",
            (false, true, false, false),
        ),
        (
            (false, true, false),
            RustOrderIntentMode::ExitIntent,
            "EXIT_INTENT",
            (true, false, false, true),
        ),
        (
            (true, false, false),
            RustOrderIntentMode::ReduceOnlyOrder,
            "REDUCE_ONLY_ORDER",
            (true, false, true, false),
        ),
        (
            (true, true, false),
            RustOrderIntentMode::ReduceOnlyExit,
            "REDUCE_ONLY_EXIT",
            (true, false, true, true),
        ),
    ];

    for (
        (is_reduce_only, is_exit_intent, collar_market_order),
        expected_mode,
        expected_wire,
        (exp_exit_or_reduce, exp_collar, exp_reduce, exp_exit),
    ) in valid_cases
    {
        let mode =
            RustOrderIntentMode::from_flags(is_reduce_only, is_exit_intent, collar_market_order)
                .expect("valid flag combination must map cleanly");
        assert_eq!(mode, expected_mode);
        assert_eq!(mode.as_str(), expected_wire);
        assert_eq!(RustOrderIntentMode::parse_str(expected_wire), Ok(expected_mode));
        assert_eq!(mode.is_exit_or_reduce_only(), exp_exit_or_reduce);
        assert_eq!(mode.allows_collar_market_entry(), exp_collar);
        assert_eq!(mode.is_reduce_only(), exp_reduce);
        assert_eq!(mode.is_exit_intent(), exp_exit);
    }

    // Contradictory intent flags (`collar_market_order == true` with reduce-only or exit intent)
    for (is_reduce_only, is_exit_intent, collar_market_order) in [
        (true, false, true),
        (false, true, true),
        (true, true, true),
    ] {
        assert!(
            RustOrderIntentMode::from_flags(is_reduce_only, is_exit_intent, collar_market_order)
                .is_err(),
            "contradictory flags ({is_reduce_only}, {is_exit_intent}, {collar_market_order}) must fail closed"
        );
    }

    // Unknown string wire values must fail closed
    for bad_raw in ["", "INVALID", "entry_explicit_limit", "COLLAR_MARKET"] {
        assert!(
            RustOrderIntentMode::parse_str(bad_raw).is_err(),
            "unknown intent mode {bad_raw:?} must fail closed"
        );
    }
}

fn make_ro_req(
    cid: &str,
    symbol: &str,
    order_side: &str,
    qty: Decimal,
    intent_mode: RustOrderIntentMode,
    reduce_only_ctx: Option<ReduceOnlyVerificationContext>,
) -> RustPlanGateOrderRequest {
    let base = RustPlanGateOrderRequest {
        client_order_id: cid.to_string(),
        strategy_id: "STRAT-R1".to_string(),
        instrument_id: format!("{symbol}.ALPACA"),
        symbol: symbol.to_string(),
        venue: "ALPACA".to_string(),
        order_side: order_side.to_string(),
        order_type: "LIMIT".to_string(),
        quantity: qty,
        intent_mode,
        evaluation_ts_ns: TS_NOW as i64,
        evaluation_ts_iso: "2026-10-22T14:30:00Z".to_string(),
        limit_price: Some(dec!(100.00)),
        reference_price: Some(dec!(100.00)),
        atr: Some(dec!(2.00)),
        cache_open_entry_qty: dec!(0),
        cache_filled_entry_qty: dec!(0),
        stop_loss_price: None,
        stop_floor_policy: RustStopFloorPolicy::StrictPlanInitialStop,
        reduce_only_ctx: None,
    };
    match reduce_only_ctx {
        Some(ctx) => base.with_reduce_only_ctx(ctx),
        None => base,
    }
}

fn ro_ctx(
    open_position_qty: Decimal,
    reserved_same_side_qty: Decimal,
    batch_exclusion_group: Option<&str>,
) -> Option<ReduceOnlyVerificationContext> {
    Some(ReduceOnlyVerificationContext {
        open_position_qty,
        reserved_same_side_qty,
        batch_exclusion_group: batch_exclusion_group.map(str::to_string),
    })
}

#[test]
fn test_wave_r1_reduce_only_ctx_unverified_overcommit_and_batch_accumulation() {
    let engine = RustPlanGateEngine::new(false, String::new());
    engine.upsert_plan_item(
        make_item("AAPL", "LONG", dec!(50), dec!(5000), dec!(90.00), dec!(500)),
        false,
    );
    engine.upsert_plan_item(
        make_item("MSFT", "LONG", dec!(50), dec!(5000), dec!(90.00), dec!(500)),
        false,
    );

    // 1) Missing reduce_only_ctx must fail closed with REDUCE_ONLY_UNVERIFIED across all
    //    exit/reduce-only intent modes (single evaluate_and_reserve and atomic batch).
    for (idx, mode) in [
        RustOrderIntentMode::ReduceOnlyOrder,
        RustOrderIntentMode::ExitIntent,
        RustOrderIntentMode::ReduceOnlyExit,
    ]
    .into_iter()
    .enumerate()
    {
        let cid = format!("R1-UNV-{idx}");
        let d = engine.evaluate_and_reserve(&make_ro_req(
            &cid,
            "AAPL",
            "SELL",
            dec!(5),
            mode,
            None,
        ));
        assert!(!d.allowed, "mode {mode:?} with None ctx must be denied");
        let reason = d.reason.unwrap_or_default();
        assert!(
            reason.contains("REDUCE_ONLY_UNVERIFIED"),
            "mode {mode:?} expected REDUCE_ONLY_UNVERIFIED, got: {reason}"
        );
        assert!(!engine.has_admitted_reservation(&cid));
    }

    // Batch atomicity: valid entry + unverified reduce-only leg must fail closed with zero leakage.
    let valid_entry = RustPlanGateOrderRequest {
        client_order_id: "R1-ENT-UNV".to_string(),
        strategy_id: "STRAT-R1".to_string(),
        instrument_id: "AAPL.ALPACA".to_string(),
        symbol: "AAPL".to_string(),
        venue: "ALPACA".to_string(),
        order_side: "BUY".to_string(),
        order_type: "LIMIT".to_string(),
        quantity: dec!(10),
        intent_mode: RustOrderIntentMode::EntryExplicitLimit,
        evaluation_ts_ns: TS_NOW as i64,
        evaluation_ts_iso: "2026-10-22T14:30:00Z".to_string(),
        limit_price: Some(dec!(100.00)),
        reference_price: Some(dec!(100.00)),
        atr: Some(dec!(2.00)),
        cache_open_entry_qty: dec!(0),
        cache_filled_entry_qty: dec!(0),
        stop_loss_price: Some(dec!(95.00)),
        stop_floor_policy: RustStopFloorPolicy::StrictPlanInitialStop,
        reduce_only_ctx: None,
    };
    let unv_exit = make_ro_req(
        "R1-EXIT-UNV-BATCH",
        "AAPL",
        "SELL",
        dec!(5),
        RustOrderIntentMode::ReduceOnlyOrder,
        None,
    );
    let err_batch_unv = engine
        .evaluate_and_reserve_batch(&[valid_entry.clone(), unv_exit])
        .expect_err("batch with unverified reduce-only leg must fail");
    assert!(
        err_batch_unv.contains("REDUCE_ONLY_UNVERIFIED"),
        "expected REDUCE_ONLY_UNVERIFIED, got: {err_batch_unv}"
    );
    assert_eq!(engine.reserved_qty("AAPL"), dec!(0));
    assert!(!engine.has_admitted_reservation("R1-ENT-UNV"));

    // 2) Insufficient / overcommitted position capacity must fail closed with REDUCE_ONLY_OVERCOMMIT.
    for (label, open_qty, reserved_qty, req_qty) in [
        ("flat_account", dec!(0), dec!(0), dec!(10)),
        ("over_open_pos", dec!(10), dec!(0), dec!(11)),
        ("over_after_reserved", dec!(10), dec!(4), dec!(7)),
        ("reserved_exceeds_open", dec!(5), dec!(8), dec!(1)),
        ("negative_open_pos", dec!(-1), dec!(0), dec!(1)),
    ] {
        let req = make_ro_req(
            &format!("R1-OC-{label}"),
            "AAPL",
            "SELL",
            req_qty,
            RustOrderIntentMode::ReduceOnlyOrder,
            ro_ctx(open_qty, reserved_qty, None),
        );
        let d = engine.evaluate_and_reserve(&req);
        assert!(!d.allowed, "case {label} must be rejected");
        let reason = d.reason.unwrap_or_default();
        assert!(
            reason.contains("REDUCE_ONLY_OVERCOMMIT"),
            "case {label} expected REDUCE_ONLY_OVERCOMMIT, got: {reason}"
        );
    }

    // Exact boundary (4 reserved + 6 requested == 10 open) must be admitted.
    let exact_ok = engine.evaluate_and_reserve(&make_ro_req(
        "R1-OK-EXACT",
        "AAPL",
        "SELL",
        dec!(6),
        RustOrderIntentMode::ReduceOnlyOrder,
        ro_ctx(dec!(10), dec!(4), None),
    ));
    assert!(
        exact_ok.allowed,
        "exact boundary reduce-only order must be admitted, got: {:?}",
        exact_ok.reason
    );

    // 3) Batch accumulation via `batch_exclusion_group: Option<String>`.
    // 3a) Un-grouped (`None`) legs accumulate: 6 + 5 = 11 > 10 -> REDUCE_ONLY_OVERCOMMIT.
    let err_ungrouped = engine
        .evaluate_and_reserve_batch(&[
            make_ro_req(
                "R1-NG-1",
                "AAPL",
                "SELL",
                dec!(6),
                RustOrderIntentMode::ReduceOnlyOrder,
                ro_ctx(dec!(10), dec!(0), None),
            ),
            make_ro_req(
                "R1-NG-2",
                "AAPL",
                "SELL",
                dec!(5),
                RustOrderIntentMode::ReduceOnlyOrder,
                ro_ctx(dec!(10), dec!(0), None),
            ),
        ])
        .expect_err("ungrouped batch 6+5>10 must fail");
    assert!(
        err_ungrouped.contains("REDUCE_ONLY_OVERCOMMIT"),
        "expected REDUCE_ONLY_OVERCOMMIT, got: {err_ungrouped}"
    );

    // 3b) Un-grouped exact boundary: 2 (reserved) + 4 + 4 == 10 -> Ok.
    let ok_ungrouped = engine.evaluate_and_reserve_batch(&[
        make_ro_req(
            "R1-NG-OK-1",
            "AAPL",
            "SELL",
            dec!(4),
            RustOrderIntentMode::ReduceOnlyOrder,
            ro_ctx(dec!(10), dec!(2), None),
        ),
        make_ro_req(
            "R1-NG-OK-2",
            "AAPL",
            "SELL",
            dec!(4),
            RustOrderIntentMode::ReduceOnlyOrder,
            ro_ctx(dec!(10), dec!(2), None),
        ),
    ]);
    assert!(
        ok_ungrouped.is_ok(),
        "ungrouped batch 2+4+4==10 must be admitted, got: {ok_ungrouped:?}"
    );

    // 3c) Empty string group `Some("")` must NOT share mutual-exclusion max: 6 + 5 > 10 -> REDUCE_ONLY_OVERCOMMIT.
    let err_empty_group = engine
        .evaluate_and_reserve_batch(&[
            make_ro_req(
                "R1-EG-1",
                "AAPL",
                "SELL",
                dec!(6),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(10), dec!(0), Some("")),
            ),
            make_ro_req(
                "R1-EG-2",
                "AAPL",
                "SELL",
                dec!(5),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(10), dec!(0), Some("")),
            ),
        ])
        .expect_err("empty batch_exclusion_group must not share mutual exclusion");
    assert!(
        err_empty_group.contains("REDUCE_ONLY_OVERCOMMIT"),
        "expected REDUCE_ONLY_OVERCOMMIT for empty group, got: {err_empty_group}"
    );

    // 3d) Same non-empty group `Some("g1")` shares capacity (`max`): max(10, 10) == 10 -> Ok.
    let ok_same_group = engine.evaluate_and_reserve_batch(&[
        make_ro_req(
            "R1-G1-OK-TP",
            "AAPL",
            "SELL",
            dec!(10),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(10), dec!(0), Some("g1")),
        ),
        make_ro_req(
            "R1-G1-OK-SL",
            "AAPL",
            "SELL",
            dec!(10),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(10), dec!(0), Some("g1")),
        ),
    ]);
    assert!(
        ok_same_group.is_ok(),
        "same batch_exclusion_group g1 (10/10 on open=10) must be admitted, got: {ok_same_group:?}"
    );

    // 3e) Same non-empty group exceeding open qty: max(10, 11) > 10 -> REDUCE_ONLY_OVERCOMMIT.
    let err_same_group_over = engine
        .evaluate_and_reserve_batch(&[
            make_ro_req(
                "R1-G1-BAD-TP",
                "AAPL",
                "SELL",
                dec!(10),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(10), dec!(0), Some("g1")),
            ),
            make_ro_req(
                "R1-G1-BAD-SL",
                "AAPL",
                "SELL",
                dec!(11),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(10), dec!(0), Some("g1")),
            ),
        ])
        .expect_err("same group g1 with leg 11 > 10 must fail");
    assert!(
        err_same_group_over.contains("REDUCE_ONLY_OVERCOMMIT"),
        "expected REDUCE_ONLY_OVERCOMMIT, got: {err_same_group_over}"
    );

    // 3f) Regression [F01#H3]/[F02#H1]: Two independent OCO groups `Some("g1")` {TP1=100, SL1=100}
    //     and `Some("g2")` {TP2=100, SL2=100} on open=100 accumulate group maxes -> 200 > 100 -> REDUCE_ONLY_OVERCOMMIT!
    let err_two_groups = engine
        .evaluate_and_reserve_batch(&[
            make_ro_req(
                "R1-2G-TP1",
                "AAPL",
                "SELL",
                dec!(100),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(100), dec!(0), Some("g1")),
            ),
            make_ro_req(
                "R1-2G-SL1",
                "AAPL",
                "SELL",
                dec!(100),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(100), dec!(0), Some("g1")),
            ),
            make_ro_req(
                "R1-2G-TP2",
                "AAPL",
                "SELL",
                dec!(100),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(100), dec!(0), Some("g2")),
            ),
            make_ro_req(
                "R1-2G-SL2",
                "AAPL",
                "SELL",
                dec!(100),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(100), dec!(0), Some("g2")),
            ),
        ])
        .expect_err("two independent OCO groups g1(100) + g2(100) on open=100 must fail");
    assert!(
        err_two_groups.contains("REDUCE_ONLY_OVERCOMMIT"),
        "expected REDUCE_ONLY_OVERCOMMIT for two independent OCO groups, got: {err_two_groups}"
    );

    // Contrast: two independent OCO groups whose maxes sum to open_position_qty (60 + 40 == 100) succeed.
    let ok_two_groups_fit = engine.evaluate_and_reserve_batch(&[
        make_ro_req(
            "R1-2G-OK-TP1",
            "AAPL",
            "SELL",
            dec!(60),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(100), dec!(0), Some("g1")),
        ),
        make_ro_req(
            "R1-2G-OK-SL1",
            "AAPL",
            "SELL",
            dec!(60),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(100), dec!(0), Some("g1")),
        ),
        make_ro_req(
            "R1-2G-OK-TP2",
            "AAPL",
            "SELL",
            dec!(40),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(100), dec!(0), Some("g2")),
        ),
        make_ro_req(
            "R1-2G-OK-SL2",
            "AAPL",
            "SELL",
            dec!(40),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(100), dec!(0), Some("g2")),
        ),
    ]);
    assert!(
        ok_two_groups_fit.is_ok(),
        "two independent OCO groups max(60,60)+max(40,40)==100 must be admitted, got: {ok_two_groups_fit:?}"
    );

    // 3g) Mixed `Some("g1")` + `None` in same batch: max(6, 6) + 5 = 11 > 10 -> REDUCE_ONLY_OVERCOMMIT;
    //     max(6, 6) + 4 == 10 -> Ok.
    let err_mixed = engine
        .evaluate_and_reserve_batch(&[
            make_ro_req(
                "R1-MX-TP",
                "AAPL",
                "SELL",
                dec!(6),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(10), dec!(0), Some("g1")),
            ),
            make_ro_req(
                "R1-MX-SL",
                "AAPL",
                "SELL",
                dec!(6),
                RustOrderIntentMode::ReduceOnlyExit,
                ro_ctx(dec!(10), dec!(0), Some("g1")),
            ),
            make_ro_req(
                "R1-MX-EXTRA",
                "AAPL",
                "SELL",
                dec!(5),
                RustOrderIntentMode::ReduceOnlyOrder,
                ro_ctx(dec!(10), dec!(0), None),
            ),
        ])
        .expect_err("mixed batch g1(6,6) + None(5) = 11 > 10 must fail");
    assert!(
        err_mixed.contains("REDUCE_ONLY_OVERCOMMIT"),
        "expected REDUCE_ONLY_OVERCOMMIT, got: {err_mixed}"
    );

    let ok_mixed = engine.evaluate_and_reserve_batch(&[
        make_ro_req(
            "R1-MX-OK-TP",
            "AAPL",
            "SELL",
            dec!(6),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(10), dec!(0), Some("g1")),
        ),
        make_ro_req(
            "R1-MX-OK-SL",
            "AAPL",
            "SELL",
            dec!(6),
            RustOrderIntentMode::ReduceOnlyExit,
            ro_ctx(dec!(10), dec!(0), Some("g1")),
        ),
        make_ro_req(
            "R1-MX-OK-EXTRA",
            "AAPL",
            "SELL",
            dec!(4),
            RustOrderIntentMode::ReduceOnlyOrder,
            ro_ctx(dec!(10), dec!(0), None),
        ),
    ]);
    assert!(
        ok_mixed.is_ok(),
        "mixed batch g1(6,6) + None(4) == 10 must be admitted, got: {ok_mixed:?}"
    );

    // 3h) Cross-symbol un-grouped legs do NOT accumulate across symbols.
    let ok_cross_sym = engine.evaluate_and_reserve_batch(&[
        make_ro_req(
            "R1-CS-AAPL",
            "AAPL",
            "SELL",
            dec!(6),
            RustOrderIntentMode::ReduceOnlyOrder,
            ro_ctx(dec!(10), dec!(0), None),
        ),
        make_ro_req(
            "R1-CS-MSFT",
            "MSFT",
            "SELL",
            dec!(6),
            RustOrderIntentMode::ReduceOnlyOrder,
            ro_ctx(dec!(10), dec!(0), None),
        ),
    ]);
    assert!(
        ok_cross_sym.is_ok(),
        "cross-symbol ungrouped legs must be scoped per symbol, got: {ok_cross_sym:?}"
    );

    // 3i) Atomic rollback when entry leg passes and reduce-only leg overcommits.
    let err_entry_oc = engine
        .evaluate_and_reserve_batch(&[
            valid_entry,
            make_ro_req(
                "R1-ENT-OC-EXIT",
                "AAPL",
                "SELL",
                dec!(11),
                RustOrderIntentMode::ReduceOnlyOrder,
                ro_ctx(dec!(10), dec!(0), None),
            ),
        ])
        .expect_err("entry + overcommitting reduce-only batch must fail");
    assert!(
        err_entry_oc.contains("REDUCE_ONLY_OVERCOMMIT"),
        "expected REDUCE_ONLY_OVERCOMMIT, got: {err_entry_oc}"
    );
    assert_eq!(engine.reserved_qty("AAPL"), dec!(0));
    assert!(!engine.has_admitted_reservation("R1-ENT-UNV"));
}
