// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
// -------------------------------------------------------------------------------------------------

//! Deterministic PBT locking LRC-A `exit_intent.rs`: `__nautilus_safe_exit__` cache marker
//! MUST NOT bypass available sellable position validation; overselling is always rejected.

use nautilus_common::{
    cache::Cache,
    messages::execution::{SubmitOrder, TradingCommand},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::QuoteTick,
    enums::{LiquiditySide, OrderSide, OrderType, TimeInForce},
    events::{OrderAccepted, OrderEventAny, OrderFilled, OrderSubmitted},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, Symbol, TradeId,
        TraderId, VenueOrderId,
    },
    instruments::{Equity, Instrument, InstrumentAny},
    orders::{MarketOrder, Order, OrderAny},
    position::Position,
    types::{Currency, Money, Price, Quantity},
};
use nautilus_quant_execution::RustPlanGateEngine;
use nautilus_risk::PreTradeRiskGate;

const TS_NOW: u64 = 1_700_000_000_000_000_000;

struct XorShift64(u64);

impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn range_u64(&mut self, lo: u64, hi_inclusive: u64) -> u64 {
        lo + (self.next_u64() % (hi_inclusive - lo + 1))
    }
}

fn make_equity(symbol: &str) -> InstrumentAny {
    let inst_id = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    Equity::builder()
        .instrument_id(inst_id)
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

fn make_quote(inst_id: InstrumentId) -> QuoteTick {
    QuoteTick::new(
        inst_id,
        Price::from("99.95"),
        Price::from("100.05"),
        Quantity::from("1000"),
        Quantity::from("1000"),
        UnixNanos::from(TS_NOW),
        UnixNanos::from(TS_NOW),
    )
}

fn add_long_position(cache: &mut Cache, inst: &InstrumentAny, qty: u64, pos_id: &str) {
    let qty_str = qty.to_string();
    let fill = OrderFilled::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("STRAT-001"),
        inst.id(),
        ClientOrderId::from(format!("OPEN-{pos_id}").as_str()),
        VenueOrderId::from(format!("V-{pos_id}").as_str()),
        AccountId::from("ALPACA-001"),
        TradeId::from(format!("T-{pos_id}").as_str()),
        OrderSide::Buy,
        OrderType::Limit,
        Quantity::from(qty_str.as_str()),
        Price::from("100.00"),
        Currency::USD(),
        LiquiditySide::Taker,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        UnixNanos::from(TS_NOW),
        false,
        Some(PositionId::from(pos_id)),
        Some(Money::from("0.00 USD")),
        None,
    );
    let pos = Position::new(inst, fill);
    cache
        .add_position(&pos, nautilus_model::enums::OmsType::Netting)
        .unwrap();
}

fn make_sell_order(inst_id: InstrumentId, cid: &str, qty: u64, reduce_only: bool) -> OrderAny {
    let qty_str = qty.to_string();
    let tags = if reduce_only {
        None
    } else {
        Some(vec!["EXIT".into()])
    };
    OrderAny::Market(MarketOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("STRAT-001"),
        inst_id,
        ClientOrderId::from(cid),
        OrderSide::Sell,
        Quantity::from(qty_str.as_str()),
        TimeInForce::Day,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        reduce_only,
        false,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        tags,
    ))
}

fn accept_order(mut order: OrderAny) -> OrderAny {
    let account_id = AccountId::from("ALPACA-001");
    let submitted = OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        account_id,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        UnixNanos::from(TS_NOW),
    );
    order.apply(OrderEventAny::Submitted(submitted)).unwrap();
    let accepted = OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        VenueOrderId::from(order.client_order_id().as_str()),
        account_id,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        UnixNanos::from(TS_NOW),
        false,
    );
    order.apply(OrderEventAny::Accepted(accepted)).unwrap();
    order
}

fn submit_cmd(order: &OrderAny) -> TradingCommand {
    TradingCommand::SubmitOrder(SubmitOrder::new(
        order.trader_id(),
        Some(ClientId::from("ALPACA")),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.init_event().clone(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(TS_NOW),
        None,
    ))
}

#[test]
fn test_lrc_a_safe_exit_marker_never_bypasses_available_sell_qty_pbt() {
    let mut rng = XorShift64(0x2026_1218_cafe_babe);
    let symbols = ["AAPL", "NVDA", "MSFT", "META", "AMZN", "TSLA"];

    for case in 0..100u64 {
        let sym = symbols[(case as usize) % symbols.len()];
        let inst = make_equity(sym);
        let mut cache = Cache::default();
        cache.add_instrument(inst.clone()).unwrap();
        cache.add_quote(make_quote(inst.id())).unwrap();

        // Set the legacy __nautilus_safe_exit__<SYM> = "1" flag in cache.
        let safe_exit_key = format!("__nautilus_safe_exit__{sym}");
        cache
            .add(&safe_exit_key, b"1".to_vec().into())
            .unwrap();

        let open_qty = if case % 10 == 0 {
            0
        } else {
            rng.range_u64(1, 500)
        };
        if open_qty > 0 {
            add_long_position(&mut cache, &inst, open_qty, &format!("POS-{case}"));
        }

        // Optionally place an existing unlinked working exit order that consumes part of sellable capacity.
        let existing_exit_qty = if open_qty >= 2 && (rng.next_u64() & 1) == 1 {
            let eq = rng.range_u64(1, open_qty - 1);
            let existing = accept_order(make_sell_order(
                inst.id(),
                &format!("EX-EXIST-{case}"),
                eq,
                true,
            ));
            cache
                .add_order(existing, None, Some(ClientId::from("ALPACA")), false)
                .unwrap();
            eq
        } else {
            0
        };

        let available_sell_qty = open_qty.saturating_sub(existing_exit_qty);
        let reduce_only = (rng.next_u64() & 1) == 1;
        let entry_freeze = (rng.next_u64() & 1) == 1;

        let gate = RustPlanGateEngine::new(entry_freeze, "pbt_freeze".to_string());

        // 1. Oversell MUST be rejected even with __nautilus_safe_exit__ active!
        let excess = rng.range_u64(1, 50);
        let oversell_qty = available_sell_qty + excess;
        let oversell = make_sell_order(
            inst.id(),
            &format!("EX-OVER-{case}"),
            oversell_qty,
            reduce_only,
        );
        let res_over = gate.check_command(&submit_cmd(&oversell), &cache, UnixNanos::from(TS_NOW));
        assert!(
            res_over.is_err(),
            "case={case} sym={sym}: oversell_qty={oversell_qty} > available={available_sell_qty} (open={open_qty}, existing_exit={existing_exit_qty}, ro={reduce_only}, freeze={entry_freeze}) MUST be rejected even when __nautilus_safe_exit__ is set"
        );

        // 2. Valid exit within available_sell_qty MUST be admitted even under entry_freeze=true.
        if available_sell_qty > 0 {
            let valid_qty = rng.range_u64(1, available_sell_qty);
            let valid_exit = make_sell_order(
                inst.id(),
                &format!("EX-OK-{case}"),
                valid_qty,
                reduce_only,
            );
            let res_ok = gate.check_command(&submit_cmd(&valid_exit), &cache, UnixNanos::from(TS_NOW));
            assert!(
                res_ok.is_ok(),
                "case={case} sym={sym}: valid exit qty={valid_qty} <= available={available_sell_qty} (ro={reduce_only}, freeze={entry_freeze}) was unexpectedly rejected: {:?}",
                res_ok.err()
            );
        }
    }
}
