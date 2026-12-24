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

//! Blind-TDD integration tests for Knife #3B `K3-S3` (`P2-08`) in `nautilus-execution`:
//! 1. External cold-start `OrderStatusReport` with `OrderStatus::Submitted` emits `OrderSubmitted`
//!    (is NOT dropped and NOT prematurely promoted to `OrderAccepted`) and preserves `reduce_only`.
//! 2. Local in-memory `OrderStatus::Submitted` order reconciled against a venue `OrderStatus::Submitted`
//!    report stays `Submitted` (does NOT prematurely emit `OrderAccepted`).

use std::{cell::RefCell, rc::Rc};

use nautilus_common::{
    cache::Cache,
    clock::{Clock, VirtualClock},
    msgbus::{
        self, MessagingSwitchboard,
        stubs::get_typed_into_message_saving_handler,
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_execution::{
    engine::{ExecutionEngine, config::ExecutionEngineConfig, stubs::StubExecutionClient},
    reconciliation::{
        generate_external_order_status_events, generate_reconciliation_order_events,
        reconcile_order_report,
    },
};
use nautilus_model::{
    enums::{OmsType, OrderSide, OrderStatus, OrderType, TimeInForce, TriggerType},
    events::{OrderEventAny, OrderSubmitted},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, Symbol, Venue, VenueOrderId,
    },
    instruments::{Equity, Instrument, InstrumentAny},
    orders::{Order, OrderTestBuilder},
    reports::OrderStatusReport,
    types::{Currency, Price, Quantity},
};
use ustr::Ustr;

fn make_aapl_instrument() -> InstrumentAny {
    InstrumentAny::Equity(
        Equity::builder()
            .instrument_id(InstrumentId::from("AAPL.ALPACA"))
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
    )
}

#[test]
fn test_k3_s3_external_cold_start_submitted_report_emits_order_submitted_and_preserves_reduce_only() {
    let instrument = make_aapl_instrument();
    let account_id = AccountId::from("ALPACA-001");
    let ts_now = UnixNanos::from(1_700_000_005_000_000_000u64);

    // Part 1: Direct reconciliation helper check (`generate_external_order_status_events`)
    for reduce_only_flag in [true, false] {
        let cid = ClientOrderId::from(if reduce_only_flag {
            "K3S3-EXT-SUB-RO"
        } else {
            "K3S3-EXT-SUB-OPEN"
        });
        let vid = VenueOrderId::from(if reduce_only_flag {
            "VEN-EXT-SUB-RO"
        } else {
            "VEN-EXT-SUB-OPEN"
        });
        let report = OrderStatusReport::new(
            account_id,
            instrument.id(),
            Some(cid),
            vid,
            Some(OrderSide::Sell),
            OrderType::StopMarket,
            TimeInForce::Gtc,
            OrderStatus::Submitted,
            Quantity::from("40"),
            Quantity::from("0"),
            UnixNanos::from(1_700_000_001_000_000_000u64),
            UnixNanos::from(1_700_000_002_000_000_000u64),
            ts_now,
            Some(UUID4::new()),
        )
        .with_trigger_price(Price::from("190.00"))
        .with_reduce_only(reduce_only_flag);

        let ext_order = OrderTestBuilder::new(OrderType::StopMarket)
            .instrument_id(instrument.id())
            .client_order_id(cid)
            .side(OrderSide::Sell)
            .quantity(Quantity::from("40"))
            .trigger_price(Price::from("190.00"))
            .time_in_force(TimeInForce::Gtc)
            .reduce_only(reduce_only_flag)
            .build();

        let events = generate_external_order_status_events(
            &ext_order,
            &report,
            &account_id,
            &instrument,
            ts_now,
        );
        assert_eq!(
            events.len(),
            1,
            "external Submitted report must emit exactly 1 OrderSubmitted (never dropped, never premature Accepted); got {events:?}"
        );
        assert!(
            matches!(
                &events[0],
                OrderEventAny::Submitted(s) if s.client_order_id == cid && s.account_id == account_id
            ),
            "expected OrderSubmitted for {cid}, got {:?}",
            events[0]
        );
    }

    // Part 2: Full ExecutionEngine cold-start reconciliation preserves OrderStatus::Submitted & reduce_only
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    cache.borrow_mut().add_instrument(instrument.clone()).unwrap();

    let (handler, _saving_handler) =
        get_typed_into_message_saving_handler::<OrderEventAny>(Some(Ustr::from("RiskEngine.process")));
    msgbus::register_order_event_endpoint(MessagingSwitchboard::risk_engine_process(), handler);

    let mut engine = ExecutionEngine::new(
        clock as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        Some(ExecutionEngineConfig::default()),
    );
    let stub_client = StubExecutionClient::new(
        ClientId::from("ALPACA"),
        account_id,
        Venue::from("ALPACA"),
        OmsType::Netting,
        None,
    );
    engine.register_client(Box::new(stub_client)).unwrap();

    // Control: Accepted external order on the same ExecutionEngine (verifies harness wiring)
    let ctrl_cid = ClientOrderId::from("K3S3-ENGINE-EXT-ACC");
    let ctrl_report = OrderStatusReport::new(
        account_id,
        instrument.id(),
        Some(ctrl_cid),
        VenueOrderId::from("VEN-ENGINE-EXT-ACC"),
        Some(OrderSide::Sell),
        OrderType::StopMarket,
        TimeInForce::Gtc,
        OrderStatus::Accepted,
        Quantity::from("25"),
        Quantity::from("0"),
        UnixNanos::from(1_700_000_001_000_000_000u64),
        UnixNanos::from(1_700_000_002_000_000_000u64),
        ts_now,
        Some(UUID4::new()),
    )
    .with_trigger_price(Price::from("185.00"))
    .with_trigger_type(TriggerType::Default)
    .with_reduce_only(true);
    engine.reconcile_order_status_report(&ctrl_report);
    assert!(
        cache.borrow().order(&ctrl_cid).is_some(),
        "control Accepted external order must be added to Cache"
    );

    let cold_cid = ClientOrderId::from("K3S3-ENGINE-EXT-SUB");
    let cold_vid = VenueOrderId::from("VEN-ENGINE-EXT-SUB");
    let cold_report = OrderStatusReport::new(
        account_id,
        instrument.id(),
        Some(cold_cid),
        cold_vid,
        Some(OrderSide::Sell),
        OrderType::StopMarket,
        TimeInForce::Gtc,
        OrderStatus::Submitted,
        Quantity::from("25"),
        Quantity::from("0"),
        UnixNanos::from(1_700_000_001_000_000_000u64),
        UnixNanos::from(1_700_000_002_000_000_000u64),
        ts_now,
        Some(UUID4::new()),
    )
    .with_trigger_price(Price::from("185.00"))
    .with_trigger_type(TriggerType::Default)
    .with_reduce_only(true);

    engine.reconcile_order_status_report(&cold_report);

    let cache_ref = cache.borrow();
    let order = cache_ref
        .order(&cold_cid)
        .expect("cold-start Submitted external order must be added to Cache (not dropped)");
    assert_eq!(
        order.status(),
        OrderStatus::Submitted,
        "cold-start Submitted external order must stay Submitted (not prematurely Accepted)"
    );
    assert!(
        order.is_reduce_only(),
        "cold-start Submitted external order must preserve reduce_only=true"
    );
}

#[test]
fn test_k3_s3_local_submitted_order_reconciled_with_venue_submitted_stays_submitted() {
    let instrument = make_aapl_instrument();
    let account_id = AccountId::from("ALPACA-001");
    let cid = ClientOrderId::from("K3S3-LOCAL-SUB");
    let vid = VenueOrderId::from("VEN-LOCAL-SUB");
    let ts_now = UnixNanos::from(1_700_000_010_000_000_000u64);

    let mut order = OrderTestBuilder::new(OrderType::StopMarket)
        .instrument_id(instrument.id())
        .client_order_id(cid)
        .side(OrderSide::Sell)
        .quantity(Quantity::from("50"))
        .trigger_price(Price::from("190.00"))
        .time_in_force(TimeInForce::Gtc)
        .reduce_only(true)
        .build();
    let sub_ev = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        instrument.id(),
        cid,
        account_id,
        UUID4::new(),
        UnixNanos::from(1_700_000_001_000_000_000u64),
        UnixNanos::from(1_700_000_001_000_000_000u64),
    ));
    order.apply(sub_ev).unwrap();
    assert_eq!(order.status(), OrderStatus::Submitted);

    let venue_submitted_report = OrderStatusReport::new(
        account_id,
        instrument.id(),
        Some(cid),
        vid,
        Some(OrderSide::Sell),
        OrderType::StopMarket,
        TimeInForce::Gtc,
        OrderStatus::Submitted,
        Quantity::from("50"),
        Quantity::from("0"),
        UnixNanos::from(1_700_000_001_000_000_000u64),
        UnixNanos::from(1_700_000_002_000_000_000u64),
        ts_now,
        Some(UUID4::new()),
    )
    .with_trigger_price(Price::from("190.00"))
    .with_reduce_only(true);

    // Reconciling Submitted -> Submitted MUST NOT prematurely emit OrderAccepted
    assert!(
        reconcile_order_report(&order, &venue_submitted_report, Some(&instrument), ts_now).is_none(),
        "local Submitted reconciled with venue Submitted must NOT emit OrderAccepted"
    );
    assert!(
        generate_reconciliation_order_events(&order, &venue_submitted_report, Some(&instrument), ts_now)
            .is_empty(),
        "generate_reconciliation_order_events must emit no premature OrderAccepted for Submitted -> Submitted"
    );

    // Once venue transitions to Accepted, reconciliation cleanly emits OrderAccepted
    let venue_accepted_report = OrderStatusReport::new(
        account_id,
        instrument.id(),
        Some(cid),
        vid,
        Some(OrderSide::Sell),
        OrderType::StopMarket,
        TimeInForce::Gtc,
        OrderStatus::Accepted,
        Quantity::from("50"),
        Quantity::from("0"),
        UnixNanos::from(1_700_000_001_000_000_000u64),
        UnixNanos::from(1_700_000_005_000_000_000u64),
        ts_now,
        Some(UUID4::new()),
    )
    .with_trigger_price(Price::from("190.00"))
    .with_reduce_only(true);

    let acc_ev = reconcile_order_report(&order, &venue_accepted_report, Some(&instrument), ts_now)
        .expect("venue Accepted after local Submitted must emit OrderAccepted");
    assert!(matches!(
        acc_ev,
        OrderEventAny::Accepted(a) if a.client_order_id == cid && a.venue_order_id == vid
    ));
    let _ = ClientId::from("ALPACA");
}
