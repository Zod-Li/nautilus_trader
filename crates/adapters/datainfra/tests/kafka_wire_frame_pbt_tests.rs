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

//! Blind-TDD unit and property tests for `nautilus-datainfra` Kafka frame parsing (`kafka.rs`):
//! Replaces removed inline `#[cfg(test)]` in `datainfra/src/kafka.rs`.

#![allow(linker_messages)]

use nautilus_datainfra::{
    CanonicalBarWire, CanonicalQuoteWire, CanonicalStreamDecoder, CanonicalTradingStatusWire,
    CanonicalWireFrame, DEFAULT_SIP_KAFKA_TOPICS, DataInfraConfig, DataInfraStreamEvent,
    KafkaBrokerEnvelope, KafkaEnvelopePayload, KafkaPayloadFrame, StreamDecodeOutcome,
    TOPIC_SIP_BARS_1M, TOPIC_SIP_QUOTES, TOPIC_SIP_STATUSES, TcpKafkaPayloadSource,
};

#[test]
fn test_kafka_payload_frame_and_envelope_roundtrip_and_rejects_malformed() {
    assert_eq!(
        DEFAULT_SIP_KAFKA_TOPICS,
        [TOPIC_SIP_BARS_1M, TOPIC_SIP_QUOTES, TOPIC_SIP_STATUSES]
    );

    let bar_json = br#"{
        "schema_version": 1,
        "market": "US",
        "symbol": "AAPL",
        "timeframe": "1m",
        "bar_ts": 1711980000,
        "open": 170.0,
        "high": 171.0,
        "low": 169.5,
        "close": 170.8,
        "volume": 12000.0,
        "vwap": 170.4,
        "trade_count": 120,
        "version": 1,
        "is_synthetic": false,
        "is_correction": false,
        "is_suspect_spike": false,
        "session": "REGULAR",
        "origin": "REALTIME",
        "provider": "alpaca_sip",
        "source_ts_ms": 1711980060000,
        "ingest_ts_ms": 1711980060100
    }"#;
    let bar: CanonicalBarWire = serde_json::from_slice(bar_json).expect("deserialize bar");

    let wire = CanonicalWireFrame::Bar(bar);
    let raw_bytes = wire.to_json_bytes().expect("serialize CanonicalWireFrame");
    let frame = KafkaPayloadFrame::new(TOPIC_SIP_BARS_1M, raw_bytes.clone());
    assert_eq!(frame.topic, TOPIC_SIP_BARS_1M);
    assert_eq!(frame.payload, raw_bytes);

    let env = KafkaBrokerEnvelope {
        topic: TOPIC_SIP_BARS_1M.to_string(),
        payload: KafkaEnvelopePayload::Structured(wire),
    };
    let env_bytes = env.payload.into_payload_bytes().expect("into_payload_bytes");
    assert_eq!(env_bytes, raw_bytes);

    let decoder = CanonicalStreamDecoder::new("ALPACA", 2, 0, 128);
    let decoded = decoder
        .decode_topic_payload(TOPIC_SIP_BARS_1M, &env_bytes)
        .expect("decode valid bar frame");
    assert!(matches!(
        decoded,
        StreamDecodeOutcome::Emitted(DataInfraStreamEvent::Bar(_))
    ));

    // Malformed JSON or unknown topic must fail closed.
    assert!(
        decoder
            .decode_topic_payload(TOPIC_SIP_BARS_1M, b"{not-json")
            .is_err()
    );
    assert!(
        decoder
            .decode_topic_payload("md.unknown.topic", &env_bytes)
            .is_err()
    );

    // Empty broker config fails closed in TcpKafkaPayloadSource::from_config
    let mut cfg = DataInfraConfig::default();
    cfg.kafka_brokers.clear();
    assert!(TcpKafkaPayloadSource::from_config(&cfg).is_err());
}

#[test]
fn test_kafka_wire_frame_seeded_pbt_across_bars_quotes_and_statuses() {
    let decoder = CanonicalStreamDecoder::new("NASDAQ", 2, 0, 256);
    let symbols = ["AAPL", "NVDA", "MSFT", "TSLA", "SPY"];
    let mut rng: u64 = 0x4B_41_46_4B_41_2026;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    for i in 0..60u64 {
        let sym = symbols[(next_u64() as usize) % symbols.len()];
        let ts = 1_712_000_000i64 + (i as i64) * 60;
        let ts_ms = ts * 1000;
        let kind = next_u64() % 3;
        match kind {
            0 => {
                let base = 100.0 + ((next_u64() % 5000) as f64) / 100.0;
                let json = format!(
                    r#"{{"schema_version":1,"market":"US","symbol":"{sym}","timeframe":"1m","bar_ts":{ts},"open":{base},"high":{},"low":{},"close":{},"volume":{},"vwap":{},"trade_count":10,"version":1,"is_synthetic":false,"is_correction":false,"is_suspect_spike":false,"session":"REGULAR","origin":"REALTIME","provider":"alpaca_sip","source_ts_ms":{},"ingest_ts_ms":{}}}"#,
                    base + 1.0,
                    base - 0.5,
                    base + 0.25,
                    1_000.0 + (i as f64),
                    base + 0.1,
                    ts_ms + 60_000,
                    ts_ms + 60_050,
                );
                let bar: CanonicalBarWire = serde_json::from_str(&json).unwrap();
                let bytes = CanonicalWireFrame::Bar(bar).to_json_bytes().unwrap();
                let out = decoder
                    .decode_topic_payload(TOPIC_SIP_BARS_1M, &bytes)
                    .unwrap();
                assert!(matches!(
                    out,
                    StreamDecodeOutcome::Emitted(DataInfraStreamEvent::Bar(_))
                ));
            }
            1 => {
                let bid = 50.0 + ((next_u64() % 5000) as f64) / 100.0;
                let ask = bid + 0.05;
                let frame = CanonicalWireFrame::Quote(CanonicalQuoteWire {
                    schema_version: 1,
                    market: "US".to_string(),
                    symbol: sym.to_string(),
                    quote_ts_ms: ts_ms,
                    ingest_ts_ms: ts_ms + 5,
                    bid_price: bid,
                    bid_size: 100.0,
                    ask_price: ask,
                    ask_size: 200.0,
                    mid_price: (bid + ask) / 2.0,
                    spread_bps: 1.0,
                    provider: "alpaca_sip".to_string(),
                });
                let bytes = frame.to_json_bytes().unwrap();
                let out = decoder
                    .decode_topic_payload(TOPIC_SIP_QUOTES, &bytes)
                    .unwrap();
                assert!(matches!(
                    out,
                    StreamDecodeOutcome::Emitted(DataInfraStreamEvent::Quote(_))
                ));
            }
            _ => {
                let json = format!(
                    r#"{{"schema_version":1,"market":"US","symbol":"{sym}","status_ts_ms":{ts_ms},"ingest_ts_ms":{},"state":"LULD_PAUSE","reason_code":"LULD_T5","provider":"alpaca_sip"}}"#,
                    ts_ms + 5,
                );
                let status: CanonicalTradingStatusWire = serde_json::from_str(&json).unwrap();
                let bytes = CanonicalWireFrame::Status(status).to_json_bytes().unwrap();
                let out = decoder
                    .decode_topic_payload(TOPIC_SIP_STATUSES, &bytes)
                    .unwrap();
                assert!(matches!(
                    out,
                    StreamDecodeOutcome::Emitted(DataInfraStreamEvent::TradingStatus(_))
                ));
            }
        }
    }
}
