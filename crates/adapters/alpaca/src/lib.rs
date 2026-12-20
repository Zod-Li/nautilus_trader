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

//! Alpaca Markets execution adapter for [NautilusTrader](https://nautechsystems.io).

#![warn(rustc::all)]
#![deny(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]
#![deny(nonstandard_style)]
#![deny(missing_debug_implementations)]
#![deny(clippy::missing_errors_doc)]
#![deny(clippy::missing_panics_doc)]
#![deny(rustdoc::broken_intra_doc_links)]

pub mod cancel_coordinator;
pub mod common;
pub mod config;
pub mod error;
pub mod execution;
pub mod factories;
pub mod fees;
pub mod fill_dedup;
pub mod http;
pub mod order_builder;
pub mod reconciler;
pub mod tracking;
pub mod websocket;

#[cfg(feature = "python")]
pub mod python;

pub use common::{
    ALPACA_LIVE_HTTP_URL, ALPACA_LIVE_WS_URL, ALPACA_PAPER_HTTP_URL, ALPACA_PAPER_WS_URL,
    ALPACA_VENUE, AlpacaCredential, AlpacaEnvironment, AlpacaOrderClass, AlpacaOrderSide,
    AlpacaOrderStatus, AlpacaOrderType, AlpacaTimeInForce,
};
pub use config::{AlpacaConfig, AlpacaExecClientConfig};
pub use cancel_coordinator::{
    AlpacaCancelCoordinator, CancelReconcileContext, FallbackCancelOrder,
    PostCancelConfirmationTracker,
};
pub use error::{AlpacaError, AlpacaResult};
pub use execution::{AlpacaExecutionClient, AlpacaExecutionWsObserver, retain_order_status_reports};
pub use factories::AlpacaExecutionClientFactory;
pub use fees::{AlpacaRegFeeSchedule, IncrementalFillFeeBreakdown, IncrementalFillFeeInput};
pub use fill_dedup::{
    ClaimedRestFill, ClaimedWsFill, OrderFillDedupState, RestFillClaimInput, WsFillClaimInput,
};
pub use http::AlpacaHttpClient;
pub use order_builder::{build_order_list_request, build_single_order_request};
pub use reconciler::{AlpacaOrderReconciler, CancelOrderTarget};
pub use tracking::SharedExecutionTracking;
pub use websocket::{
    AlpacaExecutionUpdate, AlpacaTradeEventKind, AlpacaTradeUpdatePayload, AlpacaWsClient,
    AlpacaWsLifecycleObserver, AlpacaWsOrderPayload, AlpacaWsSessionState,
};
