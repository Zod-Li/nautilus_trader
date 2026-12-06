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

//! Non-blocking background calendar refresh dispatcher for hot-path bar forwarding.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

use crate::calendar::CalendarSessionGate;

const CALENDAR_REFRESH_CHANNEL_CAPACITY: usize = 4;

struct InFlightResetGuard {
    in_flight: Arc<AtomicBool>,
}

impl Drop for InFlightResetGuard {
    fn drop(&mut self) {
        self.in_flight.store(false, Ordering::Release);
    }
}

async fn run_refresh_worker(
    calendar_gate: CalendarSessionGate,
    mut rx: mpsc::Receiver<Option<i64>>,
    mut shutdown_rx: watch::Receiver<bool>,
    in_flight: Arc<AtomicBool>,
) {
    loop {
        let maybe_at_ts = tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            recv_res = rx.recv() => recv_res,
        };
        let Some(at_ts_utc) = maybe_at_ts else {
            break;
        };
        let _guard = InFlightResetGuard {
            in_flight: Arc::clone(&in_flight),
        };
        if let Err(err) = calendar_gate.refresh_session_status(at_ts_utc).await {
            log::warn!(
                "Background calendar session refresh failed (at_ts_utc={at_ts_utc:?}): {err}; preserving cached status fail-closed"
            );
        }
    }
}

/// Non-blocking refresh dispatcher decoupling `forward_stream_event` from HTTP I/O on `calendar-service`.
#[derive(Debug, Clone)]
pub struct CalendarRefreshDispatcher {
    tx: mpsc::Sender<Option<i64>>,
    in_flight: Arc<AtomicBool>,
    shutdown_tx: Arc<watch::Sender<bool>>,
    worker_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl CalendarRefreshDispatcher {
    /// Spawns the background Tokio task that awaits [`CalendarSessionGate::refresh_session_status`].
    #[must_use]
    pub fn spawn(
        calendar_gate: CalendarSessionGate,
        runtime_handle: tokio::runtime::Handle,
    ) -> Self {
        let (tx, rx) = mpsc::channel::<Option<i64>>(CALENDAR_REFRESH_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let in_flight = Arc::new(AtomicBool::new(false));
        let worker_in_flight = Arc::clone(&in_flight);
        let join_handle = runtime_handle.spawn(run_refresh_worker(
            calendar_gate,
            rx,
            shutdown_rx,
            worker_in_flight,
        ));

        Self {
            tx,
            in_flight,
            shutdown_tx: Arc::new(shutdown_tx),
            worker_handle: Arc::new(Mutex::new(Some(join_handle))),
        }
    }

    /// Enqueues a non-blocking calendar refresh (`try_send`); never blocks the caller thread.
    /// Returns `true` if a new refresh was scheduled, `false` if already in-flight, shut down, or queue full.
    #[must_use]
    pub fn try_schedule_refresh(&self, at_ts_utc: Option<i64>) -> bool {
        if *self.shutdown_tx.borrow() {
            return false;
        }
        if self
            .in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        if self.tx.try_send(at_ts_utc).is_err() {
            self.in_flight.store(false, Ordering::Release);
            return false;
        }
        true
    }

    /// Gracefully stops the background refresh worker.
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        if let Ok(mut guard) = self.worker_handle.lock()
            && let Some(handle) = guard.take()
        {
            handle.abort();
        }
        self.in_flight.store(false, Ordering::Release);
    }
}
