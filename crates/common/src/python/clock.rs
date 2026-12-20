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

#![warn(clippy::clone_on_ref_ptr)]

use std::{cell::RefCell, rc::Rc};

use jiff::{SignedDuration, Span, Timestamp, Zoned};
use nautilus_core::{
    DurationNanos, UnixNanos, datetime::try_datetime_to_unix_nanos, python::to_pyvalue_err,
};
use pyo3::prelude::*;

use crate::{
    clock::{Clock, ClockApi, VirtualClock},
    live::clock::LiveClock,
    timer::TimeEventCallback,
};

/// Unified PyO3 interface over both [`VirtualClock`] and [`LiveClock`].
///
/// A `PyClock` instance owns a boxed trait object implementing [`Clock`].  It
/// delegates method calls to this inner clock, allowing a single Python class
/// to transparently wrap either implementation and eliminating the large
/// amount of duplicated glue code previously required.
///
/// It intentionally does **not** expose a `__new__` constructor to Python -
/// clocks should be created from Rust and handed over to Python as needed.
#[allow(non_camel_case_types)]
#[pyo3::pyclass(
    module = "nautilus_trader.common",
    name = "Clock",
    unsendable,
    from_py_object
)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.common")]
#[derive(Debug, Clone)]
pub struct PyClock(Rc<RefCell<dyn Clock>>);

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PyClock {
    #[staticmethod]
    #[pyo3(name = "new_test")]
    fn py_new_test() -> Self {
        Self(Rc::new(RefCell::new(VirtualClock::default())))
    }

    /// Returns the current UNIX timestamp in nanoseconds (ns).
    #[pyo3(name = "timestamp_ns")]
    fn py_timestamp_ns(&self) -> u64 {
        self.0.borrow().timestamp_ns().as_u64()
    }

    /// Returns the current UNIX timestamp in microseconds (μs).
    #[pyo3(name = "timestamp_us")]
    fn py_timestamp_us(&self) -> u64 {
        self.0.borrow().timestamp_us()
    }

    /// Returns the current UNIX timestamp in milliseconds (ms).
    #[pyo3(name = "timestamp_ms")]
    fn py_timestamp_ms(&self) -> u64 {
        self.0.borrow().timestamp_ms()
    }

    /// Returns the current UNIX timestamp in seconds.
    #[pyo3(name = "timestamp")]
    fn py_timestamp(&self) -> f64 {
        self.0.borrow().timestamp()
    }

    /// Returns the current UTC timestamp.
    #[pyo3(name = "utc_now")]
    fn py_utc_now(&self) -> Timestamp {
        self.0.borrow().utc_now()
    }

    #[pyo3(name = "set_time")]
    fn py_set_time(&mut self, to_time_ns: u64) -> PyResult<()> {
        let mut clock = self.0.borrow_mut();
        let Some(test_clock) = clock.as_any_mut().downcast_mut::<VirtualClock>() else {
            return Err(to_pyvalue_err(
                "set_time is only supported by virtual clocks",
            ));
        };

        test_clock.set_time(to_time_ns.into());
        Ok(())
    }

    /// Returns the names of active timers in the clock.
    #[pyo3(name = "timer_names")]
    fn py_timer_names(&self) -> Vec<String> {
        self.0
            .borrow()
            .timer_names()
            .into_iter()
            .map(String::from)
            .collect()
    }

    /// Returns the count of active timers in the clock.
    #[pyo3(name = "timer_count")]
    fn py_timer_count(&self) -> usize {
        self.0.borrow().timer_count()
    }

    #[pyo3(name = "register_default_handler")]
    fn py_register_default_handler(&mut self, callback: Py<PyAny>) {
        self.0
            .borrow_mut()
            .register_default_handler(TimeEventCallback::from(callback));
    }

    #[pyo3(name = "cancel_default_handler")]
    fn py_cancel_default_handler(&mut self) {
        self.0.borrow_mut().cancel_default_handler();
    }

    #[pyo3(name = "cancel_callbacks")]
    fn py_cancel_callbacks(&mut self) {
        self.0.borrow_mut().cancel_callbacks();
    }

    #[pyo3(
        name = "set_time_alert",
        signature = (name, alert_time, callback=None, allow_past=None)
    )]
    fn py_set_time_alert(
        &mut self,
        name: &str,
        alert_time: Timestamp,
        callback: Option<Py<PyAny>>,
        allow_past: Option<bool>,
    ) -> PyResult<()> {
        self.0
            .borrow_mut()
            .set_time_alert(
                name,
                alert_time,
                callback.map(TimeEventCallback::from),
                allow_past,
            )
            .map_err(to_pyvalue_err)
    }

    #[pyo3(
        name = "set_time_alert_ns",
        signature = (name, alert_time_ns, callback=None, allow_past=None)
    )]
    fn py_set_time_alert_ns(
        &mut self,
        name: &str,
        alert_time_ns: u64,
        callback: Option<Py<PyAny>>,
        allow_past: Option<bool>,
    ) -> PyResult<()> {
        self.0
            .borrow_mut()
            .set_time_alert_ns(
                name,
                alert_time_ns.into(),
                callback.map(TimeEventCallback::from),
                allow_past,
            )
            .map_err(to_pyvalue_err)
    }

    #[expect(clippy::too_many_arguments)]
    #[pyo3(
        name = "set_timer",
        signature = (name, interval, start_time=None, stop_time=None, callback=None, allow_past=None, fire_immediately=None)
    )]
    fn py_set_timer(
        &mut self,
        name: &str,
        interval: SignedDuration,
        start_time: Option<Timestamp>,
        stop_time: Option<Timestamp>,
        callback: Option<Py<PyAny>>,
        allow_past: Option<bool>,
        fire_immediately: Option<bool>,
    ) -> PyResult<()> {
        if interval <= SignedDuration::ZERO {
            return Err(to_pyvalue_err("Interval must be positive"));
        }
        let interval_ns =
            DurationNanos::try_from(interval).map_err(|_| to_pyvalue_err("Interval too large"))?;

        let start_time_ns = start_time
            .map(try_datetime_to_unix_nanos)
            .transpose()
            .map_err(to_pyvalue_err)?;
        let stop_time_ns = stop_time
            .map(try_datetime_to_unix_nanos)
            .transpose()
            .map_err(to_pyvalue_err)?;

        self.0
            .borrow_mut()
            .set_timer_ns(
                name,
                interval_ns,
                start_time_ns,
                stop_time_ns,
                callback.map(TimeEventCallback::from),
                allow_past,
                fire_immediately,
            )
            .map_err(to_pyvalue_err)
    }

    #[expect(clippy::too_many_arguments)]
    #[pyo3(
        name = "set_timer_ns",
        signature = (name, interval_ns, start_time_ns=None, stop_time_ns=None, callback=None, allow_past=None, fire_immediately=None)
    )]
    fn py_set_timer_ns(
        &mut self,
        name: &str,
        interval_ns: u64,
        start_time_ns: Option<u64>,
        stop_time_ns: Option<u64>,
        callback: Option<Py<PyAny>>,
        allow_past: Option<bool>,
        fire_immediately: Option<bool>,
    ) -> PyResult<()> {
        self.0
            .borrow_mut()
            .set_timer_ns(
                name,
                DurationNanos::new(interval_ns),
                start_time_ns.map(UnixNanos::from),
                stop_time_ns.map(UnixNanos::from),
                callback.map(TimeEventCallback::from),
                allow_past,
                fire_immediately,
            )
            .map_err(to_pyvalue_err)
    }

    /// Sets a recurring timer anchored to a timezone-aware start datetime.
    ///
    /// Days, weeks, months, and years follow the local calendar; hour and shorter units measure
    /// elapsed time. At 09:30 in New York, ``"1d"`` events are 23 hours apart when DST starts
    /// and 25 when it ends; ``"24h"`` always spans 24 hours. ``zoneinfo.ZoneInfo`` follows DST,
    /// while fixed offsets stay constant.
    ///
    /// Recurrence uses the original start, so month-end clamping and DST adjustments do not
    /// shift later deadlines. Later gaps shift forward by the gap; folds use the first occurrence.
    ///
    /// Parameters
    /// ----------
    /// name : str
    ///     The timer name. Replaces any existing timer with the same name on this clock.
    /// interval : str
    ///     A positive span string, such as ``"1d"``, ``"24h"``, or ``"P1M"``.
    /// start_time : datetime.datetime
    ///     Timezone-aware start at an existing local time. DST gaps at the start are not validated;
    ///     ``fold`` selects an ambiguous start's occurrence.
    /// stop_time : datetime.datetime, optional
    ///     Inclusive, timezone-aware stop after the start, and after now if ``allow_past=False``.
    ///     If omitted, runs until cancellation or no further deadline is representable.
    /// callback : Callable[[TimeEvent], None], optional
    ///     The event handler. If omitted, uses the clock's named or default handler.
    /// allow_past : bool, optional
    ///     Whether the first event may be in the past. Defaults to ``True``.
    /// fire_immediately : bool, optional
    ///     Include the start as the first event. Defaults to ``False``: one interval after it.
    ///
    /// Raises
    /// ------
    /// ValueError
    ///     If the name, span, or timestamps are invalid, no callback is available, or a first
    ///     event or stop time violates ``allow_past=False``.
    ///
    /// Notes
    /// -----
    /// Live clocks fire the next pending occurrence immediately if overdue, using its scheduled
    /// timestamp, then resume at the first deadline after now, skipping intervening missed
    /// occurrences. Virtual clocks emit every due occurrence during advancement.
    /// Event timestamps remain UTC UNIX nanoseconds.
    #[expect(
        clippy::doc_markdown,
        reason = "Python API docstrings use NumPy parameter and exception sections"
    )]
    #[expect(
        clippy::too_many_arguments,
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts the aware datetime as an owned Zoned"
    )]
    #[pyo3(
        name = "set_timer_zoned",
        signature = (name, interval, start_time, stop_time=None, callback=None, allow_past=None, fire_immediately=None)
    )]
    fn py_set_timer_zoned(
        &mut self,
        name: &str,
        interval: &str,
        start_time: Zoned,
        stop_time: Option<Timestamp>,
        callback: Option<Py<PyAny>>,
        allow_past: Option<bool>,
        fire_immediately: Option<bool>,
    ) -> PyResult<()> {
        let interval = interval.parse::<Span>().map_err(to_pyvalue_err)?;

        ClockApi::new(self.0.as_ref())
            .set_timer_zoned(
                name,
                interval,
                &start_time,
                stop_time,
                callback.map(TimeEventCallback::from),
                allow_past,
                fire_immediately,
            )
            .map_err(to_pyvalue_err)
    }

    #[pyo3(name = "next_time_ns")]
    fn py_next_time_ns(&self, name: &str) -> Option<u64> {
        self.0.borrow().next_time_ns(name).map(|t| t.as_u64())
    }

    #[pyo3(name = "cancel_timer")]
    fn py_cancel_timer(&mut self, name: &str) {
        self.0.borrow_mut().cancel_timer(name);
    }

    #[pyo3(name = "cancel_timers")]
    fn py_cancel_timers(&mut self) {
        self.0.borrow_mut().cancel_timers();
    }
}

impl PyClock {
    /// Creates a `PyClock` directly from an `Rc<RefCell<dyn Clock>>`.
    #[must_use]
    pub fn from_rc(rc: Rc<RefCell<dyn Clock>>) -> Self {
        Self(rc)
    }

    /// Gets the inner `Rc<RefCell<dyn Clock>>` for use in Rust code.
    #[must_use]
    pub fn clock_rc(&self) -> Rc<RefCell<dyn Clock>> {
        Rc::clone(&self.0)
    }

    /// Creates a clock backed by [`VirtualClock`].
    #[must_use]
    pub fn new_test() -> Self {
        Self(Rc::new(RefCell::new(VirtualClock::default())))
    }

    /// Creates a clock backed by [`LiveClock`].
    #[must_use]
    pub fn new_live() -> Self {
        Self(Rc::new(RefCell::new(LiveClock::default())))
    }

    /// Provides access to the inner [`Clock`] trait object.
    #[must_use]
    pub fn inner(&self) -> std::cell::Ref<'_, dyn Clock> {
        self.0.borrow()
    }

    /// Mutably accesses the underlying [`Clock`].
    #[must_use]
    pub fn inner_mut(&mut self) -> std::cell::RefMut<'_, dyn Clock> {
        self.0.borrow_mut()
    }
}
