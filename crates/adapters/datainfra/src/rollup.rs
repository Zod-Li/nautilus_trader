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

//! Live `1m` to higher-timeframe (`15m`, `1h`, `1d`) RTH bar rollup bucket state machine.

use std::collections::BTreeMap;

use nautilus_core::nanos::UnixNanos;
use nautilus_model::{
    data::{Bar, BarType},
    types::{Price, Quantity},
};

use crate::{
    arrow_decoder::{f64_to_price, f64_to_quantity},
    error::{DataInfraError, DataInfraResult},
    mapping::timeframe_step_ns,
};

/// Canonical 1-minute bar duration in nanoseconds (`60s`).
pub(crate) const M1_STEP_NS: u64 = 60_000_000_000;
const HOUR_STEP_NS: u64 = 3_600_000_000_000;
const DAY_STEP_NS: u64 = 86_400_000_000_000;

/// Returns `true` when `source_bar_type` (`1m`) can roll up into `target_bar_type`.
pub(crate) fn can_rollup_from_1m(source_bar_type: &BarType, target_bar_type: &BarType) -> bool {
    if source_bar_type.instrument_id() != target_bar_type.instrument_id() {
        return false;
    }
    let src_step = timeframe_step_ns(source_bar_type);
    let dst_step = timeframe_step_ns(target_bar_type);
    src_step == M1_STEP_NS
        && dst_step > M1_STEP_NS
        && dst_step <= DAY_STEP_NS
        && dst_step.is_multiple_of(M1_STEP_NS)
}

fn compute_rth_aligned_bounds(
    step_ns: u64,
    bar_open_ns: u64,
    rth_open_ns: u64,
    rth_close_ns: u64,
) -> (u64, u64) {
    if step_ns >= DAY_STEP_NS {
        let flush_close_ns = rth_close_ns.max(rth_open_ns.saturating_add(M1_STEP_NS));
        return (rth_open_ns, flush_close_ns);
    }
    let bucket_open_ns = if bar_open_ns >= rth_open_ns {
        rth_open_ns + ((bar_open_ns - rth_open_ns) / step_ns) * step_ns
    } else {
        let steps_back = (rth_open_ns - bar_open_ns).div_ceil(step_ns);
        rth_open_ns.saturating_sub(steps_back * step_ns)
    };
    let natural_close_ns = bucket_open_ns.saturating_add(step_ns);
    let flush_close_ns = if bucket_open_ns >= rth_open_ns && bucket_open_ns < rth_close_ns {
        natural_close_ns.min(rth_close_ns)
    } else {
        natural_close_ns
    };
    (bucket_open_ns, flush_close_ns)
}

/// Computes `(bucket_open_ns, flush_close_ns)` for a higher-timeframe rollup bucket.
pub(crate) fn compute_bucket_bounds_ns_with_bounds(
    target_bar_type: BarType,
    bar_open_ns: u64,
    session_bounds: Option<(u64, u64)>,
) -> (u64, u64) {
    let step_ns = timeframe_step_ns(&target_bar_type);
    if step_ns >= HOUR_STEP_NS
        && let Some((rth_open_ns, rth_close_ns)) =
            session_bounds.or_else(|| crate::mapping::rth_day_bounds_ns(bar_open_ns))
    {
        return compute_rth_aligned_bounds(step_ns, bar_open_ns, rth_open_ns, rth_close_ns);
    }
    let bucket_open_ns = (bar_open_ns / step_ns) * step_ns;
    (bucket_open_ns, bucket_open_ns.saturating_add(step_ns))
}

/// Parameter object describing an aggregated higher-timeframe bar target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RollupBarSpec {
    /// Target higher-timeframe [`BarType`].
    pub target_bar_type: BarType,
    /// Open timestamp of the rollup bucket in UNIX nanoseconds.
    pub bucket_open_ns: u64,
    /// Target timeframe step in nanoseconds.
    pub step_ns: u64,
    /// Latest constituent `ts_init` timestamp in UNIX nanoseconds.
    pub latest_init_ns: u64,
    /// RTH-aligned bucket close threshold in UNIX nanoseconds (`0` uses `bucket_open_ns + step_ns`).
    pub flush_close_ns: u64,
}

impl RollupBarSpec {
    /// Resolves the authoritative bucket close timestamp in UNIX nanoseconds.
    #[must_use]
    pub const fn close_ns(&self) -> u64 {
        if self.flush_close_ns > 0 {
            self.flush_close_ns
        } else {
            self.bucket_open_ns.saturating_add(self.step_ns)
        }
    }
}

fn aggregate_minutes_ohlcv(
    minutes: &BTreeMap<u64, Bar>,
) -> DataInfraResult<Option<(Price, Price, Price, Price, Quantity)>> {
    let Some((&first_open_ns, first_bar)) = minutes.iter().next() else {
        return Ok(None);
    };
    let (_, last_bar) = minutes
        .iter()
        .next_back()
        .unwrap_or((&first_open_ns, first_bar));
    let max_price_prec = minutes
        .values()
        .map(|b| {
            b.open
                .precision
                .max(b.high.precision)
                .max(b.low.precision)
                .max(b.close.precision)
        })
        .max()
        .unwrap_or(first_bar.open.precision);
    let mut high_f64 = first_bar.high.as_f64();
    let mut low_f64 = first_bar.low.as_f64();
    let mut total_vol = 0.0_f64;
    for b in minutes.values() {
        high_f64 = high_f64.max(b.high.as_f64());
        low_f64 = low_f64.min(b.low.as_f64());
        total_vol += b.volume.as_f64();
    }
    let open = f64_to_price(first_bar.open.as_f64(), max_price_prec, "open")?;
    let high = f64_to_price(high_f64, max_price_prec, "high")?;
    let low = f64_to_price(low_f64, max_price_prec, "low")?;
    let close = f64_to_price(last_bar.close.as_f64(), max_price_prec, "close")?;
    let volume = f64_to_quantity(total_vol, first_bar.volume.precision, "volume")?;
    Ok(Some((open, high, low, close, volume)))
}

/// Stateful `1m`-to-higher-timeframe RTH rollup bucket with 1-bucket late-correction retention.
#[derive(Debug, Default)]
pub struct LiveBarRollupBucket {
    bucket_open_ns: u64,
    flush_close_ns: u64,
    minutes: BTreeMap<u64, Bar>,
    emitted: bool,
    last_emitted_bar: Option<Bar>,
    prev_bucket_open_ns: u64,
    prev_flush_close_ns: u64,
    prev_minutes: BTreeMap<u64, Bar>,
    prev_last_emitted_bar: Option<Bar>,
}

impl LiveBarRollupBucket {
    fn same_bar_ohlcv(a: &Bar, b: &Bar) -> bool {
        a.open == b.open
            && a.high == b.high
            && a.low == b.low
            && a.close == b.close
            && a.volume == b.volume
    }

    /// Seeds a historical `1m` bar into the active bucket during mid-bucket warmup without emitting.
    pub fn seed_historical_1m_bar(
        &mut self,
        target_bar_type: BarType,
        bar: &Bar,
        session_bounds: Option<(u64, u64)>,
    ) {
        let bar_open_ns = bar.ts_event.as_u64().saturating_sub(M1_STEP_NS);
        let (bucket_open_ns, flush_close_ns) =
            compute_bucket_bounds_ns_with_bounds(target_bar_type, bar_open_ns, session_bounds);
        if self.bucket_open_ns == 0 || bucket_open_ns > self.bucket_open_ns {
            self.bucket_open_ns = bucket_open_ns;
            self.flush_close_ns = flush_close_ns;
            self.minutes.clear();
            self.emitted = false;
            self.last_emitted_bar = None;
        }
        if bucket_open_ns == self.bucket_open_ns {
            self.minutes.entry(bar_open_ns).or_insert(*bar);
        }
    }

    /// Builds an aggregated higher-timeframe [`Bar`] from a minute bar map and [`RollupBarSpec`].
    ///
    /// # Errors
    ///
    /// Returns [`DataInfraError`] if price/quantity conversion or Nautilus OHLC sanity checks fail.
    pub fn build_aggregated_from_map(
        minutes: &BTreeMap<u64, Bar>,
        spec: &RollupBarSpec,
    ) -> DataInfraResult<Option<Bar>> {
        let Some((open, high, low, close, volume)) = aggregate_minutes_ohlcv(minutes)? else {
            return Ok(None);
        };
        let bucket_close_ns = spec.close_ns();
        let ts_event = UnixNanos::from(bucket_close_ns);
        let ts_init = UnixNanos::from(bucket_close_ns.max(spec.latest_init_ns));
        let bar = Bar::new_checked(
            spec.target_bar_type,
            open,
            high,
            low,
            close,
            volume,
            ts_event,
            ts_init,
        )
        .map_err(|e| {
            DataInfraError::ProvenanceViolation(format!(
                "LiveBarRollupBucket OHLC sanity violation for {}: {e}",
                spec.target_bar_type
            ))
        })?;
        Ok(Some(bar))
    }

    /// Builds an aggregated [`Bar`] from the currently active bucket's `1m` bars.
    ///
    /// # Errors
    ///
    /// Returns [`DataInfraError`] if OHLC aggregation or sanity validation fails.
    pub fn build_aggregated_bar(
        &self,
        target_bar_type: BarType,
        step_ns: u64,
        latest_init_ns: u64,
    ) -> DataInfraResult<Option<Bar>> {
        let spec = RollupBarSpec {
            target_bar_type,
            bucket_open_ns: self.bucket_open_ns,
            step_ns,
            latest_init_ns,
            flush_close_ns: self.flush_close_ns,
        };
        Self::build_aggregated_from_map(&self.minutes, &spec)
    }

    /// Flushes the active bucket if `watermark_close_ns` reaches or crosses its close boundary.
    ///
    /// # Errors
    ///
    /// Returns [`DataInfraError`] if bar aggregation or OHLC validation fails.
    pub fn advance_watermark_ts(
        &mut self,
        target_bar_type: BarType,
        watermark_close_ns: u64,
    ) -> DataInfraResult<Option<Bar>> {
        let step_ns = timeframe_step_ns(&target_bar_type);
        let close_threshold = if self.flush_close_ns > 0 {
            self.flush_close_ns
        } else {
            self.bucket_open_ns.saturating_add(step_ns)
        };
        if self.bucket_open_ns != 0
            && !self.minutes.is_empty()
            && !self.emitted
            && watermark_close_ns >= close_threshold
            && let Some(agg_bar) =
                self.build_aggregated_bar(target_bar_type, step_ns, watermark_close_ns)?
        {
            self.emitted = true;
            self.last_emitted_bar = Some(agg_bar);
            return Ok(Some(agg_bar));
        }
        Ok(None)
    }

    fn rollover_to_new_bucket(
        &mut self,
        target_bar_type: BarType,
        new_bounds: (u64, u64),
        step_ns: u64,
        latest_init_ns: u64,
    ) -> DataInfraResult<Option<Bar>> {
        let mut flushed = None;
        if !self.emitted
            && let Some(prev_bar) =
                self.build_aggregated_bar(target_bar_type, step_ns, latest_init_ns)?
        {
            self.last_emitted_bar = Some(prev_bar);
            flushed = Some(prev_bar);
        }
        self.prev_bucket_open_ns = self.bucket_open_ns;
        self.prev_flush_close_ns = self.flush_close_ns;
        self.prev_minutes = std::mem::take(&mut self.minutes);
        self.prev_last_emitted_bar = self.last_emitted_bar.take();
        self.bucket_open_ns = new_bounds.0;
        self.flush_close_ns = new_bounds.1;
        self.emitted = false;
        Ok(flushed)
    }

    fn try_revise_previous_bucket(
        &mut self,
        target_bar_type: BarType,
        step_ns: u64,
        bar: &Bar,
        bar_open_ns: u64,
    ) -> DataInfraResult<Option<Bar>> {
        self.prev_minutes.insert(bar_open_ns, *bar);
        let spec = RollupBarSpec {
            target_bar_type,
            bucket_open_ns: self.prev_bucket_open_ns,
            step_ns,
            latest_init_ns: bar.ts_init.as_u64(),
            flush_close_ns: self.prev_flush_close_ns,
        };
        let Some(revised_prev) = Self::build_aggregated_from_map(&self.prev_minutes, &spec)? else {
            return Ok(None);
        };
        let changed = self
            .prev_last_emitted_bar
            .as_ref()
            .is_none_or(|prev| !Self::same_bar_ohlcv(prev, &revised_prev));
        if changed {
            self.prev_last_emitted_bar = Some(revised_prev);
            return Ok(Some(revised_prev));
        }
        Ok(None)
    }

    fn emit_current_if_ready(
        &mut self,
        target_bar_type: BarType,
        step_ns: u64,
        bar: &Bar,
    ) -> DataInfraResult<Option<Bar>> {
        if !self.emitted && bar.ts_event.as_u64() < self.flush_close_ns {
            return Ok(None);
        }
        let Some(agg_bar) =
            self.build_aggregated_bar(target_bar_type, step_ns, bar.ts_init.as_u64())?
        else {
            return Ok(None);
        };
        let should_emit = !self.emitted
            || self
                .last_emitted_bar
                .as_ref()
                .is_none_or(|prev| !Self::same_bar_ohlcv(prev, &agg_bar));
        self.emitted = true;
        self.last_emitted_bar = Some(agg_bar);
        Ok(should_emit.then_some(agg_bar))
    }

    fn handle_out_of_order_bucket(
        &mut self,
        target_bar_type: BarType,
        bounds: (u64, u64),
        step_ns: u64,
        bar: &Bar,
    ) -> DataInfraResult<(bool, Option<Bar>)> {
        let (bucket_open_ns, flush_close_ns) = bounds;
        if bucket_open_ns > self.bucket_open_ns {
            let flushed = self.rollover_to_new_bucket(
                target_bar_type,
                (bucket_open_ns, flush_close_ns),
                step_ns,
                bar.ts_init.as_u64(),
            )?;
            return Ok((true, flushed));
        }
        if bucket_open_ns != self.prev_bucket_open_ns || self.prev_minutes.is_empty() {
            return Ok((false, None));
        }
        let bar_open_ns = bar.ts_event.as_u64().saturating_sub(M1_STEP_NS);
        let revised = self.try_revise_previous_bucket(target_bar_type, step_ns, bar, bar_open_ns)?;
        Ok((false, revised))
    }

    /// Ingests a live `1m` bar and emits any newly closed or revised higher-timeframe bars.
    ///
    /// # Errors
    ///
    /// Returns [`DataInfraError`] if aggregated bar construction or OHLC validation fails.
    pub fn ingest_1m_bar(
        &mut self,
        target_bar_type: BarType,
        bar: &Bar,
        session_bounds: Option<(u64, u64)>,
    ) -> DataInfraResult<Vec<Bar>> {
        let step_ns = timeframe_step_ns(&target_bar_type);
        let bar_open_ns = bar.ts_event.as_u64().saturating_sub(M1_STEP_NS);
        let (bucket_open_ns, flush_close_ns) =
            compute_bucket_bounds_ns_with_bounds(target_bar_type, bar_open_ns, session_bounds);
        let mut emitted_bars = Vec::new();

        if self.bucket_open_ns == 0 {
            self.bucket_open_ns = bucket_open_ns;
            self.flush_close_ns = flush_close_ns;
        } else if bucket_open_ns != self.bucket_open_ns {
            let (should_insert, maybe_bar) = self.handle_out_of_order_bucket(
                target_bar_type,
                (bucket_open_ns, flush_close_ns),
                step_ns,
                bar,
            )?;
            if let Some(emitted) = maybe_bar {
                emitted_bars.push(emitted);
            }
            if !should_insert {
                return Ok(emitted_bars);
            }
        }

        self.minutes.insert(bar_open_ns, *bar);
        if let Some(agg_bar) = self.emit_current_if_ready(target_bar_type, step_ns, bar)? {
            emitted_bars.push(agg_bar);
        }
        Ok(emitted_bars)
    }
}
