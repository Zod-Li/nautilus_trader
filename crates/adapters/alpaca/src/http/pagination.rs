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

//! Cursor pagination helpers for Alpaca `GET /v2/orders`.

use ahash::AHashSet;

use crate::http::models::AlpacaOrderResponse;

pub(super) fn order_cursor_timestamp(order: &AlpacaOrderResponse) -> &str {
    order
        .submitted_at
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| order.created_at.trim())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PageCursorStep {
    Advanced,
    Exhausted,
    Stalled,
}

pub(super) struct OrdersPageCursor {
    pub(super) after: Option<String>,
    pub(super) until: Option<String>,
    ascending: bool,
    last_boundary: Option<jiff::Timestamp>,
}

impl OrdersPageCursor {
    pub(super) fn new(after: Option<&str>, until: Option<&str>) -> Self {
        Self {
            after: after.map(str::to_string),
            until: until.map(str::to_string),
            ascending: after.is_some() && until.is_none(),
            last_boundary: None,
        }
    }

    pub(super) fn direction(&self) -> &'static str {
        if self.ascending { "asc" } else { "desc" }
    }

    pub(super) fn is_exhausted(&self) -> bool {
        let (Some(after_s), Some(until_s)) = (self.after.as_deref(), self.until.as_deref()) else {
            return false;
        };
        let (Ok(after_dt), Ok(until_dt)) = (
            after_s.trim().parse::<jiff::Timestamp>(),
            until_s.trim().parse::<jiff::Timestamp>(),
        ) else {
            return false;
        };
        until_dt <= after_dt
    }

    fn is_direction_valid(&self, first_dt: jiff::Timestamp, last_dt: jiff::Timestamp) -> bool {
        !((self.ascending && first_dt > last_dt) || (!self.ascending && first_dt < last_dt))
    }

    fn is_valid_page_order(&self, first_dt: jiff::Timestamp, last_dt: jiff::Timestamp) -> bool {
        if first_dt == last_dt || !self.is_direction_valid(first_dt, last_dt) {
            return false;
        }
        match self.last_boundary {
            Some(prev) if self.ascending => last_dt > prev,
            Some(prev) => last_dt < prev,
            None => true,
        }
    }

    fn shifted_bound_dt(&self, last_dt: jiff::Timestamp) -> Option<jiff::Timestamp> {
        // Alpaca `GET /v2/orders` `after`/`until` bounds are strictly exclusive on `submitted_at`.
        // Shift by 1us inward (overlapping) so boundary timestamp ties are never dropped;
        // duplicates are removed by `order.id` in `append_unique_orders`.
        let step = jiff::SignedDuration::from_micros(1);
        let shifted = if self.ascending {
            last_dt.checked_sub(step)
        } else {
            last_dt.checked_add(step)
        };
        shifted.ok()
    }

    pub(super) fn advance(&mut self, first_ts: Option<&str>, last_ts: Option<&str>) -> PageCursorStep {
        let (Some(first), Some(last)) = (first_ts, last_ts) else {
            return PageCursorStep::Stalled;
        };
        let (Ok(first_dt), Ok(last_dt)) = (
            first.trim().parse::<jiff::Timestamp>(),
            last.trim().parse::<jiff::Timestamp>(),
        ) else {
            return PageCursorStep::Stalled;
        };
        if !self.is_direction_valid(first_dt, last_dt) {
            return PageCursorStep::Stalled;
        }
        let Some(next_dt) = self.shifted_bound_dt(last_dt) else {
            return PageCursorStep::Stalled;
        };
        if !self.ascending
            && let Some(after_dt) = self
                .after
                .as_deref()
                .and_then(|s| s.trim().parse::<jiff::Timestamp>().ok())
            && next_dt <= after_dt
        {
            return PageCursorStep::Exhausted;
        }
        if !self.is_valid_page_order(first_dt, last_dt) {
            return PageCursorStep::Stalled;
        }
        let next = next_dt.to_string();
        let slot = if self.ascending { &mut self.after } else { &mut self.until };
        if slot.as_deref() == Some(next.as_str()) {
            return PageCursorStep::Stalled;
        }
        *slot = Some(next);
        self.last_boundary = Some(last_dt);
        PageCursorStep::Advanced
    }
}

pub(super) fn append_unique_orders(
    all: &mut Vec<AlpacaOrderResponse>,
    seen: &mut AHashSet<String>,
    page: Vec<AlpacaOrderResponse>,
) -> usize {
    let mut added = 0usize;
    for order in page {
        if seen.insert(order.id.trim().to_string()) {
            all.push(order);
            added += 1;
        }
    }
    added
}
