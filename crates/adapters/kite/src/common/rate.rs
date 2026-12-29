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

//! Shared pacing gates for Kite Connect REST endpoint rate limits.

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use tokio::{sync::Mutex, time::Instant};

use super::consts::{
    GENERAL_SPACING_MS, HISTORICAL_SPACING_MS, ORDERS_SPACING_MS, QUOTE_SPACING_MS,
};

/// Computes the next allowed request slot timestamp in milliseconds.
///
/// Pure scheduling rule: if the previous slot is already in the past, the caller runs
/// immediately at `now_ms`; otherwise it runs at `prev_slot_ms` and pushes the next slot
/// forward by `spacing_ms`.
#[must_use]
pub const fn next_slot(prev_slot_ms: u64, now_ms: u64, spacing_ms: u64) -> u64 {
    let start = if prev_slot_ms > now_ms {
        prev_slot_ms
    } else {
        now_ms
    };
    start.saturating_add(spacing_ms)
}

/// Async pacing gate backed by a monotonic `tokio::time::Instant`.
#[derive(Debug)]
pub struct RateGate {
    spacing_ms: u64,
    origin: Instant,
    next_allowed_ms: Mutex<u64>,
}

impl RateGate {
    /// Creates a new gate enforcing `spacing_ms` between consecutive calls.
    #[must_use]
    pub fn new(spacing_ms: u64) -> Self {
        Self {
            spacing_ms,
            origin: Instant::now(),
            next_allowed_ms: Mutex::new(0),
        }
    }

    /// Waits outside the mutex until the caller's reserved slot arrives.
    pub async fn acquire(&self) {
        let wait_ms = {
            let mut next = self.next_allowed_ms.lock().await;
            let now_ms = u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX);
            let scheduled = if *next > now_ms { *next } else { now_ms };
            *next = next_slot(*next, now_ms, self.spacing_ms);
            scheduled.saturating_sub(now_ms)
        };

        if wait_ms > 0 {
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        }
    }
}

/// Shared rate-limit gates covering all four Kite Connect REST budgets.
#[derive(Debug)]
pub struct RateLimiters {
    /// Quote, LTP, and OHLC endpoints (1 req/s).
    pub quote: RateGate,
    /// Historical candle endpoint (3 req/s).
    pub historical: RateGate,
    /// Order placement endpoint (10 req/s).
    pub orders: RateGate,
    /// Shared general REST bucket (10 req/s combined).
    pub general: RateGate,
}

impl Default for RateLimiters {
    fn default() -> Self {
        Self::new()
    }
}

impl RateLimiters {
    /// Creates a fresh set of Kite Connect REST pacing gates.
    #[must_use]
    pub fn new() -> Self {
        Self {
            quote: RateGate::new(QUOTE_SPACING_MS),
            historical: RateGate::new(HISTORICAL_SPACING_MS),
            orders: RateGate::new(ORDERS_SPACING_MS),
            general: RateGate::new(GENERAL_SPACING_MS),
        }
    }
}

/// Returns the process-wide shared [`RateLimiters`] instance used by Kite data and execution
/// clients so combined REST traffic respects a single set of per-second pacing gates.
#[must_use]
pub fn shared_rate_limiters() -> Arc<RateLimiters> {
    static SHARED: OnceLock<Arc<RateLimiters>> = OnceLock::new();
    Arc::clone(SHARED.get_or_init(|| Arc::new(RateLimiters::new())))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_next_slot_burst_and_idle_reset() {
        let s1 = next_slot(0, 0, 350);
        assert_eq!(s1, 350);
        let s2 = next_slot(s1, 0, 350);
        assert_eq!(s2, 700);
        let s3 = next_slot(s2, 0, 350);
        assert_eq!(s3, 1_050);

        // Late call after idle resets to now + spacing.
        let s4 = next_slot(s3, 5_000, 350);
        assert_eq!(s4, 5_350);
    }

    #[rstest]
    fn test_shared_rate_limiters_returns_same_arc() {
        let a = shared_rate_limiters();
        let b = shared_rate_limiters();
        assert!(Arc::ptr_eq(&a, &b));
    }
}
