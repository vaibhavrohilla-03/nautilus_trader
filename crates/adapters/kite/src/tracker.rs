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

//! Pure Kite order status mapping and idempotent order state reducer.

use std::collections::HashSet;

use nautilus_model::{
    enums::OrderStatus,
    reports::FillReport,
    types::{Price, Quantity},
};

/// Result of classifying a raw Kite order status string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KiteOrderStatusKind {
    /// Non-terminal pre-acknowledgement / in-flight venue state.
    Interim(OrderStatus),
    /// Working / active state on the exchange.
    Active(OrderStatus),
    /// Terminal filled state (`COMPLETE`).
    Complete,
    /// Terminal canceled state (`CANCELLED`).
    Cancelled,
    /// Terminal rejected state (`REJECTED`).
    Rejected,
    /// Terminal expired state (`LAPSED`).
    Lapsed,
    /// Unrecognized status string (treated as non-terminal with refresh).
    Unknown,
}

/// Maps a raw Kite order status string into a normalized [`KiteOrderStatusKind`].
#[must_use]
pub fn map_kite_status(status: &str) -> KiteOrderStatusKind {
    match status {
        "OPEN" | "UPDATE" | "MODIFIED" => KiteOrderStatusKind::Active(OrderStatus::Accepted),
        "TRIGGER PENDING" => KiteOrderStatusKind::Active(OrderStatus::Accepted),
        "PUT ORDER REQ RECEIVED" | "AMO REQ RECEIVED" | "VALIDATION PENDING" | "OPEN PENDING" => {
            KiteOrderStatusKind::Interim(OrderStatus::Submitted)
        }
        "MODIFY VALIDATION PENDING" | "MODIFY PENDING" => {
            KiteOrderStatusKind::Interim(OrderStatus::PendingUpdate)
        }
        "CANCEL PENDING" => KiteOrderStatusKind::Interim(OrderStatus::PendingCancel),
        "COMPLETE" => KiteOrderStatusKind::Complete,
        "CANCELLED" => KiteOrderStatusKind::Cancelled,
        "REJECTED" => KiteOrderStatusKind::Rejected,
        "LAPSED" => KiteOrderStatusKind::Lapsed,
        _ => KiteOrderStatusKind::Unknown,
    }
}

/// Maps a raw Kite order status string to a Nautilus [`OrderStatus`] for status reports.
#[must_use]
pub fn map_kite_report_status(
    status: &str,
    filled_qty: Quantity,
    quantity: Quantity,
) -> OrderStatus {
    match map_kite_status(status) {
        KiteOrderStatusKind::Complete => OrderStatus::Filled,
        KiteOrderStatusKind::Cancelled => OrderStatus::Canceled,
        KiteOrderStatusKind::Rejected => OrderStatus::Rejected,
        KiteOrderStatusKind::Lapsed => OrderStatus::Expired,
        KiteOrderStatusKind::Interim(interim) => {
            if filled_qty > Quantity::zero(filled_qty.precision) && filled_qty < quantity {
                match interim {
                    OrderStatus::PendingUpdate | OrderStatus::PendingCancel => interim,
                    _ => OrderStatus::PartiallyFilled,
                }
            } else {
                interim
            }
        }
        KiteOrderStatusKind::Active(_) => {
            if filled_qty > Quantity::zero(filled_qty.precision) && filled_qty < quantity {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Accepted
            }
        }
        KiteOrderStatusKind::Unknown => {
            if filled_qty > Quantity::zero(filled_qty.precision) && filled_qty < quantity {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Accepted
            }
        }
    }
}

/// Snapshot input fed into [`OrderStateTracker::apply`].
#[derive(Debug, Clone)]
pub struct OrderUpdateInput {
    pub status: String,
    pub status_message: Option<String>,
    pub quantity: Quantity,
    pub price: Option<Price>,
    pub trigger_price: Option<Price>,
    /// Verified authoritative fill reports fetched for this order (sorted by `ts_event`, `trade_id`).
    pub fills: Vec<FillReport>,
    /// Total cumulative filled units reported by the venue snapshot (used to guard backward moves).
    pub venue_filled_units: i64,
}

/// Ordered effect emitted by [`OrderStateTracker::apply`].
#[derive(Debug, Clone, PartialEq)]
pub enum OrderEffect {
    /// Emit `OrderAccepted` if not already accepted.
    EnsureAccepted,
    /// Emit verified authoritative fills that have not been seen before.
    EmitFills(Vec<FillReport>),
    /// Emit `OrderUpdated` because quantity, price, or trigger price changed.
    EmitUpdated {
        quantity: Quantity,
        price: Option<Price>,
        trigger_price: Option<Price>,
    },
    /// Emit terminal `OrderCanceled`.
    EmitCanceled,
    /// Emit terminal `OrderRejected` with reason.
    EmitRejected(String),
    /// Emit terminal `OrderExpired`.
    EmitExpired,
    /// Emit warning for an unrecognized Kite status string and schedule an `orders()` refresh.
    UnknownStatus(String),
    /// No event to emit for this update.
    Ignore,
}

/// Pure per-order state machine enforcing Kite postback idempotency and ordering invariants.
#[derive(Debug, Clone, Default)]
pub struct OrderStateTracker {
    accepted_emitted: bool,
    terminal: Option<OrderStatus>,
    last_qty: Option<Quantity>,
    last_price: Option<Price>,
    last_trigger_price: Option<Price>,
    last_filled_units: i64,
    seen_trade_ids: HashSet<String>,
}

impl OrderStateTracker {
    /// Creates a fresh tracker for a submitted order.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks that `OrderAccepted` has already been emitted (e.g., after cache hydration on restart).
    pub fn mark_accepted(&mut self) {
        self.accepted_emitted = true;
    }

    /// Marks that a trade ID has already been emitted or observed in cache.
    pub fn mark_trade_seen(&mut self, trade_id: impl Into<String>) {
        self.seen_trade_ids.insert(trade_id.into());
    }

    /// Marks an order terminal (e.g., after restart recovery from cache).
    pub fn mark_terminal(&mut self, status: OrderStatus) {
        self.terminal = Some(status);
        if !matches!(status, OrderStatus::Rejected) {
            self.accepted_emitted = true;
        }
    }

    /// Returns `true` if the given `trade_id` has already been emitted.
    #[must_use]
    pub fn has_seen_trade(&self, trade_id: &str) -> bool {
        self.seen_trade_ids.contains(trade_id)
    }

    /// Returns `true` if the order has reached a terminal state.
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        self.terminal.is_some()
    }

    /// Returns `true` if `OrderAccepted` has already been emitted.
    #[must_use]
    pub const fn is_accepted(&self) -> bool {
        self.accepted_emitted
    }

    /// Returns the highest cumulative filled unit count processed so far.
    #[must_use]
    pub const fn last_filled_units(&self) -> i64 {
        self.last_filled_units
    }

    /// Applies an order snapshot and any newly fetched authoritative fills, returning ordered
    /// side effects to emit.
    pub fn apply(&mut self, input: OrderUpdateInput) -> Vec<OrderEffect> {
        let kind = map_kite_status(&input.status);
        let mut effects = Vec::new();

        // Filter out already-seen trade IDs before mutating state.
        let new_fills: Vec<FillReport> = input
            .fills
            .into_iter()
            .filter(|fill| !self.seen_trade_ids.contains(fill.trade_id.as_str()))
            .collect();

        // Once terminal, ignore stale non-terminal updates and duplicate terminal transitions,
        // while still delivering any genuinely new late authoritative trade leg.
        if self.terminal.is_some() {
            if !new_fills.is_empty() {
                for fill in &new_fills {
                    self.seen_trade_ids.insert(fill.trade_id.to_string());
                }

                if input.venue_filled_units > self.last_filled_units {
                    self.last_filled_units = input.venue_filled_units;
                }
                effects.push(OrderEffect::EmitFills(new_fills));
                return effects;
            }
            return vec![OrderEffect::Ignore];
        }

        match kind {
            KiteOrderStatusKind::Interim(_) => {
                // Interim statuses are non-terminal no-ops after OrderSubmitted unless
                // authoritative fills already arrived (handled via active/terminal transitions).
                if !new_fills.is_empty() {
                    if !self.accepted_emitted {
                        self.accepted_emitted = true;
                        effects.push(OrderEffect::EnsureAccepted);
                    }
                    self.record_fills(&new_fills, input.venue_filled_units);
                    effects.push(OrderEffect::EmitFills(new_fills));
                }
            }
            KiteOrderStatusKind::Active(_) => {
                let first_active = !self.accepted_emitted;
                if first_active {
                    self.accepted_emitted = true;
                    effects.push(OrderEffect::EnsureAccepted);
                }

                // Do not let stale lower filled_quantity move state backward.
                if input.venue_filled_units >= self.last_filled_units && !new_fills.is_empty() {
                    self.record_fills(&new_fills, input.venue_filled_units);
                    effects.push(OrderEffect::EmitFills(new_fills));
                } else if !new_fills.is_empty() {
                    // Truly unseen trade_id legs are still recorded/emitted even if snapshot lagged.
                    self.record_fills(&new_fills, input.venue_filled_units);
                    effects.push(OrderEffect::EmitFills(new_fills));
                }

                let qty_or_price_changed = !first_active
                    && (self.last_qty != Some(input.quantity)
                        || self.last_price != input.price
                        || self.last_trigger_price != input.trigger_price);

                if qty_or_price_changed {
                    effects.push(OrderEffect::EmitUpdated {
                        quantity: input.quantity,
                        price: input.price,
                        trigger_price: input.trigger_price,
                    });
                }

                self.last_qty = Some(input.quantity);
                self.last_price = input.price;
                self.last_trigger_price = input.trigger_price;
            }
            KiteOrderStatusKind::Complete => {
                if !self.accepted_emitted {
                    self.accepted_emitted = true;
                    effects.push(OrderEffect::EnsureAccepted);
                }

                if !new_fills.is_empty() {
                    self.record_fills(&new_fills, input.venue_filled_units);
                    effects.push(OrderEffect::EmitFills(new_fills));
                }
                // Caller only invokes `apply` for `COMPLETE` after authoritative fill sync has
                // fetched trade legs for filled orders, so mark terminal unconditionally here.
                self.terminal = Some(OrderStatus::Filled);
                self.last_qty = Some(input.quantity);
                self.last_price = input.price;
                self.last_trigger_price = input.trigger_price;
            }
            KiteOrderStatusKind::Cancelled => {
                if !self.accepted_emitted {
                    self.accepted_emitted = true;
                    effects.push(OrderEffect::EnsureAccepted);
                }

                if !new_fills.is_empty() {
                    self.record_fills(&new_fills, input.venue_filled_units);
                    effects.push(OrderEffect::EmitFills(new_fills));
                }
                self.terminal = Some(OrderStatus::Canceled);
                effects.push(OrderEffect::EmitCanceled);
            }
            KiteOrderStatusKind::Rejected => {
                let reason = input
                    .status_message
                    .unwrap_or_else(|| "Order rejected by Kite".to_string());
                self.terminal = Some(OrderStatus::Rejected);
                effects.push(OrderEffect::EmitRejected(reason));
            }
            KiteOrderStatusKind::Lapsed => {
                if !self.accepted_emitted {
                    self.accepted_emitted = true;
                    effects.push(OrderEffect::EnsureAccepted);
                }

                if !new_fills.is_empty() {
                    self.record_fills(&new_fills, input.venue_filled_units);
                    effects.push(OrderEffect::EmitFills(new_fills));
                }
                self.terminal = Some(OrderStatus::Expired);
                effects.push(OrderEffect::EmitExpired);
            }
            KiteOrderStatusKind::Unknown => {
                effects.push(OrderEffect::UnknownStatus(input.status));
            }
        }

        if effects.is_empty() {
            effects.push(OrderEffect::Ignore);
        }
        effects
    }

    fn record_fills(&mut self, new_fills: &[FillReport], venue_filled_units: i64) {
        for fill in new_fills {
            self.seen_trade_ids.insert(fill.trade_id.to_string());
        }

        if venue_filled_units > self.last_filled_units {
            self.last_filled_units = venue_filled_units;
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide},
        identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
        types::{Currency, Money},
    };
    use rstest::rstest;

    use super::*;

    fn sample_fill(trade_id: &str, qty: u64) -> FillReport {
        FillReport::new(
            AccountId::from("KITE-AB1234"),
            InstrumentId::from("INFY.NSE"),
            VenueOrderId::from("100001"),
            TradeId::from(trade_id),
            OrderSide::Buy,
            Quantity::from(qty),
            Price::from("1500.00"),
            Money::new(1.50, Currency::INR()),
            LiquiditySide::NoLiquiditySide,
            Some(ClientOrderId::from("O-001")),
            None,
            UnixNanos::from(1_000),
            UnixNanos::from(2_000),
            None,
        )
    }

    fn update(
        status: &str,
        qty: u64,
        price: Option<&str>,
        fills: Vec<FillReport>,
        filled: i64,
    ) -> OrderUpdateInput {
        OrderUpdateInput {
            status: status.to_string(),
            status_message: None,
            quantity: Quantity::from(qty),
            price: price.map(Price::from),
            trigger_price: None,
            fills,
            venue_filled_units: filled,
        }
    }

    #[rstest]
    fn test_pre_ack_fill_and_duplicate_complete() {
        let mut tracker = OrderStateTracker::new();
        let fill = sample_fill("T-1", 10);

        let effects = tracker.apply(update(
            "COMPLETE",
            10,
            Some("1500.00"),
            vec![fill.clone()],
            10,
        ));
        assert_eq!(effects.len(), 2);
        assert_eq!(effects[0], OrderEffect::EnsureAccepted);
        assert_eq!(effects[1], OrderEffect::EmitFills(vec![fill.clone()]));
        assert!(tracker.is_terminal());

        // Duplicate COMPLETE x3 and stale OPEN must all ignore and never re-emit Accepted or fill.
        for status in ["COMPLETE", "COMPLETE", "COMPLETE", "OPEN"] {
            let eff = tracker.apply(update(status, 10, Some("1500.00"), vec![fill.clone()], 0));
            assert_eq!(eff, vec![OrderEffect::Ignore]);
        }
    }

    #[rstest]
    fn test_qty_and_price_change_emits_updated_once() {
        let mut tracker = OrderStateTracker::new();
        assert_eq!(
            tracker.apply(update("OPEN", 10, Some("1500.00"), vec![], 0)),
            vec![OrderEffect::EnsureAccepted]
        );
        assert_eq!(
            tracker.apply(update("OPEN", 10, Some("1500.00"), vec![], 0)),
            vec![OrderEffect::Ignore]
        );
        assert_eq!(
            tracker.apply(update("OPEN", 12, Some("1501.00"), vec![], 0)),
            vec![OrderEffect::EmitUpdated {
                quantity: Quantity::from(12),
                price: Some(Price::from("1501.00")),
                trigger_price: None,
            }]
        );
        assert_eq!(
            tracker.apply(update("OPEN", 12, Some("1501.00"), vec![], 0)),
            vec![OrderEffect::Ignore]
        );
    }

    #[rstest]
    fn test_cancelled_after_partial_fill() {
        let mut tracker = OrderStateTracker::new();
        let fill = sample_fill("T-1", 4);
        let eff = tracker.apply(update("OPEN", 10, Some("1500.00"), vec![fill], 4));
        assert!(matches!(eff[0], OrderEffect::EnsureAccepted));
        assert!(matches!(eff[1], OrderEffect::EmitFills(_)));

        let fill2 = sample_fill("T-2", 2);
        let eff = tracker.apply(update(
            "CANCELLED",
            10,
            Some("1500.00"),
            vec![fill2.clone()],
            6,
        ));
        assert_eq!(
            eff,
            vec![
                OrderEffect::EmitFills(vec![fill2]),
                OrderEffect::EmitCanceled
            ]
        );
        assert_eq!(
            tracker.apply(update("CANCELLED", 10, Some("1500.00"), vec![], 6)),
            vec![OrderEffect::Ignore]
        );
    }

    #[rstest]
    fn test_unknown_status_warns_non_terminal() {
        let mut tracker = OrderStateTracker::new();
        let eff = tracker.apply(update("FUTURE_STATE", 10, None, vec![], 0));
        assert_eq!(
            eff,
            vec![OrderEffect::UnknownStatus("FUTURE_STATE".to_string())]
        );
        assert!(!tracker.is_terminal());
    }

    #[rstest]
    fn test_rejected_never_emits_accepted() {
        let mut tracker = OrderStateTracker::new();
        let eff = tracker.apply(OrderUpdateInput {
            status: "REJECTED".to_string(),
            status_message: Some("Insufficient margin".to_string()),
            quantity: Quantity::from(10),
            price: None,
            trigger_price: None,
            fills: vec![],
            venue_filled_units: 0,
        });
        assert_eq!(
            eff,
            vec![OrderEffect::EmitRejected("Insufficient margin".to_string())]
        );
        assert!(!tracker.is_accepted());
        assert!(tracker.is_terminal());
    }

    #[rstest]
    fn test_stale_lower_filled_units_does_not_regress_counter() {
        let mut tracker = OrderStateTracker::new();
        let f1 = sample_fill("T-1", 5);
        tracker.apply(update("OPEN", 10, Some("1500.00"), vec![f1.clone()], 5));
        assert_eq!(tracker.last_filled_units(), 5);
        let eff = tracker.apply(update("OPEN", 10, Some("1500.00"), vec![f1], 2));
        assert_eq!(eff, vec![OrderEffect::Ignore]);
        assert_eq!(tracker.last_filled_units(), 5);
    }
}
