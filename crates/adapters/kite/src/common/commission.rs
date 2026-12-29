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

//! Telescoping prefix commission calculation using Kite `POST /charges/orders`.

use std::collections::HashMap;

use kiteconnect::{
    ChargesParams, KiteConnect, OrderChargesParam, OrderType, Product, Trade, TransactionType,
    Variety,
};
use nautilus_model::types::{Currency, Money};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use super::{
    consts::MAX_CHARGES_BATCH_SIZE,
    convert::{
        decimal_to_inr_money, decimal_to_wire_f64, f64_to_decimal, f64_to_inr_money,
        ist_naive_to_unix_nanos,
    },
    error::format_kite_error,
    rate::RateLimiters,
};

/// Parent order metadata required by `POST /charges/orders` for an order's trade legs.
#[derive(Debug, Clone)]
pub struct OrderChargeMetadata {
    pub exchange: kiteconnect::Exchange,
    pub tradingsymbol: String,
    pub transaction_type: TransactionType,
    pub variety: Variety,
    pub product: Product,
    pub order_type: OrderType,
}

/// Prepared prefix parameter paired with its `(order_id, leg_index)` mapping.
#[derive(Debug, Clone)]
struct PrefixRequest {
    order_id: String,
    leg_index: usize,
    expected_tradingsymbol: String,
    expected_quantity: i64,
    param: OrderChargesParam,
}

/// Sorts an order's trade legs chronologically by `(ts_event, trade_id)` in IST -> UTC nanos.
///
/// # Errors
///
/// Returns an error if any trade timestamp fails conversion.
pub fn sort_order_trades(trades: &mut [Trade]) -> anyhow::Result<()> {
    let mut keys: Vec<(u64, String, usize)> = Vec::with_capacity(trades.len());
    for (idx, trade) in trades.iter().enumerate() {
        let ts = ist_naive_to_unix_nanos(trade.exchange_timestamp)
            .or_else(|_| ist_naive_to_unix_nanos(trade.fill_timestamp))?;
        keys.push((ts.as_u64(), trade.trade_id.clone(), idx));
    }
    keys.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let original = trades.to_vec();
    for (dst, (_, _, src)) in keys.into_iter().enumerate() {
        trades[dst] = original[src].clone();
    }
    Ok(())
}

/// Builds prefix `OrderChargesParam` requests across all orders (one per cumulative trade prefix).
///
/// # Errors
///
/// Returns an error if metadata is missing, a trade quantity is fractional/non-positive,
/// or cumulative VWAP is non-positive.
fn build_prefix_charge_requests(
    trades_by_order: &HashMap<String, Vec<Trade>>,
    metadata_by_order: &HashMap<String, OrderChargeMetadata>,
) -> anyhow::Result<Vec<(String, Vec<PrefixRequest>)>> {
    let mut order_ids: Vec<&String> = trades_by_order.keys().collect();
    order_ids.sort();

    let mut grouped = Vec::with_capacity(order_ids.len());
    for order_id in order_ids {
        let trades = &trades_by_order[order_id];
        if trades.is_empty() {
            continue;
        }
        let meta = metadata_by_order.get(order_id).ok_or_else(|| {
            anyhow::anyhow!("Missing parent order metadata for Kite order_id '{order_id}' when calculating commissions")
        })?;

        let mut cum_qty: i64 = 0;
        let mut cum_notional = Decimal::ZERO;
        let mut reqs = Vec::with_capacity(trades.len());

        for (leg_index, trade) in trades.iter().enumerate() {
            let qty_dec = f64_to_decimal(trade.quantity)?;
            anyhow::ensure!(
                qty_dec > Decimal::ZERO && qty_dec.fract().is_zero(),
                "Invalid trade quantity {} for order {order_id} trade {}",
                trade.quantity,
                trade.trade_id
            );
            let qty_i64 = qty_dec.to_i64().ok_or_else(|| {
                anyhow::anyhow!(
                    "Trade quantity {} overflows i64 for order {order_id} trade {}",
                    trade.quantity,
                    trade.trade_id
                )
            })?;
            let px_dec = f64_to_decimal(trade.average_price)?;
            anyhow::ensure!(
                px_dec > Decimal::ZERO,
                "Non-positive trade price {} for order {order_id} trade {}",
                trade.average_price,
                trade.trade_id
            );

            cum_qty = cum_qty.checked_add(qty_i64).ok_or_else(|| {
                anyhow::anyhow!("Cumulative quantity overflow for order {order_id}")
            })?;
            let leg_notional = qty_dec.checked_mul(px_dec).ok_or_else(|| {
                anyhow::anyhow!("Cumulative notional overflow for order {order_id}")
            })?;
            cum_notional = cum_notional.checked_add(leg_notional).ok_or_else(|| {
                anyhow::anyhow!("Cumulative notional overflow for order {order_id}")
            })?;
            let cum_vwap = cum_notional
                .checked_div(Decimal::from(cum_qty))
                .ok_or_else(|| anyhow::anyhow!("Zero cumulative quantity for order {order_id}"))?;
            anyhow::ensure!(
                cum_vwap > Decimal::ZERO,
                "Non-positive cumulative VWAP {cum_vwap} for order {order_id}"
            );

            let param = OrderChargesParam::new(
                format!("{order_id}:{leg_index}"),
                meta.exchange,
                meta.tradingsymbol.clone(),
                meta.transaction_type,
                meta.variety,
                meta.product,
                meta.order_type,
                cum_qty,
                decimal_to_wire_f64(cum_vwap)?,
            );
            reqs.push(PrefixRequest {
                order_id: order_id.clone(),
                leg_index,
                expected_tradingsymbol: meta.tradingsymbol.clone(),
                expected_quantity: cum_qty,
                param,
            });
        }
        grouped.push((order_id.clone(), reqs));
    }

    Ok(grouped)
}

/// Computes per-leg INR commissions from cumulative prefix charge totals.
///
/// Guarantees that leg `k`'s commission depends solely on prefixes `1..=k` so earlier legs
/// never shift when later partial fills arrive, and guards tiny float-rounding dips within
/// `(−0.01, 0)` INR by clamping to zero with a warning (failing closed on larger negative diffs).
///
/// # Errors
///
/// Returns an error if a cumulative charge drops by `0.01` INR or more or exceeds `Money` bounds.
pub fn telescoping_leg_commissions(
    order_id: &str,
    prefix_totals: &[Money],
) -> anyhow::Result<Vec<Money>> {
    let min_allowed_dip = Decimal::new(-1, 2); // -0.01 INR
    let mut prev = Money::zero(Currency::INR());
    let mut legs = Vec::with_capacity(prefix_totals.len());

    for (idx, &curr) in prefix_totals.iter().enumerate() {
        let diff = curr.as_decimal() - prev.as_decimal();
        if diff < Decimal::ZERO {
            if diff > min_allowed_dip {
                log::warn!(
                    "Clamping tiny negative Kite charge diff {diff} INR to 0 for order {order_id} leg {idx} (prev={prev}, curr={curr})"
                );
                legs.push(Money::zero(Currency::INR()));
                // Keep `prev` at the high-water mark so subsequent legs don't double-charge.
                continue;
            }
            anyhow::bail!(
                "Cumulative Kite charges dropped by {diff} INR for order {order_id} leg {idx} (prev={prev}, curr={curr})"
            );
        }
        legs.push(decimal_to_inr_money(diff)?);
        prev = curr;
    }

    Ok(legs)
}

/// Fetches telescoping prefix commissions from `POST /charges/orders` in batches of `<= 50`.
///
/// Returns a map `order_id -> Vec<Money>` aligned with the sorted trade slices passed in.
/// Fails closed on HTTP errors, length mismatches, or symbol/quantity alignment mismatches.
///
/// # Errors
///
/// Returns an error if metadata is missing, Kite fails the charges request, or response rows
/// do not align with the submitted prefix requests.
pub async fn compute_prefix_commissions(
    kite: &KiteConnect,
    rate_limiters: &RateLimiters,
    trades_by_order: &HashMap<String, Vec<Trade>>,
    metadata_by_order: &HashMap<String, OrderChargeMetadata>,
) -> anyhow::Result<HashMap<String, Vec<Money>>> {
    let grouped = build_prefix_charge_requests(trades_by_order, metadata_by_order)?;
    let mut flat: Vec<PrefixRequest> = Vec::new();
    let mut lengths: Vec<(String, usize)> = Vec::with_capacity(grouped.len());
    for (order_id, reqs) in grouped {
        lengths.push((order_id, reqs.len()));
        flat.extend(reqs);
    }

    if flat.is_empty() {
        return Ok(HashMap::new());
    }

    let mut flat_totals: Vec<Money> = Vec::with_capacity(flat.len());
    for chunk in flat.chunks(MAX_CHARGES_BATCH_SIZE) {
        let params: Vec<OrderChargesParam> = chunk.iter().map(|r| r.param.clone()).collect();
        rate_limiters.general.acquire().await;
        let responses = kite
            .order_charges(ChargesParams::new(params))
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to calculate Kite order charges: {}",
                    format_kite_error(&e)
                )
            })?;

        anyhow::ensure!(
            responses.len() == chunk.len(),
            "Kite /charges/orders length mismatch: sent {}, received {}",
            chunk.len(),
            responses.len()
        );

        for (req, resp) in chunk.iter().zip(responses.iter()) {
            let resp_qty_dec = f64_to_decimal(resp.quantity)?;
            let resp_qty_i64 = resp_qty_dec.to_i64().ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid quantity {} in Kite /charges/orders response for order {}",
                    resp.quantity,
                    req.order_id
                )
            })?;
            anyhow::ensure!(
                resp.tradingsymbol == req.expected_tradingsymbol
                    && resp_qty_i64 == req.expected_quantity,
                "Kite /charges/orders alignment mismatch for order {} leg {}: expected ({}, {}), received ({}, {})",
                req.order_id,
                req.leg_index,
                req.expected_tradingsymbol,
                req.expected_quantity,
                resp.tradingsymbol,
                resp_qty_i64
            );
            flat_totals.push(f64_to_inr_money(resp.charges.total)?);
        }
    }

    let mut out = HashMap::with_capacity(lengths.len());
    let mut cursor = 0_usize;
    for (order_id, len) in lengths {
        let slice = &flat_totals[cursor..cursor + len];
        cursor += len;
        out.insert(
            order_id.clone(),
            telescoping_leg_commissions(&order_id, slice)?,
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use rust_decimal_macros::dec;

    use super::*;

    #[rstest]
    fn test_telescoping_exact_sum_and_prefix_stability() {
        let c1 = f64_to_inr_money(23.60).unwrap();
        let c2 = f64_to_inr_money(27.14).unwrap();
        let c3 = f64_to_inr_money(30.685_432_1).unwrap();

        let full = telescoping_leg_commissions("ORD-1", &[c1, c2, c3]).unwrap();
        assert_eq!(full.len(), 3);
        assert_eq!(full[0], c1);
        assert_eq!(full[0] + full[1], c2);
        assert_eq!(full[0] + full[1] + full[2], c3);
        assert_eq!(full[2].as_decimal(), dec!(3.5454321));

        // Leg 1 computed alone matches leg 1 computed alongside later legs.
        let single = telescoping_leg_commissions("ORD-1", &[c1]).unwrap();
        assert_eq!(single[0], full[0]);
    }

    #[rstest]
    fn test_telescoping_clamps_tiny_negative_dip_and_errors_on_large_drop() {
        let c1 = f64_to_inr_money(20.000_5).unwrap();
        let c2_tiny_dip = f64_to_inr_money(20.000_0).unwrap();
        let c3 = f64_to_inr_money(21.000_5).unwrap();
        let legs = telescoping_leg_commissions("ORD-2", &[c1, c2_tiny_dip, c3]).unwrap();
        assert_eq!(legs[0], c1);
        assert_eq!(legs[1], Money::zero(Currency::INR()));
        assert_eq!(legs[2], f64_to_inr_money(1.0).unwrap());

        let c_bad = f64_to_inr_money(19.50).unwrap();
        assert!(telescoping_leg_commissions("ORD-3", &[c1, c_bad]).is_err());
    }
}
