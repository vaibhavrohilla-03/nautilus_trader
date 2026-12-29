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

//! Pure time, exact decimal, lot-unit, money, and order-tag conversions for Kite.

use std::str::FromStr;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime};
use nautilus_core::UnixNanos;
use nautilus_model::{
    identifiers::ClientOrderId,
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use sha2::{Digest, Sha256};

use super::consts::IST_OFFSET_SECS;

/// Returns the fixed UTC+05:30 offset for Indian Standard Time.
///
/// # Panics
///
/// Panics if `IST_OFFSET_SECS` (`19_800`) is outside `[-86_399, 86_399]` (unreachable for the
/// fixed constant).
#[must_use]
pub const fn ist_offset() -> FixedOffset {
    FixedOffset::east_opt(IST_OFFSET_SECS).expect("valid IST fixed offset")
}

/// Converts an IST wall-clock [`NaiveDateTime`] (from `kiteconnect`'s offset-stripping parser)
/// to UTC [`UnixNanos`].
///
/// # Errors
///
/// Returns an error if the timestamp cannot be represented as non-negative nanoseconds since epoch.
pub fn ist_naive_to_unix_nanos(dt: NaiveDateTime) -> anyhow::Result<UnixNanos> {
    let fixed = dt
        .and_local_timezone(ist_offset())
        .single()
        .ok_or_else(|| anyhow::anyhow!("Ambiguous or invalid IST timestamp: {dt}"))?;
    fixed_datetime_to_unix_nanos(fixed)
}

/// Converts a timezone-aware [`DateTime<FixedOffset>`] (e.g., `Candle.date`) to UTC [`UnixNanos`].
///
/// # Errors
///
/// Returns an error if the timestamp overflows `i64` nanoseconds or precedes the Unix epoch.
pub fn fixed_datetime_to_unix_nanos(dt: DateTime<FixedOffset>) -> anyhow::Result<UnixNanos> {
    let nanos = dt
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow::anyhow!("Timestamp out of nanosecond range: {dt}"))?;
    let nanos_u64 =
        u64::try_from(nanos).map_err(|_| anyhow::anyhow!("Timestamp precedes Unix epoch: {dt}"))?;
    Ok(UnixNanos::from(nanos_u64))
}

/// Converts a UTC [`UnixNanos`] timestamp to an IST wall-clock [`NaiveDateTime`].
///
/// # Errors
///
/// Returns an error if `ts` exceeds `i64::MAX`.
pub fn unix_nanos_to_ist_naive(ts: UnixNanos) -> anyhow::Result<NaiveDateTime> {
    let nanos = i64::try_from(ts.as_u64())
        .map_err(|_| anyhow::anyhow!("UnixNanos exceeds i64 range: {}", ts.as_u64()))?;
    Ok(DateTime::from_timestamp_nanos(nanos)
        .with_timezone(&ist_offset())
        .naive_local())
}

/// Converts a derivative expiry date to `15:30:00` IST in UTC [`UnixNanos`].
///
/// # Errors
///
/// Returns an error if the resulting timestamp cannot be represented as UTC [`UnixNanos`].
pub fn expiry_date_to_unix_nanos(date: NaiveDate) -> anyhow::Result<UnixNanos> {
    let dt = date
        .and_hms_opt(15, 30, 0)
        .ok_or_else(|| anyhow::anyhow!("Invalid expiry time for date {date}"))?;
    ist_naive_to_unix_nanos(dt)
}

/// Converts a finite `f64` from the Kite wire model into an exact [`Decimal`] via its shortest
/// decimal round-trip representation, avoiding binary float artifact tails.
///
/// # Errors
///
/// Returns an error if `value` is non-finite or fails decimal parsing.
pub fn f64_to_decimal(value: f64) -> anyhow::Result<Decimal> {
    anyhow::ensure!(value.is_finite(), "Non-finite Kite numeric value: {value}");
    Decimal::from_str(&value.to_string())
        .map_err(|e| anyhow::anyhow!("Failed to parse Kite decimal '{value}': {e}"))
}

/// Converts a Kite `f64` price to a Nautilus [`Price`] at `precision` decimal places.
///
/// # Errors
///
/// Returns an error if `value` is non-finite or exceeds [`Price`] bounds.
pub fn f64_to_price(value: f64, precision: u8) -> anyhow::Result<Price> {
    let decimal = f64_to_decimal(value)?;
    Price::from_decimal_dp(decimal, precision)
        .map_err(|e| anyhow::anyhow!("Invalid Kite price {value} at precision {precision}: {e}"))
}

/// Converts an optional positive Kite `f64` price (`0.0` treated as absent for market/SL-M orders).
///
/// # Errors
///
/// Returns an error if a positive value is invalid for [`Price`].
pub fn optional_positive_price(value: f64, precision: u8) -> anyhow::Result<Option<Price>> {
    let decimal = f64_to_decimal(value)?;
    if decimal <= Decimal::ZERO {
        return Ok(None);
    }
    Price::from_decimal_dp(decimal, precision)
        .map(Some)
        .map_err(|e| anyhow::anyhow!("Invalid Kite price {value} at precision {precision}: {e}"))
}

/// Converts a [`Decimal`] INR amount into [`Money`] preserving native fixed-point precision
/// instead of rounding to 2dp currency precision.
///
/// # Errors
///
/// Returns an error if the value exceeds [`Money`] bounds.
pub fn decimal_to_inr_money(decimal: Decimal) -> anyhow::Result<Money> {
    Money::from_decimal_native(decimal, Currency::INR())
        .map_err(|e| anyhow::anyhow!("Invalid INR money amount {decimal}: {e}"))
}

/// Converts a Kite `f64` INR amount into [`Money`] preserving native fixed-point precision.
///
/// # Errors
///
/// Returns an error if `value` is non-finite or exceeds [`Money`] bounds.
pub fn f64_to_inr_money(value: f64) -> anyhow::Result<Money> {
    decimal_to_inr_money(f64_to_decimal(value)?)
}

/// Converts a positive integer Nautilus quantity (lots for F&O, shares for equity) into Kite
/// API units (`lots * lot_size`).
///
/// # Errors
///
/// Returns an error if `lots` is non-positive, fractional, `lot_size == 0`, or overflows `i64`.
pub fn lots_to_kite_units(lots: Quantity, lot_size: u64) -> anyhow::Result<i64> {
    anyhow::ensure!(lot_size >= 1, "lot_size must be at least 1");
    let dec = lots.as_decimal();
    anyhow::ensure!(
        dec > Decimal::ZERO,
        "Order quantity must be positive, received {dec}"
    );
    anyhow::ensure!(
        dec.fract().is_zero(),
        "Order quantity must be a whole number of lots/shares, received {dec}"
    );
    let lot_count = dec
        .to_u64()
        .ok_or_else(|| anyhow::anyhow!("Order quantity exceeds u64 range: {dec}"))?;
    let units = lot_count
        .checked_mul(lot_size)
        .ok_or_else(|| anyhow::anyhow!("Kite unit quantity overflow: {lot_count} * {lot_size}"))?;
    i64::try_from(units)
        .map_err(|_| anyhow::anyhow!("Kite unit quantity exceeds i64 range: {units}"))
}

/// Converts non-negative Kite API units into exact Nautilus lots/shares without rounding.
///
/// # Errors
///
/// Returns an error if `units < 0`, `lot_size == 0`, or `units` is not exactly divisible by
/// `lot_size`.
pub fn kite_units_to_lots(
    units: i64,
    lot_size: u64,
    instrument_token: u32,
) -> anyhow::Result<Quantity> {
    anyhow::ensure!(
        lot_size >= 1,
        "Invalid lot_size 0 for Kite instrument_token {instrument_token}"
    );
    let units_u64 = u64::try_from(units).map_err(|_| {
        anyhow::anyhow!("Negative Kite quantity {units} for instrument_token {instrument_token}")
    })?;
    let remainder = units_u64 % lot_size;
    anyhow::ensure!(
        remainder == 0,
        "Kite quantity {units} for instrument_token {instrument_token} is not divisible by lot_size {lot_size} (remainder {remainder})"
    );
    let lots = units_u64 / lot_size;
    Quantity::from_decimal_dp(Decimal::from(lots), 0).map_err(|e| {
        anyhow::anyhow!(
            "Invalid lot quantity {lots} for Kite instrument_token {instrument_token}: {e}"
        )
    })
}

/// Converts a Kite `f64` unit quantity (as used on `Order` and `Trade`) into exact Nautilus lots.
///
/// # Errors
///
/// Returns an error if `units` is non-finite, fractional, negative, or not divisible by `lot_size`.
pub fn kite_f64_units_to_lots(
    units: f64,
    lot_size: u64,
    instrument_token: u32,
) -> anyhow::Result<Quantity> {
    let dec = f64_to_decimal(units)?;
    anyhow::ensure!(
        dec.fract().is_zero(),
        "Fractional Kite quantity {units} for instrument_token {instrument_token}"
    );
    let units_i64 = dec.to_i64().ok_or_else(|| {
        anyhow::anyhow!(
            "Kite quantity {units} out of i64 range for instrument_token {instrument_token}"
        )
    })?;
    kite_units_to_lots(units_i64, lot_size, instrument_token)
}

/// Extracts exact integer Kite units represented by one Nautilus contract/share for an instrument.
///
/// Equities return `1`; futures and options return their positive integer `multiplier`.
///
/// # Errors
///
/// Returns an error if the instrument variant is unsupported or has a non-integer or
/// non-positive multiplier.
pub fn instrument_lot_size_units(instrument: &InstrumentAny) -> anyhow::Result<u64> {
    match instrument {
        InstrumentAny::Equity(_) => Ok(1),
        InstrumentAny::FuturesContract(contract) => {
            let dec = contract.multiplier.as_decimal();
            anyhow::ensure!(
                dec > Decimal::ZERO && dec.fract().is_zero(),
                "FuturesContract {} multiplier must be a positive integer, received {dec}",
                contract.id
            );
            dec.to_u64().ok_or_else(|| {
                anyhow::anyhow!(
                    "FuturesContract {} multiplier overflows u64: {dec}",
                    contract.id
                )
            })
        }
        InstrumentAny::OptionContract(contract) => {
            let dec = contract.multiplier.as_decimal();
            anyhow::ensure!(
                dec > Decimal::ZERO && dec.fract().is_zero(),
                "OptionContract {} multiplier must be a positive integer, received {dec}",
                contract.id
            );
            dec.to_u64().ok_or_else(|| {
                anyhow::anyhow!(
                    "OptionContract {} multiplier overflows u64: {dec}",
                    contract.id
                )
            })
        }
        other => anyhow::bail!("Unsupported instrument variant for Kite: {}", other.id()),
    }
}

/// Generates a deterministic 20-character ASCII alphanumeric Kite order tag from a
/// [`ClientOrderId`] (`"n"` followed by the first 19 lowercase hex characters of SHA-256).
#[must_use]
pub fn make_tag(client_order_id: ClientOrderId) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(client_order_id.as_str().as_bytes());
    let mut tag = String::with_capacity(20);
    tag.push('n');
    // 10 bytes give 20 hex nibbles; take the first 19 nibbles after the 'n' prefix.
    for &byte in &digest[..9] {
        tag.push(HEX[(byte >> 4) as usize] as char);
        tag.push(HEX[(byte & 0x0f) as usize] as char);
    }
    tag.push(HEX[(digest[9] >> 4) as usize] as char);
    tag
}

/// Converts a positive [`Decimal`] to `f64` solely at the Kite JSON/form wire boundary.
///
/// # Errors
///
/// Returns an error if the decimal cannot be converted to a finite `f64`.
pub fn decimal_to_wire_f64(decimal: Decimal) -> anyhow::Result<f64> {
    let value = decimal
        .to_f64()
        .ok_or_else(|| anyhow::anyhow!("Decimal value cannot be represented as f64: {decimal}"))?;
    anyhow::ensure!(value.is_finite(), "Non-finite wire price: {value}");
    Ok(value)
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use nautilus_core::UnixNanos;
    use nautilus_model::{identifiers::ClientOrderId, types::Quantity};
    use rstest::rstest;
    use rust_decimal_macros::dec;

    use super::*;

    #[rstest]
    fn test_ist_naive_to_unix_nanos() {
        let dt = NaiveDate::from_ymd_opt(2026, 1, 15)
            .unwrap()
            .and_hms_opt(9, 15, 0)
            .unwrap();
        let nanos = ist_naive_to_unix_nanos(dt).unwrap();
        let expected_utc = NaiveDate::from_ymd_opt(2026, 1, 15)
            .unwrap()
            .and_hms_opt(3, 45, 0)
            .unwrap()
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap() as u64;
        assert_eq!(nanos, UnixNanos::from(expected_utc));
        assert_eq!(unix_nanos_to_ist_naive(nanos).unwrap(), dt);
    }

    #[rstest]
    fn test_fixed_datetime_preserves_offset() {
        let dt = DateTime::parse_from_rfc3339("2026-01-15T09:15:00+05:30").unwrap();
        let expected = DateTime::parse_from_rfc3339("2026-01-15T03:45:00Z").unwrap();
        assert_eq!(
            fixed_datetime_to_unix_nanos(dt).unwrap(),
            fixed_datetime_to_unix_nanos(expected).unwrap()
        );
    }

    #[rstest]
    fn test_expiry_date_is_1530_ist() {
        let date = NaiveDate::from_ymd_opt(2026, 1, 29).unwrap();
        let nanos = expiry_date_to_unix_nanos(date).unwrap();
        let expected = DateTime::parse_from_rfc3339("2026-01-29T10:00:00Z").unwrap();
        assert_eq!(nanos, fixed_datetime_to_unix_nanos(expected).unwrap());
    }

    #[rstest]
    fn test_f64_to_decimal_exact_shortest_repr() {
        assert_eq!(f64_to_decimal(0.05).unwrap(), dec!(0.05));
        assert_eq!(f64_to_decimal(23.689427).unwrap(), dec!(23.689427));
        assert!(f64_to_decimal(f64::NAN).is_err());
        assert!(f64_to_decimal(f64::INFINITY).is_err());
    }

    #[rstest]
    fn test_lots_and_units_exact() {
        assert_eq!(lots_to_kite_units(Quantity::from(2), 65).unwrap(), 130);
        assert_eq!(lots_to_kite_units(Quantity::from(5), 1).unwrap(), 5);
        assert!(lots_to_kite_units(Quantity::from(0), 65).is_err());
        assert!(lots_to_kite_units(Quantity::from("1.5"), 65).is_err());

        assert_eq!(
            kite_units_to_lots(130, 65, 12345).unwrap(),
            Quantity::from(2)
        );
        assert_eq!(kite_units_to_lots(0, 65, 12345).unwrap(), Quantity::from(0));
        let err = kite_units_to_lots(130, 100, 99999).unwrap_err().to_string();
        assert!(err.contains("99999"), "{err}");
        assert!(err.contains("130"), "{err}");
        assert!(err.contains("100"), "{err}");
        assert!(kite_units_to_lots(-65, 65, 12345).is_err());
        assert!(kite_f64_units_to_lots(130.5, 65, 12345).is_err());
        assert_eq!(
            kite_f64_units_to_lots(65.0, 65, 12345).unwrap(),
            Quantity::from(1)
        );
    }

    #[rstest]
    fn test_make_tag_format_and_stability() {
        let cid = ClientOrderId::from("O-20261229-091500-001-001-1");
        let tag1 = make_tag(cid);
        let tag2 = make_tag(cid);
        assert_eq!(tag1, tag2);
        assert_eq!(tag1.len(), 20);
        assert!(tag1.starts_with('n'));
        assert!(tag1.bytes().all(|b| b.is_ascii_alphanumeric()));

        let other = make_tag(ClientOrderId::from("O-20261229-091500-001-001-2"));
        assert_ne!(tag1, other);
    }

    #[rstest]
    fn test_f64_to_inr_money_preserves_native_precision() {
        let money = f64_to_inr_money(0.582_696_8).unwrap();
        assert_eq!(money.currency, Currency::INR());
        assert_eq!(money.as_decimal(), dec!(0.5826968));
    }
}
