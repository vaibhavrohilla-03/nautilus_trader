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

//! Pure Kite CSV instrument conversion and [`InstrumentProvider`] implementation.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use async_trait::async_trait;
use kiteconnect::{Instrument as KiteInstrument, KiteConnect};
use nautilus_common::providers::{InstrumentProvider, InstrumentStore};
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    enums::AssetClass,
    identifiers::{InstrumentId, Symbol},
    instruments::{Equity, FuturesContract, Instrument, InstrumentAny, OptionContract},
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;
use ustr::Ustr;

use super::{
    convert::{expiry_date_to_unix_nanos, f64_to_decimal, f64_to_price},
    error::format_kite_error,
    rate::RateLimiters,
    symbology::{TokenMap, instrument_id_from_kite, parse_option_kind},
};

/// Result of converting a supported Kite CSV row into a Nautilus instrument.
#[derive(Debug, Clone)]
pub struct ConvertedInstrument {
    pub instrument_token: u32,
    pub exchange: String,
    pub tradingsymbol: String,
    pub lot_size: u64,
    pub instrument: InstrumentAny,
}

/// Returns `true` if a Kite CSV row belongs to the v1 supported equity/F&O scope.
///
/// Crucially checks `segment` alongside `instrument_type` because Kite marks index rows
/// (e.g. `NIFTY 50`) with `segment = "INDICES"` and `instrument_type = "EQ"`.
#[must_use]
pub fn is_in_scope_csv_row(row: &KiteInstrument, configured_exchanges: &[String]) -> bool {
    if !configured_exchanges.iter().any(|ex| ex == &row.exchange) {
        return false;
    }
    matches!(
        (
            row.exchange.as_str(),
            row.segment.as_str(),
            row.instrument_type.as_str(),
        ),
        ("NSE", "NSE", "EQ")
            | ("BSE", "BSE", "EQ")
            | ("NFO", "NFO-FUT", "FUT")
            | ("BFO", "BFO-FUT", "FUT")
            | ("NFO", "NFO-OPT", "CE" | "PE")
            | ("BFO", "BFO-OPT", "CE" | "PE")
    )
}

/// Converts an in-scope Kite CSV [`KiteInstrument`] row into a Nautilus [`InstrumentAny`].
///
/// Returns `Ok(None)` for out-of-scope rows (indices, unsupported exchanges, unsupported types).
///
/// # Errors
///
/// Returns an error if an in-scope row has invalid tick size, lot size, expiry, or strike fields.
pub fn parse_kite_instrument(
    row: &KiteInstrument,
    configured_exchanges: &[String],
    ts_init: UnixNanos,
) -> anyhow::Result<Option<ConvertedInstrument>> {
    if !is_in_scope_csv_row(row, configured_exchanges) {
        return Ok(None);
    }

    let tick_dec = f64_to_decimal(row.tick_size)?;
    anyhow::ensure!(
        tick_dec > Decimal::ZERO,
        "Non-positive tick_size {} for {}:{}",
        row.tick_size,
        row.exchange,
        row.tradingsymbol
    );
    let price_precision = u8::try_from(tick_dec.normalize().scale()).map_err(|_| {
        anyhow::anyhow!(
            "tick_size scale overflow for {}:{}",
            row.exchange,
            row.tradingsymbol
        )
    })?;
    let price_increment = Price::from_decimal_dp(tick_dec, price_precision).map_err(|e| {
        anyhow::anyhow!(
            "Invalid tick_size {} for {}:{}: {e}",
            row.tick_size,
            row.exchange,
            row.tradingsymbol
        )
    })?;

    let instrument_id = instrument_id_from_kite(&row.exchange, &row.tradingsymbol);
    let raw_symbol = Symbol::from(row.tradingsymbol.as_str());
    let currency = Currency::INR();
    let info: Params = serde_json::from_value(serde_json::json!({
        "instrument_token": row.instrument_token,
        "exchange_token": row.exchange_token,
        "segment": row.segment,
    }))
    .map_err(|e| anyhow::anyhow!("Failed to construct instrument info Params: {e}"))?;

    let (instrument, lot_size_units) = match row.instrument_type.as_str() {
        "EQ" => {
            let equity = Equity::builder()
                .instrument_id(instrument_id)
                .raw_symbol(raw_symbol)
                .currency(currency)
                .price_precision(price_precision)
                .price_increment(price_increment)
                .lot_size(Quantity::from(1))
                .margin_init(Decimal::ZERO)
                .margin_maint(Decimal::ZERO)
                .info(info)
                .ts_event(ts_init)
                .ts_init(ts_init)
                .build()
                .map_err(|e| anyhow::anyhow!("Invalid Kite Equity {instrument_id}: {e}"))?;
            (InstrumentAny::Equity(equity), 1_u64)
        }
        "FUT" => {
            let lot_size_units = parse_lot_size_units(row)?;
            let lot_qty = Quantity::from(lot_size_units);
            let expiry_date = row
                .expiry
                .ok_or_else(|| anyhow::anyhow!("Missing expiry for Kite future {instrument_id}"))?;
            let expiration_ns = expiry_date_to_unix_nanos(expiry_date)?;
            let underlying = resolve_underlying(row);
            let contract = FuturesContract::builder()
                .instrument_id(instrument_id)
                .raw_symbol(raw_symbol)
                .asset_class(AssetClass::Equity)
                .exchange(Ustr::from(row.exchange.as_str()))
                .underlying(underlying)
                .activation_ns(UnixNanos::default())
                .expiration_ns(expiration_ns)
                .currency(currency)
                .price_precision(price_precision)
                .price_increment(price_increment)
                .multiplier(lot_qty)
                .lot_size(lot_qty)
                .margin_init(Decimal::ZERO)
                .margin_maint(Decimal::ZERO)
                .info(info)
                .ts_event(ts_init)
                .ts_init(ts_init)
                .build()
                .map_err(|e| {
                    anyhow::anyhow!("Invalid Kite FuturesContract {instrument_id}: {e}")
                })?;
            (InstrumentAny::FuturesContract(contract), lot_size_units)
        }
        "CE" | "PE" => {
            let lot_size_units = parse_lot_size_units(row)?;
            let lot_qty = Quantity::from(lot_size_units);
            let expiry_date = row
                .expiry
                .ok_or_else(|| anyhow::anyhow!("Missing expiry for Kite option {instrument_id}"))?;
            let expiration_ns = expiry_date_to_unix_nanos(expiry_date)?;
            let option_kind = parse_option_kind(&row.instrument_type)?;
            let strike_dec = f64_to_decimal(row.strike)?;
            anyhow::ensure!(
                strike_dec > Decimal::ZERO,
                "Non-positive strike {} for Kite option {instrument_id}",
                row.strike
            );
            let strike_precision =
                price_precision.max(u8::try_from(strike_dec.normalize().scale()).unwrap_or(0));
            let strike_price = f64_to_price(row.strike, strike_precision)?;
            let underlying = resolve_underlying(row);
            let contract = OptionContract::builder()
                .instrument_id(instrument_id)
                .raw_symbol(raw_symbol)
                .asset_class(AssetClass::Equity)
                .exchange(Ustr::from(row.exchange.as_str()))
                .underlying(underlying)
                .option_kind(option_kind)
                .strike_price(strike_price)
                .strike_currency(currency)
                .quote_currency(currency)
                .settlement_currency(currency)
                .activation_ns(UnixNanos::default())
                .expiration_ns(expiration_ns)
                .price_precision(price_precision)
                .price_increment(price_increment)
                .multiplier(lot_qty)
                .lot_size(lot_qty)
                .margin_init(Decimal::ZERO)
                .margin_maint(Decimal::ZERO)
                .info(info)
                .ts_event(ts_init)
                .ts_init(ts_init)
                .build()
                .map_err(|e| anyhow::anyhow!("Invalid Kite OptionContract {instrument_id}: {e}"))?;
            (InstrumentAny::OptionContract(contract), lot_size_units)
        }
        other => anyhow::bail!("Unexpected Kite instrument_type '{other}' for {instrument_id}"),
    };

    Ok(Some(ConvertedInstrument {
        instrument_token: row.instrument_token,
        exchange: row.exchange.clone(),
        tradingsymbol: row.tradingsymbol.clone(),
        lot_size: lot_size_units,
        instrument,
    }))
}

fn parse_lot_size_units(row: &KiteInstrument) -> anyhow::Result<u64> {
    let dec = f64_to_decimal(row.lot_size)?;
    anyhow::ensure!(
        dec > Decimal::ZERO && dec.fract().is_zero(),
        "Invalid lot_size {} for {}:{}",
        row.lot_size,
        row.exchange,
        row.tradingsymbol
    );
    dec.try_into().map_err(|_| {
        anyhow::anyhow!(
            "lot_size {} overflows u64 for {}:{}",
            row.lot_size,
            row.exchange,
            row.tradingsymbol
        )
    })
}

fn resolve_underlying(row: &KiteInstrument) -> Ustr {
    let trimmed = row.name.trim();
    if !trimmed.is_empty() && trimmed.is_ascii() {
        Ustr::from(trimmed)
    } else {
        Ustr::from(row.tradingsymbol.as_str())
    }
}

/// Converts a slice of CSV rows and populates a [`TokenMap`], rejecting ID/token collisions.
///
/// # Errors
///
/// Returns an error if any in-scope row fails parsing or two rows collide on `InstrumentId`/token.
pub fn convert_instruments(
    rows: &[KiteInstrument],
    configured_exchanges: &[String],
    ts_init: UnixNanos,
) -> anyhow::Result<(Vec<InstrumentAny>, TokenMap)> {
    let mut instruments = Vec::new();
    let mut token_map = TokenMap::new();

    for row in rows {
        let Some(converted) = parse_kite_instrument(row, configured_exchanges, ts_init)? else {
            continue;
        };
        token_map.insert(
            converted.instrument_token,
            &converted.exchange,
            &converted.tradingsymbol,
            &converted.instrument,
            converted.lot_size,
        )?;
        instruments.push(converted.instrument);
    }
    Ok((instruments, token_map))
}

/// Fetches per-exchange CSV instruments from Kite and falls back once to the full master CSV
/// when `required_ids` contains in-scope instruments absent from the per-exchange responses.
///
/// # Errors
///
/// Returns an error if HTTP loading or instrument conversion fails.
pub async fn fetch_kite_instruments(
    kite: &KiteConnect,
    rate_limiters: &RateLimiters,
    configured_exchanges: &[String],
    required_ids: &HashSet<InstrumentId>,
    ts_init: UnixNanos,
) -> anyhow::Result<(Vec<InstrumentAny>, TokenMap)> {
    let mut rows = Vec::new();

    for exchange in configured_exchanges {
        rate_limiters.general.acquire().await;
        let exchange_rows = kite.instruments_by_exchange(exchange).await.map_err(|e| {
            anyhow::anyhow!(
                "Failed to fetch Kite instruments for {exchange}: {}",
                format_kite_error(&e)
            )
        })?;
        rows.extend(exchange_rows);
    }

    let (mut instruments, mut token_map) =
        convert_instruments(&rows, configured_exchanges, ts_init)?;

    let missing_required = required_ids
        .iter()
        .any(|id| token_map.token_for_instrument(id).is_none());

    if missing_required {
        rate_limiters.general.acquire().await;
        let all_rows = kite.instruments().await.map_err(|e| {
            anyhow::anyhow!(
                "Failed to fetch full Kite instruments CSV fallback: {}",
                format_kite_error(&e)
            )
        })?;

        for row in &all_rows {
            let Some(converted) = parse_kite_instrument(row, configured_exchanges, ts_init)? else {
                continue;
            };
            let id = converted.instrument.id();
            if token_map.token_for_instrument(&id).is_none() && required_ids.contains(&id) {
                token_map.insert(
                    converted.instrument_token,
                    &converted.exchange,
                    &converted.tradingsymbol,
                    &converted.instrument,
                    converted.lot_size,
                )?;
                instruments.push(converted.instrument);
            }
        }
    }

    Ok((instruments, token_map))
}

/// Instrument provider for Zerodha Kite Connect.
#[derive(Debug)]
pub struct KiteInstrumentProvider {
    store: InstrumentStore,
    token_map: TokenMap,
    exchanges: Vec<String>,
    rate_limiters: Arc<RateLimiters>,
    kite: Option<KiteConnect>,
}

impl KiteInstrumentProvider {
    /// Creates a new provider configured for `exchanges`.
    #[must_use]
    pub fn new(exchanges: Vec<String>, rate_limiters: Arc<RateLimiters>) -> Self {
        Self {
            store: InstrumentStore::new(),
            token_map: TokenMap::new(),
            exchanges,
            rate_limiters,
            kite: None,
        }
    }

    /// Attaches an authenticated [`KiteConnect`] client for `load_all`.
    pub fn set_client(&mut self, kite: KiteConnect) {
        self.kite = Some(kite);
    }

    /// Returns the populated [`TokenMap`].
    #[must_use]
    pub const fn token_map(&self) -> &TokenMap {
        &self.token_map
    }

    /// Loads instruments using `kite`, optionally falling back to full CSV for `required_ids`.
    ///
    /// # Errors
    ///
    /// Returns an error if fetching or parsing fails.
    pub async fn load_with_client(
        &mut self,
        kite: &KiteConnect,
        required_ids: &HashSet<InstrumentId>,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        let (instruments, token_map) = fetch_kite_instruments(
            kite,
            &self.rate_limiters,
            &self.exchanges,
            required_ids,
            ts_init,
        )
        .await?;
        self.store.clear();
        for instrument in &instruments {
            self.store.add(instrument.clone());
        }
        self.store.set_initialized();
        self.token_map = token_map;
        Ok(instruments)
    }
}

#[async_trait(?Send)]
impl InstrumentProvider for KiteInstrumentProvider {
    fn store(&self) -> &InstrumentStore {
        &self.store
    }

    fn store_mut(&mut self) -> &mut InstrumentStore {
        &mut self.store
    }

    async fn load_all(&mut self, _filters: Option<&HashMap<String, String>>) -> anyhow::Result<()> {
        let kite = self
            .kite
            .clone()
            .ok_or_else(|| anyhow::anyhow!("KiteInstrumentProvider has no connected client"))?;
        let ts_init = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        self.load_with_client(&kite, &HashSet::new(), ts_init)
            .await?;
        Ok(())
    }

    async fn load(
        &mut self,
        instrument_id: &InstrumentId,
        filters: Option<&HashMap<String, String>>,
    ) -> anyhow::Result<()> {
        if self.store.contains(instrument_id) {
            return Ok(());
        }
        let kite = self
            .kite
            .clone()
            .ok_or_else(|| anyhow::anyhow!("KiteInstrumentProvider has no connected client"))?;
        let ts_init = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        let mut required = HashSet::new();
        required.insert(*instrument_id);
        self.load_with_client(&kite, &required, ts_init).await?;

        if !self.store.contains(instrument_id) {
            let _ = filters;
            anyhow::bail!("Kite instrument not found: {instrument_id}");
        }
        Ok(())
    }
}
