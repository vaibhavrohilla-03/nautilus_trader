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

//! Pure exchange, symbol, and instrument-token mapping helpers for Kite.

use std::collections::HashMap;

use kiteconnect::{Exchange, OrderType, Product, TransactionType, Validity, Variety};
use nautilus_model::{
    data::BarSpecification,
    enums::{BarAggregation, OptionKind},
    identifiers::{InstrumentId, Symbol, Venue},
    instruments::{Instrument, InstrumentAny},
};

use super::consts::{DEFAULT_EXCHANGES, SUPPORTED_INSTRUMENT_TYPES};

/// Returns `true` if `exchange` is one of the v1 supported Indian exchanges.
#[must_use]
pub fn is_supported_exchange(exchange: &str) -> bool {
    DEFAULT_EXCHANGES.contains(&exchange)
}

/// Returns `true` if `instrument_type` is one of the v1 supported instrument types.
#[must_use]
pub fn is_supported_instrument_type(instrument_type: &str) -> bool {
    SUPPORTED_INSTRUMENT_TYPES.contains(&instrument_type)
}

/// Parses a configured exchange string into a typed `kiteconnect::Exchange`.
///
/// # Errors
///
/// Returns an error if the exchange is outside the supported v1 set (`NSE`, `BSE`, `NFO`, `BFO`).
pub fn parse_exchange(exchange: &str) -> anyhow::Result<Exchange> {
    match exchange {
        "NSE" => Ok(Exchange::Nse),
        "BSE" => Ok(Exchange::Bse),
        "NFO" => Ok(Exchange::Nfo),
        "BFO" => Ok(Exchange::Bfo),
        other => anyhow::bail!(
            "Unsupported Kite exchange '{other}'; expected one of {DEFAULT_EXCHANGES:?}"
        ),
    }
}

/// Parses a Kite product string into a typed `kiteconnect::Product`.
///
/// # Errors
///
/// Returns an error if the string does not match a known Kite product code.
pub fn parse_product(product: &str) -> anyhow::Result<Product> {
    match product {
        "CNC" => Ok(Product::Cnc),
        "NRML" => Ok(Product::Nrml),
        "MIS" => Ok(Product::Mis),
        "MTF" => Ok(Product::Mtf),
        "BO" => Ok(Product::Bo),
        "CO" => Ok(Product::Co),
        other => anyhow::bail!("Unsupported Kite product '{other}'"),
    }
}

/// Parses a Kite order type string into a typed `kiteconnect::OrderType`.
///
/// # Errors
///
/// Returns an error if the string is not a recognized Kite order type.
pub fn parse_kite_order_type(order_type: &str) -> anyhow::Result<OrderType> {
    match order_type {
        "MARKET" => Ok(OrderType::Market),
        "LIMIT" => Ok(OrderType::Limit),
        "SL" => Ok(OrderType::Sl),
        "SL-M" => Ok(OrderType::SlM),
        other => anyhow::bail!("Unsupported Kite order_type '{other}'"),
    }
}

/// Parses a Kite transaction type string into a typed `kiteconnect::TransactionType`.
///
/// # Errors
///
/// Returns an error if the string is neither `"BUY"` nor `"SELL"`.
pub fn parse_transaction_type(side: &str) -> anyhow::Result<TransactionType> {
    match side {
        "BUY" => Ok(TransactionType::Buy),
        "SELL" => Ok(TransactionType::Sell),
        other => anyhow::bail!("Unsupported Kite transaction_type '{other}'"),
    }
}

/// Parses a Kite validity string into a typed `kiteconnect::Validity`.
///
/// # Errors
///
/// Returns an error if the string is not a recognized Kite validity.
pub fn parse_kite_validity(validity: &str) -> anyhow::Result<Validity> {
    match validity {
        "DAY" => Ok(Validity::Day),
        "IOC" => Ok(Validity::Ioc),
        "TTL" => Ok(Validity::Ttl),
        other => anyhow::bail!("Unsupported Kite validity '{other}'"),
    }
}

/// Parses a Kite order variety string into a typed `kiteconnect::Variety`.
///
/// # Errors
///
/// Returns an error if the string is not a recognized Kite variety.
pub fn parse_variety(variety: &str) -> anyhow::Result<Variety> {
    match variety {
        "regular" => Ok(Variety::Regular),
        "amo" => Ok(Variety::Amo),
        "bo" => Ok(Variety::Bo),
        "co" => Ok(Variety::Co),
        "iceberg" => Ok(Variety::Iceberg),
        "auction" => Ok(Variety::Auction),
        other => anyhow::bail!("Unsupported Kite variety '{other}'"),
    }
}

/// Returns `true` if the exchange hosts equity derivatives (`NFO`, `BFO`).
#[must_use]
pub fn is_derivative_exchange(exchange: &str) -> bool {
    matches!(exchange, "NFO" | "BFO")
}

/// Parses a Kite option instrument type (`CE` or `PE`) into a Nautilus [`OptionKind`].
///
/// # Errors
///
/// Returns an error if `instrument_type` is neither `"CE"` nor `"PE"`.
pub fn parse_option_kind(instrument_type: &str) -> anyhow::Result<OptionKind> {
    match instrument_type {
        "CE" => Ok(OptionKind::Call),
        "PE" => Ok(OptionKind::Put),
        other => anyhow::bail!("Unsupported Kite option type '{other}'"),
    }
}

/// Builds a Nautilus [`InstrumentId`] from a Kite exchange and trading symbol verbatim.
#[must_use]
pub fn instrument_id_from_kite(exchange: &str, tradingsymbol: &str) -> InstrumentId {
    InstrumentId::new(Symbol::from(tradingsymbol), Venue::from(exchange))
}

/// Maps a Nautilus [`BarSpecification`] to a Kite historical interval string and max chunk days.
///
/// # Errors
///
/// Returns an error if `spec` is not supported natively by Kite historical candles.
pub fn bar_spec_to_kite_interval(spec: &BarSpecification) -> anyhow::Result<(&'static str, i64)> {
    match (spec.aggregation, spec.step.get()) {
        (BarAggregation::Minute, 1) => Ok(("minute", 60)),
        (BarAggregation::Minute, 3) => Ok(("3minute", 100)),
        (BarAggregation::Minute, 5) => Ok(("5minute", 100)),
        (BarAggregation::Minute, 10) => Ok(("10minute", 100)),
        (BarAggregation::Minute, 15) => Ok(("15minute", 200)),
        (BarAggregation::Minute, 30) => Ok(("30minute", 200)),
        (BarAggregation::Hour, 1) => Ok(("60minute", 400)),
        (BarAggregation::Day, 1) => Ok(("day", 2_000)),
        (agg, step) => {
            anyhow::bail!("Unsupported Kite historical bar specification: {step}-{agg:?}")
        }
    }
}

/// Bidirectional lookup tables between Kite instrument identifiers and Nautilus [`InstrumentId`].
#[derive(Debug, Clone, Default)]
pub struct TokenMap {
    token_to_id: HashMap<u32, InstrumentId>,
    id_to_token: HashMap<InstrumentId, u32>,
    symbol_to_token: HashMap<(String, String), u32>,
    id_to_lot_size: HashMap<InstrumentId, u64>,
    id_to_price_precision: HashMap<InstrumentId, u8>,
}

impl TokenMap {
    /// Creates an empty [`TokenMap`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts an instrument mapping, rejecting duplicate [`InstrumentId`] or token collisions.
    ///
    /// # Errors
    ///
    /// Returns an error if two distinct rows map to the same [`InstrumentId`] or token.
    pub fn insert(
        &mut self,
        token: u32,
        exchange: &str,
        tradingsymbol: &str,
        instrument: &InstrumentAny,
        lot_size: u64,
    ) -> anyhow::Result<()> {
        let id = instrument.id();
        if let Some(existing_token) = self.id_to_token.get(&id)
            && *existing_token != token
        {
            anyhow::bail!(
                "Duplicate Kite InstrumentId {id} for tokens {existing_token} and {token}"
            );
        }

        if let Some(existing_id) = self.token_to_id.get(&token)
            && *existing_id != id
        {
            anyhow::bail!(
                "Duplicate Kite instrument_token {token} for instruments {existing_id} and {id}"
            );
        }

        self.token_to_id.insert(token, id);
        self.id_to_token.insert(id, token);
        self.symbol_to_token
            .insert((exchange.to_owned(), tradingsymbol.to_owned()), token);
        self.id_to_lot_size.insert(id, lot_size);
        self.id_to_price_precision
            .insert(id, instrument.price_precision());
        Ok(())
    }

    /// Clears all entries.
    pub fn clear(&mut self) {
        self.token_to_id.clear();
        self.id_to_token.clear();
        self.symbol_to_token.clear();
        self.id_to_lot_size.clear();
        self.id_to_price_precision.clear();
    }

    /// Resolves an [`InstrumentId`] by Kite `instrument_token`.
    #[must_use]
    pub fn instrument_id_for_token(&self, token: u32) -> Option<InstrumentId> {
        self.token_to_id.get(&token).copied()
    }

    /// Resolves a Kite `instrument_token` by Nautilus [`InstrumentId`].
    #[must_use]
    pub fn token_for_instrument(&self, id: &InstrumentId) -> Option<u32> {
        self.id_to_token.get(id).copied()
    }

    /// Resolves an [`InstrumentId`] using `instrument_token` first, then `(exchange, tradingsymbol)`.
    #[must_use]
    pub fn resolve_order_instrument(
        &self,
        token: u32,
        exchange: &str,
        tradingsymbol: &str,
    ) -> Option<InstrumentId> {
        self.token_to_id.get(&token).copied().or_else(|| {
            let fallback_token = self
                .symbol_to_token
                .get(&(exchange.to_owned(), tradingsymbol.to_owned()))?;
            self.token_to_id.get(fallback_token).copied()
        })
    }

    /// Resolves the exact lot size (units per Nautilus contract/share) for an instrument.
    #[must_use]
    pub fn lot_size_for_instrument(&self, id: &InstrumentId) -> Option<u64> {
        self.id_to_lot_size.get(id).copied()
    }

    /// Resolves the instrument price precision for formatting ticks and bars.
    #[must_use]
    pub fn price_precision_for_instrument(&self, id: &InstrumentId) -> Option<u8> {
        self.id_to_price_precision.get(id).copied()
    }

    /// Returns the number of tracked instruments.
    #[must_use]
    pub fn len(&self) -> usize {
        self.token_to_id.len()
    }

    /// Returns `true` if no instruments are tracked.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.token_to_id.is_empty()
    }
}
