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

//! Pure order validation and `kiteconnect::OrderParams` translation helpers.

use kiteconnect::{OrderParams, OrderType as KiteOrderType, Product, TransactionType, Validity};
use nautilus_common::messages::execution::ModifyOrder;
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce, TriggerType},
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};

use super::{
    convert::{decimal_to_wire_f64, lots_to_kite_units, make_tag},
    symbology::{is_derivative_exchange, parse_exchange, parse_product},
};

/// Selects the configured Kite product for an instrument's exchange.
///
/// # Errors
///
/// Returns an error if the configured product string cannot be parsed.
pub fn select_product_for_exchange(
    exchange: &str,
    equity_product: &str,
    derivative_product: &str,
) -> anyhow::Result<Product> {
    if is_derivative_exchange(exchange) {
        parse_product(derivative_product)
    } else {
        parse_product(equity_product)
    }
}

/// Validates a Nautilus order and builds regular-variety Kite [`OrderParams`].
///
/// Runs synchronously before `OrderSubmitted` so invalid orders are denied locally with zero
/// HTTP requests.
///
/// # Errors
///
/// Returns an error if the order cannot be sent to Kite `regular`.
pub fn build_place_order_params(
    order: &OrderAny,
    configured_exchanges: &[String],
    equity_product: &str,
    derivative_product: &str,
    lot_size: u64,
) -> anyhow::Result<OrderParams> {
    let instrument_id = order.instrument_id();
    let venue = instrument_id.venue.as_str();
    anyhow::ensure!(
        configured_exchanges.iter().any(|ex| ex == venue),
        "Order venue '{venue}' is not in configured Kite exchanges {configured_exchanges:?}"
    );
    let exchange = parse_exchange(venue)?;

    anyhow::ensure!(
        !order.is_post_only(),
        "PostOnly instruction is not supported on Kite Connect"
    );
    anyhow::ensure!(
        !order.is_reduce_only(),
        "ReduceOnly instruction is not supported on Kite Connect"
    );
    anyhow::ensure!(
        !order.is_quote_quantity(),
        "Quote-denominated order quantity is not supported on Kite Connect"
    );

    if let Some(trigger_type) = order.trigger_type()
        && !matches!(trigger_type, TriggerType::Default | TriggerType::LastPrice)
    {
        anyhow::bail!("TriggerType {trigger_type:?} is not supported on Kite Connect");
    }

    let order_type = match order.order_type() {
        OrderType::Market => KiteOrderType::Market,
        OrderType::Limit => KiteOrderType::Limit,
        OrderType::StopMarket => KiteOrderType::SlM,
        OrderType::StopLimit => KiteOrderType::Sl,
        other => anyhow::bail!("OrderType {other:?} is not supported on Kite Connect regular"),
    };

    let validity = match order.time_in_force() {
        TimeInForce::Day => Validity::Day,
        TimeInForce::Ioc => Validity::Ioc,
        other => anyhow::bail!("TimeInForce {other:?} is not supported on Kite Connect v1"),
    };

    let transaction_type = match order.order_side() {
        OrderSide::Buy => TransactionType::Buy,
        OrderSide::Sell => TransactionType::Sell,
    };

    let units = lots_to_kite_units(order.quantity(), lot_size)?;
    let product = select_product_for_exchange(venue, equity_product, derivative_product)?;
    let tag = make_tag(order.client_order_id());

    let mut params = OrderParams::new()
        .exchange(exchange)
        .tradingsymbol(instrument_id.symbol.as_str())
        .validity(validity)
        .product(product)
        .order_type(order_type)
        .transaction_type(transaction_type)
        .quantity(units)
        .autoslice(false)
        .tag(tag);

    match order_type {
        KiteOrderType::Market => {}
        KiteOrderType::Limit => {
            let price = order
                .price()
                .ok_or_else(|| anyhow::anyhow!("LIMIT order requires a price"))?;
            params = params.price(price_to_wire_f64(price)?);
        }
        KiteOrderType::SlM => {
            let trigger_price = order
                .trigger_price()
                .ok_or_else(|| anyhow::anyhow!("SL-M order requires a trigger_price"))?;
            params = params.trigger_price(price_to_wire_f64(trigger_price)?);
        }
        KiteOrderType::Sl => {
            let price = order
                .price()
                .ok_or_else(|| anyhow::anyhow!("SL order requires a price"))?;
            let trigger_price = order
                .trigger_price()
                .ok_or_else(|| anyhow::anyhow!("SL order requires a trigger_price"))?;
            params = params
                .price(price_to_wire_f64(price)?)
                .trigger_price(price_to_wire_f64(trigger_price)?);
        }
        _ => anyhow::bail!("Unsupported Kite order type"),
    }

    Ok(params)
}

/// Validates a modify command and builds regular-variety Kite [`OrderParams`].
///
/// # Errors
///
/// Returns an error if no modifiable field is set or if quantity/price conversion fails.
pub fn build_modify_order_params(cmd: &ModifyOrder, lot_size: u64) -> anyhow::Result<OrderParams> {
    anyhow::ensure!(
        cmd.quantity.is_some() || cmd.price.is_some() || cmd.trigger_price.is_some(),
        "ModifyOrder for {} has no quantity, price, or trigger_price changes",
        cmd.client_order_id
    );

    let mut params = OrderParams::new();
    if let Some(quantity) = cmd.quantity {
        params = params.quantity(lots_to_kite_units(quantity, lot_size)?);
    }

    if let Some(price) = cmd.price {
        params = params.price(price_to_wire_f64(price)?);
    }

    if let Some(trigger_price) = cmd.trigger_price {
        params = params.trigger_price(price_to_wire_f64(trigger_price)?);
    }
    Ok(params)
}

/// Validates a positive Nautilus [`Quantity`] conversion for tests or pre-checks.
///
/// # Errors
///
/// Returns an error if the quantity is non-positive, fractional, or overflows.
pub fn validate_modify_quantity(quantity: Quantity, lot_size: u64) -> anyhow::Result<i64> {
    lots_to_kite_units(quantity, lot_size)
}

fn price_to_wire_f64(price: Price) -> anyhow::Result<f64> {
    let dec = price.as_decimal();
    anyhow::ensure!(
        dec > rust_decimal::Decimal::ZERO,
        "Price must be positive, received {dec}"
    );
    decimal_to_wire_f64(dec)
}

#[cfg(test)]
mod tests {
    use kiteconnect::Exchange;
    use nautilus_model::{
        identifiers::{ClientOrderId, InstrumentId},
        orders::builder::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    fn default_exchanges() -> Vec<String> {
        vec!["NSE", "BSE", "NFO", "BFO"]
            .into_iter()
            .map(String::from)
            .collect()
    }

    #[rstest]
    fn test_market_equity_order_maps_cnc_and_disables_autoslice() {
        let order = OrderTestBuilder::new(OrderType::Market)
            .client_order_id(ClientOrderId::from("O-001"))
            .instrument_id(InstrumentId::from("INFY.NSE"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(10))
            .time_in_force(TimeInForce::Day)
            .build();
        let params =
            build_place_order_params(&order, &default_exchanges(), "CNC", "NRML", 1).unwrap();
        assert_eq!(params.exchange, Some(Exchange::Nse));
        assert_eq!(params.tradingsymbol.as_deref(), Some("INFY"));
        assert_eq!(params.product, Some(Product::Cnc));
        assert_eq!(params.order_type, Some(KiteOrderType::Market));
        assert_eq!(params.transaction_type, Some(TransactionType::Buy));
        assert_eq!(params.validity, Some(Validity::Day));
        assert_eq!(params.quantity, Some(10));
        assert_eq!(params.price, None);
        assert_eq!(params.trigger_price, None);
        assert_eq!(params.autoslice, Some(false));
        assert_eq!(params.tag.as_deref().map(str::len), Some(20));
    }

    #[rstest]
    fn test_limit_stop_and_stop_limit_derivative_orders_multiply_lot_size() {
        let limit = OrderTestBuilder::new(OrderType::Limit)
            .client_order_id(ClientOrderId::from("O-002"))
            .instrument_id(InstrumentId::from("NIFTY26JANFUT.NFO"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from(2))
            .price(Price::from("24500.50"))
            .time_in_force(TimeInForce::Ioc)
            .build();
        let params =
            build_place_order_params(&limit, &default_exchanges(), "CNC", "NRML", 65).unwrap();
        assert_eq!(params.exchange, Some(Exchange::Nfo));
        assert_eq!(params.product, Some(Product::Nrml));
        assert_eq!(params.order_type, Some(KiteOrderType::Limit));
        assert_eq!(params.validity, Some(Validity::Ioc));
        assert_eq!(params.quantity, Some(130));
        assert_eq!(params.price, Some(24_500.5));

        let stop_mkt = OrderTestBuilder::new(OrderType::StopMarket)
            .client_order_id(ClientOrderId::from("O-003"))
            .instrument_id(InstrumentId::from("INFY.NSE"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from(1))
            .trigger_price(Price::from("1400.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        let params =
            build_place_order_params(&stop_mkt, &default_exchanges(), "CNC", "NRML", 1).unwrap();
        assert_eq!(params.order_type, Some(KiteOrderType::SlM));
        assert_eq!(params.trigger_price, Some(1_400.0));
        assert_eq!(params.price, None);

        let stop_lim = OrderTestBuilder::new(OrderType::StopLimit)
            .client_order_id(ClientOrderId::from("O-004"))
            .instrument_id(InstrumentId::from("INFY.NSE"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(3))
            .price(Price::from("1505.00"))
            .trigger_price(Price::from("1500.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        let params =
            build_place_order_params(&stop_lim, &default_exchanges(), "CNC", "NRML", 1).unwrap();
        assert_eq!(params.order_type, Some(KiteOrderType::Sl));
        assert_eq!(params.price, Some(1_505.0));
        assert_eq!(params.trigger_price, Some(1_500.0));
    }

    #[rstest]
    fn test_rejects_unsupported_instructions_and_fractional_quantities() {
        let post_only = OrderTestBuilder::new(OrderType::Limit)
            .client_order_id(ClientOrderId::from("O-PO"))
            .instrument_id(InstrumentId::from("INFY.NSE"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .price(Price::from("1500.00"))
            .post_only(true)
            .time_in_force(TimeInForce::Day)
            .build();
        assert!(
            build_place_order_params(&post_only, &default_exchanges(), "CNC", "NRML", 1).is_err()
        );

        let gtc = OrderTestBuilder::new(OrderType::Limit)
            .client_order_id(ClientOrderId::from("O-GTC"))
            .instrument_id(InstrumentId::from("INFY.NSE"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .price(Price::from("1500.00"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        assert!(build_place_order_params(&gtc, &default_exchanges(), "CNC", "NRML", 1).is_err());

        let reduce_only = OrderTestBuilder::new(OrderType::Market)
            .client_order_id(ClientOrderId::from("O-RO"))
            .instrument_id(InstrumentId::from("INFY.NSE"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from(1))
            .reduce_only(true)
            .time_in_force(TimeInForce::Day)
            .build();
        assert!(
            build_place_order_params(&reduce_only, &default_exchanges(), "CNC", "NRML", 1).is_err()
        );

        let fractional = OrderTestBuilder::new(OrderType::Market)
            .client_order_id(ClientOrderId::from("O-FRAC"))
            .instrument_id(InstrumentId::from("NIFTY26JANFUT.NFO"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.5"))
            .time_in_force(TimeInForce::Day)
            .build();
        assert!(
            build_place_order_params(&fractional, &default_exchanges(), "CNC", "NRML", 65).is_err()
        );

        let unconfigured = OrderTestBuilder::new(OrderType::Market)
            .client_order_id(ClientOrderId::from("O-EX"))
            .instrument_id(InstrumentId::from("GOLD.MCX"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .time_in_force(TimeInForce::Day)
            .build();
        assert!(
            build_place_order_params(&unconfigured, &default_exchanges(), "CNC", "NRML", 1)
                .is_err()
        );
    }
}
