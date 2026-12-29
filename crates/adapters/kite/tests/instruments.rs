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

mod common;

use std::{collections::HashSet, sync::Arc};

use axum::{Router, extract::Path, http::StatusCode, routing::get};
use kiteconnect::{AccessToken, KiteConnect};
use nautilus_core::UnixNanos;
use nautilus_kite::common::{
    instruments::{convert_instruments, fetch_kite_instruments},
    rate::RateLimiters,
};
use nautilus_model::{
    enums::OptionKind,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use rstest::rstest;
use tokio::net::TcpListener;

async fn start_csv_server() -> String {
    let app = Router::new()
        .route(
            "/instruments",
            get(|| async {
                let extra = "instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange\n\
                             999999,3906,RECENTEXP,RECENTEXP,50.0,2026-01-01,0,0.05,50,FUT,NFO-FUT,NFO\n";
                (StatusCode::OK, extra)
            }),
        )
        .route(
            "/instruments/{exchange}",
            get(|Path(exchange): Path<String>| async move {
                let body = match exchange.as_str() {
                    "NSE" => common::NSE_CSV,
                    "NFO" => common::NFO_CSV,
                    "BSE" => common::BSE_CSV,
                    "BFO" => common::BFO_CSV,
                    _ => return (StatusCode::NOT_FOUND, ""),
                };
                (StatusCode::OK, body)
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn test_fetch_kite_instruments_maps_eq_fut_opt_and_skips_indices() {
    let base_url = start_csv_server().await;
    let kite = KiteConnect::builder("test-key")
        .access_token(AccessToken::new("test-token").unwrap())
        .base_url(&base_url)
        .build()
        .unwrap();
    let exchanges = vec!["NSE", "BSE", "NFO", "BFO"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let limiters = Arc::new(RateLimiters::new());

    let (instruments, token_map) = fetch_kite_instruments(
        &kite,
        &limiters,
        &exchanges,
        &HashSet::new(),
        UnixNanos::from(1_000),
    )
    .await
    .unwrap();

    // 1 NSE EQ (index skipped), 1 BSE EQ, 3 NFO (FUT+CE+PE), 1 BFO FUT.
    assert_eq!(instruments.len(), 6);
    assert!(token_map.instrument_id_for_token(256_265).is_none());

    let infy_id = InstrumentId::from("INFY.NSE");
    assert_eq!(token_map.token_for_instrument(&infy_id), Some(408_065));
    assert_eq!(token_map.lot_size_for_instrument(&infy_id), Some(1));
    let infy = instruments.iter().find(|i| i.id() == infy_id).unwrap();
    assert!(matches!(infy, InstrumentAny::Equity(_)));
    assert_eq!(infy.quote_currency(), Currency::INR());
    assert_eq!(infy.price_precision(), 2);
    assert_eq!(infy.price_increment(), Price::from("0.05"));

    let fut_id = InstrumentId::from("NIFTY26JANFUT.NFO");
    let fut = instruments.iter().find(|i| i.id() == fut_id).unwrap();
    let InstrumentAny::FuturesContract(fut_c) = fut else {
        panic!("expected FuturesContract");
    };
    assert_eq!(fut_c.multiplier, Quantity::from(65));
    assert_eq!(fut_c.lot_size, Quantity::from(65));
    assert_eq!(fut_c.size_precision, 0);
    assert_eq!(fut_c.size_increment, Quantity::from(1));
    // 2026-01-29 15:30:00 IST == 2026-01-29 10:00:00 UTC.
    let expected_exp = chrono::DateTime::parse_from_rfc3339("2026-01-29T10:00:00Z")
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap() as u64;
    assert_eq!(fut_c.expiration_ns, UnixNanos::from(expected_exp));

    let ce_id = InstrumentId::from("NIFTY26JAN24500CE.NFO");
    let ce = instruments.iter().find(|i| i.id() == ce_id).unwrap();
    let InstrumentAny::OptionContract(ce_c) = ce else {
        panic!("expected OptionContract");
    };
    assert_eq!(ce_c.option_kind, OptionKind::Call);
    assert_eq!(ce_c.strike_price, Price::from("24500.00"));
    assert_eq!(ce_c.multiplier, Quantity::from(65));

    let pe_id = InstrumentId::from("NIFTY26JAN24500PE.NFO");
    let pe = instruments.iter().find(|i| i.id() == pe_id).unwrap();
    let InstrumentAny::OptionContract(pe_c) = pe else {
        panic!("expected OptionContract");
    };
    assert_eq!(pe_c.option_kind, OptionKind::Put);
}

#[tokio::test]
async fn test_fetch_kite_instruments_falls_back_to_full_csv_for_missing_required() {
    let base_url = start_csv_server().await;
    let kite = KiteConnect::builder("test-key")
        .access_token(AccessToken::new("test-token").unwrap())
        .base_url(&base_url)
        .build()
        .unwrap();
    let exchanges = vec!["NSE".to_string(), "NFO".to_string()];
    let limiters = Arc::new(RateLimiters::new());
    let mut required = HashSet::new();
    let missing_id = InstrumentId::from("RECENTEXP.NFO");
    required.insert(missing_id);

    let (_instruments, token_map) = fetch_kite_instruments(
        &kite,
        &limiters,
        &exchanges,
        &required,
        UnixNanos::from(1_000),
    )
    .await
    .unwrap();
    assert_eq!(token_map.token_for_instrument(&missing_id), Some(999_999));
    assert_eq!(token_map.lot_size_for_instrument(&missing_id), Some(50));
}

#[rstest]
fn test_convert_instruments_rejects_duplicate_instrument_id() {
    let dup_csv = "instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange\n\
                   100,1,INFY,INFOSYS,1500.0,,0,0.05,1,EQ,NSE,NSE\n\
                   101,2,INFY,INFOSYS,1500.0,,0,0.05,1,EQ,NSE,NSE\n";
    let rows: Vec<kiteconnect::Instrument> = csv_rows(dup_csv);
    let exchanges = vec!["NSE".to_string()];
    assert!(convert_instruments(&rows, &exchanges, UnixNanos::from(1)).is_err());
}

fn csv_rows(body: &str) -> Vec<kiteconnect::Instrument> {
    let body = body.to_owned();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let app = Router::new().route(
            "/instruments/NSE",
            get(move || async move { (StatusCode::OK, body) }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        KiteConnect::builder("k")
            .base_url(format!("http://{addr}"))
            .build()
            .unwrap()
            .instruments_by_exchange("NSE")
            .await
            .unwrap()
    })
}
