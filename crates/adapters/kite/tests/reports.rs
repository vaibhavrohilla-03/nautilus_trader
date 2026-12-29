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

use std::{
    cell::RefCell,
    rc::Rc,
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    messages::{
        ExecutionEvent,
        execution::{GenerateFillReportsBuilder, GeneratePositionStatusReportsBuilder},
    },
};
use nautilus_core::{UnixNanos, string::secret::SecretString};
use nautilus_kite::{
    common::{
        consts::KITE_VENUE,
        convert::{ist_naive_to_unix_nanos, unix_nanos_to_ist_naive},
        rate::RateLimiters,
        session::ResolvedCredentials,
    },
    config::KiteExecutionClientConfig,
    execution::KiteExecutionClient,
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, LiquiditySide, OmsType, PositionSide},
    identifiers::{AccountId, ClientId, InstrumentId, Symbol, TraderId, Venue},
    instruments::{Equity, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};

#[derive(Clone, Default)]
struct ReportMockState {
    orders: Arc<Mutex<Vec<Value>>>,
    trades: Arc<Mutex<Vec<Value>>>,
    positions: Arc<Mutex<Vec<Value>>>,
    charges_mode: Arc<Mutex<ChargesMode>>,
    margins_fail: Arc<Mutex<bool>>,
}

#[derive(Clone, Default)]
enum ChargesMode {
    #[default]
    PrefixExact,
    LengthMismatch,
    ServerError500,
}

async fn start_report_server(state: ReportMockState) -> String {
    let app = Router::new()
        .route(
            "/user/profile",
            get(|| async { (StatusCode::OK, common::PROFILE_JSON) }),
        )
        .route(
            "/user/margins",
            get(|State(st): State<ReportMockState>| async move {
                if *st.margins_fail.lock().unwrap() {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"status":"error","message":"margins down","error_type":"GeneralException"}"#,
                    )
                } else {
                    (StatusCode::OK, common::MARGINS_JSON)
                }
            }),
        )
        .route(
            "/instruments/{exchange}",
            get(|Path(exchange): Path<String>| async move {
                let body = match exchange.as_str() {
                    "NSE" => common::NSE_CSV,
                    "NFO" => common::NFO_CSV,
                    _ => return (StatusCode::NOT_FOUND, ""),
                };
                (StatusCode::OK, body)
            }),
        )
        .route(
            "/orders",
            get(|State(st): State<ReportMockState>| async move {
                let orders = st.orders.lock().unwrap().clone();
                (StatusCode::OK, json!({ "status": "success", "data": orders }).to_string())
            }),
        )
        .route(
            "/trades",
            get(|State(st): State<ReportMockState>| async move {
                let trades = st.trades.lock().unwrap().clone();
                (StatusCode::OK, json!({ "status": "success", "data": trades }).to_string())
            }),
        )
        .route(
            "/portfolio/positions",
            get(|State(st): State<ReportMockState>| async move {
                let net = st.positions.lock().unwrap().clone();
                (
                    StatusCode::OK,
                    json!({ "status": "success", "data": { "net": net, "day": [] } }).to_string(),
                )
            }),
        )
        .route(
            "/charges/orders",
            post(|State(st): State<ReportMockState>, Json(items): Json<Vec<Value>>| async move {
                let mode = st.charges_mode.lock().unwrap().clone();
                match mode {
                    ChargesMode::ServerError500 => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"status":"error","message":"charges down","error_type":"GeneralException"}"#.to_string(),
                    ),
                    ChargesMode::LengthMismatch => (
                        StatusCode::OK,
                        json!({ "status": "success", "data": [] }).to_string(),
                    ),
                    ChargesMode::PrefixExact => {
                        let totals = [23.60, 27.14, 30.682_696_8];
                        let data: Vec<Value> = items
                            .into_iter()
                            .enumerate()
                            .map(|(idx, item)| {
                                let t = totals.get(idx).copied().unwrap_or(30.682_696_8);
                                json!({
                                    "exchange": item["exchange"],
                                    "tradingsymbol": item["tradingsymbol"],
                                    "transaction_type": item["transaction_type"],
                                    "variety": item["variety"],
                                    "product": item["product"],
                                    "order_type": item["order_type"],
                                    "quantity": item["quantity"],
                                    "price": item["average_price"],
                                    "charges": {
                                        "transaction_tax": 0.0,
                                        "transaction_tax_type": "stt",
                                        "exchange_turnover_charge": 0.0,
                                        "sebi_turnover_charge": 0.0,
                                        "brokerage": t,
                                        "stamp_duty": 0.0,
                                        "gst": { "igst": 0.0, "cgst": 0.0, "sgst": 0.0, "total": 0.0 },
                                        "total": t
                                    }
                                })
                            })
                            .collect();
                        (
                            StatusCode::OK,
                            json!({ "status": "success", "data": data }).to_string(),
                        )
                    }
                }
            }),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn setup_client(
    http_url: &str,
    ws_url: &str,
) -> (KiteExecutionClient, mpsc::UnboundedReceiver<ExecutionEvent>) {
    let config = KiteExecutionClientConfig::builder()
        .api_key(SecretString::from("test-key"))
        .access_token(SecretString::from("test-token"))
        .base_url_http(http_url.to_string())
        .base_url_ws(ws_url.to_string())
        .exchanges(vec!["NSE".to_string(), "NFO".to_string()])
        .build();
    let creds = ResolvedCredentials::resolve(
        config.api_key.as_ref(),
        config.access_token.as_ref(),
        None,
        None,
        config.base_url_http.as_deref(),
        config.base_url_ws.as_deref(),
        None,
    )
    .unwrap();
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from("KITE"),
        *KITE_VENUE,
        OmsType::Netting,
        AccountId::from("KITE-AB1234"),
        AccountType::Margin,
        Some(Currency::INR()),
        cache.clone(),
    );
    let mut client = KiteExecutionClient::new(
        core,
        config,
        creds,
        Arc::new(RateLimiters::new()),
        cache.into(),
    );
    let (tx, rx) = mpsc::unbounded_channel();
    client.set_sender(tx);
    (client, rx)
}

#[tokio::test]
async fn test_telescoping_commissions_fail_closed_positions_account_and_mass_status() {
    let st = ReportMockState::default();
    *st.orders.lock().unwrap() = vec![common::make_order_json(
        "ORD-3LEG", "NSE", "INFY", 408_065, "COMPLETE", "BUY", "LIMIT", "CNC", 30, 30, 1500.0, 0.0,
        1500.0, None, None,
    )];
    *st.trades.lock().unwrap() = vec![
        common::make_trade_json(
            "T-1",
            "ORD-3LEG",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            10,
            1499.0,
            "2026-01-15 09:15:01",
        ),
        common::make_trade_json(
            "T-2",
            "ORD-3LEG",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            10,
            1500.0,
            "2026-01-15 09:15:02",
        ),
        common::make_trade_json(
            "T-3",
            "ORD-3LEG",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            10,
            1501.0,
            "2026-01-15 09:15:03",
        ),
    ];
    *st.positions.lock().unwrap() = vec![
        json!({
            "tradingsymbol": "INFY", "exchange": "NSE", "instrument_token": 408_065,
            "product": "CNC", "quantity": 30, "overnight_quantity": 0, "multiplier": 1.0,
            "average_price": 1500.0, "close_price": 1490.0, "last_price": 1505.0,
            "value": 45000.0, "pnl": 150.0, "m2m": 150.0, "unrealised": 150.0, "realised": 0.0,
            "buy_quantity": 30, "buy_price": 1500.0, "buy_value": 45000.0, "buy_m2m": 150.0,
            "sell_quantity": 0, "sell_price": 0.0, "sell_value": 0.0, "sell_m2m": 0.0,
            "day_buy_quantity": 30, "day_buy_price": 1500.0, "day_buy_value": 45000.0,
            "day_sell_quantity": 0, "day_sell_price": 0.0, "day_sell_value": 0.0
        }),
        json!({
            "tradingsymbol": "NIFTY26JANFUT", "exchange": "NFO", "instrument_token": 12_345_678,
            "product": "NRML", "quantity": -130, "overnight_quantity": 0, "multiplier": 65.0,
            "average_price": 24500.0, "close_price": 24500.0, "last_price": 24450.0,
            "value": -3_185_000.0, "pnl": 6500.0, "m2m": 6500.0, "unrealised": 6500.0, "realised": 0.0,
            "buy_quantity": 0, "buy_price": 0.0, "buy_value": 0.0, "buy_m2m": 0.0,
            "sell_quantity": 130, "sell_price": 24500.0, "sell_value": 3_185_000.0, "sell_m2m": 6500.0,
            "day_buy_quantity": 0, "day_buy_price": 0.0, "day_buy_value": 0.0,
            "day_sell_quantity": 130, "day_sell_price": 24500.0, "day_sell_value": 3_185_000.0
        }),
        // MCX is not in configured exchanges and must be filtered out.
        json!({
            "tradingsymbol": "GOLD", "exchange": "MCX", "instrument_token": 555,
            "product": "NRML", "quantity": 1, "overnight_quantity": 0, "multiplier": 1.0,
            "average_price": 70000.0, "close_price": 70000.0, "last_price": 70000.0,
            "value": 70000.0, "pnl": 0.0, "m2m": 0.0, "unrealised": 0.0, "realised": 0.0,
            "buy_quantity": 1, "buy_price": 70000.0, "buy_value": 70000.0, "buy_m2m": 0.0,
            "sell_quantity": 0, "sell_price": 0.0, "sell_value": 0.0, "sell_m2m": 0.0,
            "day_buy_quantity": 1, "day_buy_price": 70000.0, "day_buy_value": 70000.0,
            "day_sell_quantity": 0, "day_sell_price": 0.0, "day_sell_value": 0.0
        }),
    ];

    let http_url = start_report_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, mut rx) = setup_client(&http_url, &ws.url);

    client.connect().await.unwrap();
    assert!(client.requires_authoritative_fills());
    assert!(client.retain_unresolved_submissions());
    assert!(!client.provides_bulk_position_coverage(InstrumentId::from("INFY.NSE")));
    assert!(client.handles_order_venue(Venue::from("NSE")));
    assert!(client.handles_order_venue(Venue::from("NFO")));
    assert!(!client.handles_order_venue(Venue::from("MCX")));
    assert_eq!(client.account_id().as_str(), "KITE-AB1234");

    // Verify exact INR AccountState from margins.json.
    let ExecutionEvent::Account(acct) = rx.recv().await.unwrap() else {
        panic!("expected AccountState");
    };
    assert_eq!(acct.balances.len(), 1);
    assert_eq!(acct.balances[0].free.as_decimal(), dec!(99725.05));
    assert_eq!(acct.balances[0].locked.as_decimal(), dec!(145706.55));
    assert_eq!(acct.balances[0].total.as_decimal(), dec!(245431.6));

    // Verify generate_mass_status + telescoping exactness (including sub-paise leg 3).
    let mass = client.generate_mass_status(None).await.unwrap().unwrap();
    assert_eq!(mass.venue, Venue::from("KITE"));
    assert_eq!(mass.lookback_start(), None);
    assert!(!mass.reports_complete());
    assert_eq!(mass.order_reports().len(), 1);
    assert_eq!(
        mass.order_reports()
            .values()
            .next()
            .unwrap()
            .instrument_id
            .venue,
        Venue::from("NSE")
    );
    let fill_map = mass.fill_reports();
    let fills: Vec<_> = fill_map.values().flatten().collect();
    assert_eq!(fills.len(), 3);
    assert_eq!(fills[0].commission.as_decimal(), dec!(23.6));
    assert_eq!(
        (fills[0].commission + fills[1].commission).as_decimal(),
        dec!(27.14)
    );
    assert_eq!(
        (fills[0].commission + fills[1].commission + fills[2].commission).as_decimal(),
        dec!(30.6826968)
    );

    // Verify lookback window metadata against today's IST session start.
    let short_mass = client.generate_mass_status(Some(1)).await.unwrap().unwrap();
    let short_start = short_mass
        .lookback_start()
        .expect("lookback_start should be set");
    let today_ist_start = ist_naive_to_unix_nanos(
        unix_nanos_to_ist_naive(short_mass.ts_init)
            .unwrap()
            .date()
            .and_hms_opt(0, 0, 0)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        short_mass.reports_complete(),
        short_start >= today_ist_start
    );

    let week_mass = client
        .generate_mass_status(Some(10_080))
        .await
        .unwrap()
        .unwrap();
    assert!(week_mass.lookback_start().is_some());
    assert!(!week_mass.reports_complete());

    // Positions: INFY +30 Long, NIFTY26JANFUT 2 lots Short, MCX filtered out.
    let pos_reports = client
        .generate_position_status_reports(
            &GeneratePositionStatusReportsBuilder::default()
                .ts_init(UnixNanos::from(1))
                .build()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pos_reports.len(), 2);
    let infy_pos = pos_reports
        .iter()
        .find(|p| p.instrument_id == InstrumentId::from("INFY.NSE"))
        .unwrap();
    assert_eq!(infy_pos.position_side, PositionSide::Long);
    assert_eq!(infy_pos.quantity, Quantity::from(30));
    let fut_pos = pos_reports
        .iter()
        .find(|p| p.instrument_id == InstrumentId::from("NIFTY26JANFUT.NFO"))
        .unwrap();
    assert_eq!(fut_pos.position_side, PositionSide::Short);
    assert_eq!(fut_pos.quantity, Quantity::from(2)); // 130 / 65 lots

    // Commission fail-closed on /charges/orders 500 and length mismatch.
    for mode in [ChargesMode::ServerError500, ChargesMode::LengthMismatch] {
        *st.charges_mode.lock().unwrap() = mode;
        let err = client
            .generate_fill_reports(
                GenerateFillReportsBuilder::default()
                    .ts_init(UnixNanos::from(2))
                    .build()
                    .unwrap(),
            )
            .await;
        assert!(err.is_err(), "expected fail-closed error");
    }

    // Missing parent order metadata fails closed.
    *st.charges_mode.lock().unwrap() = ChargesMode::PrefixExact;
    st.orders.lock().unwrap().clear();
    assert!(
        client
            .generate_fill_reports(
                GenerateFillReportsBuilder::default()
                    .ts_init(UnixNanos::from(3))
                    .build()
                    .unwrap(),
            )
            .await
            .is_err()
    );

    // Non-divisible F&O position quantity fails closed.
    st.positions.lock().unwrap()[1]["quantity"] = json!(-100);
    assert!(
        client
            .generate_position_status_reports(
                &GeneratePositionStatusReportsBuilder::default()
                    .ts_init(UnixNanos::from(4))
                    .build()
                    .unwrap(),
            )
            .await
            .is_err()
    );

    // calculate_commission always fails closed so inferred fills never fabricate zero fees.
    let dummy_inst = InstrumentAny::Equity(
        Equity::builder()
            .instrument_id(InstrumentId::from("INFY.NSE"))
            .raw_symbol(Symbol::from("INFY"))
            .currency(Currency::INR())
            .price_precision(2)
            .price_increment(Price::from("0.05"))
            .ts_event(UnixNanos::from(1))
            .ts_init(UnixNanos::from(1))
            .build()
            .unwrap(),
    );
    assert!(
        client
            .calculate_commission(
                &dummy_inst,
                Quantity::from(1),
                Price::from("1500.00"),
                LiquiditySide::NoLiquiditySide,
            )
            .is_err()
    );

    client.disconnect().await.unwrap();

    // margins() failure fails connect() rather than emitting zero balances.
    *st.margins_fail.lock().unwrap() = true;
    let (mut client2, _rx2) = setup_client(&http_url, &ws.url);
    assert!(client2.connect().await.is_err());
}
