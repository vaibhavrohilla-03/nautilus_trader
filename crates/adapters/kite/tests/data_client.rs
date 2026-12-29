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
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
};
use nautilus_common::{
    clients::DataClient,
    messages::{
        DataEvent, DataResponse,
        data::{
            RequestBars, SubscribeBookDeltas, SubscribeQuotes, UnsubscribeBookDeltas,
            UnsubscribeQuotes,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos, string::secret::SecretString};
use nautilus_kite::{
    common::{rate::RateLimiters, session::ResolvedCredentials},
    config::KiteDataClientConfig,
    data::KiteDataClient,
};
use nautilus_model::{
    data::{BarType, Data},
    enums::{BookAction, BookType, OrderSide},
    identifiers::{ClientId, InstrumentId},
    instruments::Instrument,
    types::{Price, Quantity},
};
use serde_json::json;
use tokio::{net::TcpListener, sync::mpsc};

type HistCallLog = Arc<Mutex<Vec<(String, String, String, String)>>>;

#[derive(Clone, Default)]
struct DataServerState {
    hist_calls: HistCallLog,
    hist_mode: Arc<Mutex<HistMode>>,
}

#[derive(Clone, Default)]
enum HistMode {
    #[default]
    Ok,
    ServerError,
    TokenExpired,
    MixedLotRevision,
}

async fn start_data_http_server(state: DataServerState) -> String {
    let app = Router::new()
        .route(
            "/user/profile",
            get(|| async { (StatusCode::OK, common::PROFILE_JSON) }),
        )
        .route(
            "/orders",
            get(|| async { (StatusCode::OK, r#"{"status":"success","data":[]}"#) }),
        )
        .route(
            "/portfolio/positions",
            get(|| async {
                (
                    StatusCode::OK,
                    r#"{"status":"success","data":{"net":[],"day":[]}}"#,
                )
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
            "/instruments/historical/{token}/{interval}",
            get(
                |State(st): State<DataServerState>,
                 Path((token, interval)): Path<(String, String)>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    let from = q.get("from").cloned().unwrap_or_default();
                    let to = q.get("to").cloned().unwrap_or_default();
                    st.hist_calls
                        .lock()
                        .unwrap()
                        .push((token, interval, from.clone(), to));
                    let mode = st.hist_mode.lock().unwrap().clone();
                    match mode {
                        HistMode::ServerError => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            r#"{"status":"error","message":"boom","error_type":"GeneralException"}"#
                                .to_string(),
                        ),
                        HistMode::TokenExpired => (
                            StatusCode::FORBIDDEN,
                            common::ERROR_TOKEN_JSON.to_string(),
                        ),
                        HistMode::MixedLotRevision => {
                            let body = json!({
                                "status": "success",
                                "data": {
                                    "candles": [
                                        ["2026-01-01T09:15:00+05:30", 24500.0, 24510.0, 24490.0, 24505.0, 75],
                                        ["2026-01-01T09:16:00+05:30", 24505.0, 24520.0, 24500.0, 24515.0, 130]
                                    ]
                                }
                            });
                            (StatusCode::OK, body.to_string())
                        }
                        HistMode::Ok => {
                            // Include overlapping boundary candle at 2026-03-02 09:15:00+05:30 in every chunk.
                            let body = json!({
                                "status": "success",
                                "data": {
                                    "candles": [
                                        ["2026-03-02T09:15:00+05:30", 1500.0, 1505.0, 1498.0, 1502.5, 100],
                                        [format!("{}T09:16:00+05:30", &from[..10]), 1502.5, 1504.0, 1501.0, 1503.0, 50]
                                    ]
                                }
                            });
                            (StatusCode::OK, body.to_string())
                        }
                    }
                },
            ),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn make_client(
    http_url: &str,
    ws_url: &str,
) -> (KiteDataClient, mpsc::UnboundedReceiver<DataEvent>) {
    let config = KiteDataClientConfig::builder()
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
    let mut client = KiteDataClient::new(
        ClientId::from("KITE"),
        config,
        creds,
        Arc::new(RateLimiters::new()),
    );
    let (tx, rx) = mpsc::unbounded_channel();
    client.set_sender(tx);
    (client, rx)
}

#[tokio::test]
async fn test_connect_quotes_overlap_short_packets_and_limit() {
    let http_url = start_data_http_server(DataServerState::default()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, mut rx) = make_client(&http_url, &ws.url);

    client.connect().await.unwrap();
    // Calling connect() again before the WS handshake finishes must be a no-op (no duplicate WS).
    client.connect().await.unwrap();
    let connect_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !client.is_connected() && tokio::time::Instant::now() < connect_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(client.is_connected());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(*ws.connections.lock().unwrap(), 1);

    // Drain instrument events emitted during connect (INFY + 3 NFO).
    let mut emitted_ids = Vec::new();

    for _ in 0..4 {
        let DataEvent::Data(Data::Instrument(inst)) = rx.recv().await.unwrap() else {
            panic!("expected Instrument event");
        };
        emitted_ids.push(inst.id());
    }
    let infy = InstrumentId::from("INFY.NSE");
    let fut = InstrumentId::from("NIFTY26JANFUT.NFO");
    assert!(emitted_ids.contains(&infy));
    assert!(emitted_ids.contains(&fut));

    // Overlapping quote + book subscription on INFY sends one Mode::Full subscribe.
    client
        .subscribe_quotes(SubscribeQuotes {
            instrument_ids: vec![infy],
            client_id: Some(ClientId::from("KITE")),
            venue: None,
            command_id: UUID4::new(),
            ts_init: UnixNanos::from(1),
            correlation_id: None,
            params: None,
        })
        .unwrap();
    client
        .subscribe_book_deltas(SubscribeBookDeltas {
            instrument_ids: vec![infy],
            book_type: BookType::L2_MBP,
            client_id: Some(ClientId::from("KITE")),
            venue: None,
            command_id: UUID4::new(),
            ts_init: UnixNanos::from(2),
            depth: None,
            managed: false,
            correlation_id: None,
            params: None,
        })
        .unwrap();

    // Also subscribe to F&O future to verify lot_size (65) conversion on quotes.
    client
        .subscribe_quotes(SubscribeQuotes {
            instrument_ids: vec![fut],
            client_id: Some(ClientId::from("KITE")),
            venue: None,
            command_id: UUID4::new(),
            ts_init: UnixNanos::from(3),
            correlation_id: None,
            params: None,
        })
        .unwrap();

    // Wait for WS subscribe commands.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let cmds = ws.sent_commands();
    assert!(
        cmds.iter().any(|c| c.contains(r#""a":"subscribe""#)),
        "{cmds:?}"
    );
    assert!(cmds.iter().any(|c| c.contains(r#""full""#)), "{cmds:?}");

    // Send 8B LTP and 44B Quote packets first: must produce NO events or panics.
    ws.send_binary(common::frame_packets(&[
        common::ltp_packet(408_065, 150_000),
        common::quote_packet(408_065, 150_000, 10),
    ]));

    // Send 184B Full packet for INFY (token 408_065) and NIFTY26JANFUT (token 12_345_678).
    let exchange_sec = 1_768_450_000_u32;
    ws.send_binary(common::frame_packets(&[
        common::full_packet(
            408_065,
            1500.25,
            exchange_sec,
            &[(20, 1500.10, 2), (30, 1500.05, 3)],
            &[(25, 1500.30, 4)],
        ),
        common::full_packet(
            12_345_678,
            24550.00,
            exchange_sec,
            &[(130, 24549.50, 2)],
            &[(195, 24550.50, 3)],
        ),
    ]));

    let mut saw_infy_quote = false;
    let mut saw_infy_book = false;
    let mut saw_fut_quote = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !(saw_infy_quote && saw_infy_book && saw_fut_quote) {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("timed out waiting for market data")
            .unwrap();

        match ev {
            DataEvent::Data(Data::Quote(q)) if q.instrument_id == infy => {
                assert_eq!(q.bid_price, Price::from("1500.10"));
                assert_eq!(q.ask_price, Price::from("1500.30"));
                assert_eq!(q.bid_size, Quantity::from(20));
                assert_eq!(q.ask_size, Quantity::from(25));
                assert_eq!(
                    q.ts_event,
                    UnixNanos::from(u64::from(exchange_sec) * 1_000_000_000)
                );
                saw_infy_quote = true;
            }
            DataEvent::Data(Data::BookDeltas(deltas)) if deltas.instrument_id == infy => {
                assert_eq!(deltas.deltas[0].action, BookAction::Clear);
                assert_eq!(deltas.deltas.len(), 4); // 1 clear + 2 bids + 1 ask
                assert_eq!(deltas.deltas[1].order.side, Some(OrderSide::Buy));
                assert_eq!(deltas.deltas[3].order.side, Some(OrderSide::Sell));
                saw_infy_book = true;
            }
            DataEvent::Data(Data::Quote(q)) if q.instrument_id == fut => {
                assert_eq!(q.bid_size, Quantity::from(2)); // 130 / 65 lots
                assert_eq!(q.ask_size, Quantity::from(3)); // 195 / 65 lots
                saw_fut_quote = true;
            }
            other => panic!("unexpected data event: {other:?}"),
        }
    }

    // Unsubscribing quotes keeps book deltas active (no unsubscribe frame for 408065).
    let before_unsub = ws.sent_commands().len();
    client
        .unsubscribe_quotes(&UnsubscribeQuotes {
            instrument_ids: vec![infy],
            client_id: Some(ClientId::from("KITE")),
            venue: None,
            command_id: UUID4::new(),
            ts_init: UnixNanos::from(10),
            correlation_id: None,
            params: None,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(ws.sent_commands().len(), before_unsub);

    // Unsubscribing book deltas finally sends unsubscribe for 408065.
    client
        .unsubscribe_book_deltas(&UnsubscribeBookDeltas {
            instrument_ids: vec![infy],
            client_id: Some(ClientId::from("KITE")),
            venue: None,
            command_id: UUID4::new(),
            ts_init: UnixNanos::from(11),
            correlation_id: None,
            params: None,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        ws.sent_commands()
            .iter()
            .any(|c| c.contains(r#""a":"unsubscribe""#) && c.contains("408065"))
    );

    // Re-check invalid/unknown instrument fails locally with zero WS frames sent.
    let before_invalid = ws.sent_commands().len();
    assert!(
        client
            .subscribe_quotes(SubscribeQuotes {
                instrument_ids: vec![InstrumentId::from("UNKNOWN.NSE")],
                client_id: Some(ClientId::from("KITE")),
                venue: None,
                command_id: UUID4::new(),
                ts_init: UnixNanos::from(12),
                correlation_id: None,
                params: None,
            })
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(ws.sent_commands().len(), before_invalid);

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_subscription_limit_rejects_over_3000_distinct_tokens() {
    let mut csv = String::from(
        "instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange\n",
    );
    let mut ids = Vec::with_capacity(3_001);

    for i in 1..=3_001_u32 {
        let sym = format!("EQ{i}");
        csv.push_str(&format!("{i},{i},{sym},{sym},100.0,,0,0.05,1,EQ,NSE,NSE\n"));
        ids.push(InstrumentId::from(format!("{sym}.NSE").as_str()));
    }
    let csv_body = csv;
    let app = Router::new()
        .route(
            "/user/profile",
            get(|| async { (StatusCode::OK, common::PROFILE_JSON) }),
        )
        .route(
            "/orders",
            get(|| async { (StatusCode::OK, r#"{"status":"success","data":[]}"#) }),
        )
        .route(
            "/portfolio/positions",
            get(|| async {
                (
                    StatusCode::OK,
                    r#"{"status":"success","data":{"net":[],"day":[]}}"#,
                )
            }),
        )
        .route(
            "/instruments/NSE",
            get(move || async move { (StatusCode::OK, csv_body) }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let ws = common::MockWsServer::start().await;

    let config = KiteDataClientConfig::builder()
        .api_key(SecretString::from("test-key"))
        .access_token(SecretString::from("test-token"))
        .base_url_http(http_url)
        .base_url_ws(ws.url.clone())
        .exchanges(vec!["NSE".to_string()])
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
    let mut client = KiteDataClient::new(
        ClientId::from("KITE"),
        config,
        creds,
        Arc::new(RateLimiters::new()),
    );
    let (tx, _rx) = mpsc::unbounded_channel();
    client.set_sender(tx);
    client.connect().await.unwrap();

    // First accept 1 valid token, then verify a 3,001-token request fails without sending WS frames.
    client
        .subscribe_quotes(SubscribeQuotes {
            instrument_ids: vec![ids[0]],
            client_id: Some(ClientId::from("KITE")),
            venue: None,
            command_id: UUID4::new(),
            ts_init: UnixNanos::from(1),
            correlation_id: None,
            params: None,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let before = ws.sent_commands().len();

    assert!(
        client
            .subscribe_quotes(SubscribeQuotes {
                instrument_ids: ids,
                client_id: Some(ClientId::from("KITE")),
                venue: None,
                command_id: UUID4::new(),
                ts_init: UnixNanos::from(2),
                correlation_id: None,
                params: None,
            })
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(ws.sent_commands().len(), before);

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_request_bars_chunks_dedups_and_handles_errors() {
    let state = DataServerState::default();
    let http_url = start_data_http_server(state.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, mut rx) = make_client(&http_url, &ws.url);
    client.connect().await.unwrap();
    // Drain 4 instrument events.
    for _ in 0..4 {
        let _ = rx.recv().await.unwrap();
    }

    // Unsupported specs fail synchronously with zero HTTP requests.
    let unsupported_2h = BarType::from("INFY.NSE-2-HOUR-LAST-EXTERNAL");
    assert!(
        client
            .request_bars(RequestBars::new(
                unsupported_2h,
                None,
                None,
                None,
                Some(ClientId::from("KITE")),
                UUID4::new(),
                UnixNanos::from(1),
                None,
            ))
            .is_err()
    );
    let unsupported_sec = BarType::from("INFY.NSE-1-SECOND-LAST-EXTERNAL");
    assert!(
        client
            .request_bars(RequestBars::new(
                unsupported_sec,
                None,
                None,
                None,
                Some(ClientId::from("KITE")),
                UUID4::new(),
                UnixNanos::from(1),
                None,
            ))
            .is_err()
    );
    assert!(state.hist_calls.lock().unwrap().is_empty());

    // 100-day minute range splits into 2 chunks (<= 60 days each) and deduplicates overlap.
    let bar_type = BarType::from("INFY.NSE-1-MINUTE-LAST-EXTERNAL");
    let start = jiff::Timestamp::from_second(
        chrono::DateTime::parse_from_rfc3339("2026-01-01T03:45:00Z")
            .unwrap()
            .timestamp(),
    )
    .unwrap();
    let end = jiff::Timestamp::from_second(
        chrono::DateTime::parse_from_rfc3339("2026-04-11T03:45:00Z")
            .unwrap()
            .timestamp(),
    )
    .unwrap();
    let req_id = UUID4::new();
    client
        .request_bars(RequestBars::new(
            bar_type,
            Some(start),
            Some(end),
            None,
            Some(ClientId::from("KITE")),
            req_id,
            UnixNanos::from(10),
            None,
        ))
        .unwrap();

    let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let DataEvent::Response(DataResponse::Bars(resp)) = ev else {
        panic!("expected Bars response, was {ev:?}");
    };
    assert_eq!(resp.correlation_id, req_id);
    assert_eq!(resp.bar_type, bar_type);
    let calls = state.hist_calls.lock().unwrap().clone();
    assert_eq!(
        calls.len(),
        2,
        "expected 2 chunks for 100-day minute range: {calls:?}"
    );
    assert_eq!(calls[0].1, "minute");
    assert_eq!(calls[0].2, "2026-01-01 09:15:00");
    assert_eq!(calls[1].2, "2026-03-02 09:15:00");
    // 2 unique chunk-specific candles + 1 deduped overlap candle = 3 bars.
    assert_eq!(resp.data.len(), 3);
    // Verify ascending sort order and timestamp-on-close (+60s over open).
    assert!(resp.data[0].ts_event < resp.data[1].ts_event);
    assert!(resp.data[1].ts_event < resp.data[2].ts_event);

    // Server error & TokenException complete with DataEvent::RequestFailed (never hang).
    for mode in [HistMode::ServerError, HistMode::TokenExpired] {
        *state.hist_mode.lock().unwrap() = mode;
        let fail_id = UUID4::new();
        client
            .request_bars(RequestBars::new(
                bar_type,
                Some(start),
                Some(end),
                None,
                Some(ClientId::from("KITE")),
                fail_id,
                UnixNanos::from(20),
                None,
            ))
            .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let DataEvent::RequestFailed(failed) = ev else {
            panic!("expected RequestFailed, was {ev:?}");
        };
        assert_eq!(failed.request_id, fail_id);
    }

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_request_bars_skips_non_lot_divisible_candle_volume() {
    let state = DataServerState::default();
    *state.hist_mode.lock().unwrap() = HistMode::MixedLotRevision;
    let http_url = start_data_http_server(state).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, mut rx) = make_client(&http_url, &ws.url);
    client.connect().await.unwrap();

    // Drain 4 instrument events.
    for _ in 0..4 {
        let _ = rx.recv().await.unwrap();
    }

    let bar_type = BarType::from("NIFTY26JANFUT.NFO-1-MINUTE-LAST-EXTERNAL");
    let start = jiff::Timestamp::from_second(
        chrono::DateTime::parse_from_rfc3339("2026-01-01T03:45:00Z")
            .unwrap()
            .timestamp(),
    )
    .unwrap();
    let end = jiff::Timestamp::from_second(
        chrono::DateTime::parse_from_rfc3339("2026-01-01T04:00:00Z")
            .unwrap()
            .timestamp(),
    )
    .unwrap();
    let req_id = UUID4::new();
    client
        .request_bars(RequestBars::new(
            bar_type,
            Some(start),
            Some(end),
            None,
            Some(ClientId::from("KITE")),
            req_id,
            UnixNanos::from(30),
            None,
        ))
        .unwrap();

    let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let DataEvent::Response(DataResponse::Bars(resp)) = ev else {
        panic!("expected Bars response, was {ev:?}");
    };
    assert_eq!(resp.correlation_id, req_id);
    // 75-unit candle skipped (not divisible by lot_size=65); 130-unit candle kept as 2 lots.
    assert_eq!(resp.data.len(), 1);
    assert_eq!(resp.data[0].volume, Quantity::from(2));

    client.disconnect().await.unwrap();
}
