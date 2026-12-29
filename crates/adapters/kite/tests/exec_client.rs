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
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post, put},
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    clock::VirtualClock,
    factories::{DataClientFactory, ExecutionClientFactory},
    live::runner::{replace_data_event_sender, replace_exec_event_sender},
    messages::{
        DataEvent, ExecutionEvent, ExecutionReport,
        execution::{CancelOrder, ModifyOrder, SubmitOrder, SubmitOrderList},
    },
};
use nautilus_core::{UUID4, UnixNanos, string::secret::SecretString};
use nautilus_execution::engine::ExecutionEngine;
use nautilus_kite::{
    common::{
        consts::KITE_VENUE, convert::make_tag, rate::RateLimiters, session::ResolvedCredentials,
    },
    config::{KiteDataClientConfig, KiteExecutionClientConfig},
    execution::KiteExecutionClient,
    factories::{KiteDataClientFactory, KiteExecutionClientFactory},
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, StrategyId, Symbol,
        TraderId, VenueOrderId,
    },
    instruments::{Equity, InstrumentAny},
    orders::{Order, OrderAny, OrderList, builder::OrderTestBuilder},
    types::{Currency, Price, Quantity},
};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};

#[derive(Clone, Default)]
struct ExecMockState {
    profile_count: Arc<Mutex<usize>>,
    session_token_count: Arc<Mutex<usize>>,
    post_count: Arc<Mutex<usize>>,
    last_post_body: Arc<Mutex<String>>,
    place_status: Arc<Mutex<PlaceMode>>,
    orders: Arc<Mutex<Vec<Value>>>,
    fail_orders_remaining: Arc<Mutex<usize>>,
    trades_by_order: Arc<Mutex<std::collections::HashMap<String, Vec<Value>>>>,
    empty_trades_remaining: Arc<Mutex<usize>>,
    charges_total: Arc<Mutex<f64>>,
    cancel_status: Arc<Mutex<CancelMode>>,
    modify_count: Arc<Mutex<usize>>,
}

#[derive(Clone, Default)]
enum PlaceMode {
    #[default]
    Ok,
    DelayedOk(u64),
    OrderException,
    TokenException,
    ServerError500,
}

#[derive(Clone, Default)]
enum CancelMode {
    #[default]
    Ok,
    AlreadyFilled400,
    ServerError500,
}

async fn start_exec_server(state: ExecMockState) -> String {
    let app = Router::new()
        .route(
            "/session/token",
            post(|State(st): State<ExecMockState>| async move {
                *st.session_token_count.lock().unwrap() += 1;
                let body = json!({
                    "status": "success",
                    "data": {
                        "user_id": "AB1234",
                        "user_name": "Test Trader",
                        "user_shortname": "Test",
                        "avatar_url": null,
                        "user_type": "individual",
                        "email": "test@example.com",
                        "broker": "ZERODHA",
                        "meta": { "demat_consent": "physical" },
                        "products": ["CNC", "NRML", "MIS"],
                        "order_types": ["MARKET", "LIMIT", "SL", "SL-M"],
                        "exchanges": ["NSE", "BSE", "NFO", "BFO"],
                        "api_key": "test-key",
                        "public_token": "pub-token",
                        "access_token": "exchanged-access-token",
                        "refresh_token": null,
                        "login_time": "2026-01-15 09:00:00"
                    }
                });
                (StatusCode::OK, body.to_string())
            }),
        )
        .route(
            "/user/profile",
            get(|State(st): State<ExecMockState>| async move {
                *st.profile_count.lock().unwrap() += 1;
                (StatusCode::OK, common::PROFILE_JSON)
            }),
        )
        .route(
            "/user/margins",
            get(|| async { (StatusCode::OK, common::MARGINS_JSON) }),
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
            "/orders",
            get(|State(st): State<ExecMockState>| async move {
                let should_fail = {
                    let mut rem = st.fail_orders_remaining.lock().unwrap();
                    if *rem > 0 {
                        *rem -= 1;
                        true
                    } else {
                        false
                    }
                };

                if should_fail {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"status":"error","message":"orders down","error_type":"GeneralException"}"#.to_string(),
                    );
                }
                let list = st.orders.lock().unwrap().clone();
                (
                    StatusCode::OK,
                    json!({ "status": "success", "data": list }).to_string(),
                )
            }),
        )
        .route(
            "/orders/{variety}",
            post(|State(st): State<ExecMockState>, body: String| async move {
                *st.post_count.lock().unwrap() += 1;
                *st.last_post_body.lock().unwrap() = body;
                let mode = st.place_status.lock().unwrap().clone();
                match mode {
                    PlaceMode::Ok => (
                        StatusCode::OK,
                        json!({ "status": "success", "data": { "order_id": "200001" } }).to_string(),
                    ),
                    PlaceMode::DelayedOk(ms) => {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        (
                            StatusCode::OK,
                            json!({ "status": "success", "data": { "order_id": "200001" } }).to_string(),
                        )
                    }
                    PlaceMode::OrderException => {
                        (StatusCode::BAD_REQUEST, common::ERROR_ORDER_JSON.to_string())
                    }
                    PlaceMode::TokenException => {
                        (StatusCode::FORBIDDEN, common::ERROR_TOKEN_JSON.to_string())
                    }
                    PlaceMode::ServerError500 => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"status":"error","message":"internal error","error_type":"GeneralException"}"#.to_string(),
                    ),
                }
            }),
        )
        .route(
            "/orders/{variety}/{order_id}",
            put(|State(st): State<ExecMockState>, Path((_v, oid)): Path<(String, String)>| async move {
                *st.modify_count.lock().unwrap() += 1;
                (
                    StatusCode::OK,
                    json!({ "status": "success", "data": { "order_id": oid } }).to_string(),
                )
            })
            .delete(|State(st): State<ExecMockState>, Path((_v, oid)): Path<(String, String)>| async move {
                let mode = st.cancel_status.lock().unwrap().clone();
                match mode {
                    CancelMode::Ok => (
                        StatusCode::OK,
                        json!({ "status": "success", "data": { "order_id": oid } }).to_string(),
                    ),
                    CancelMode::AlreadyFilled400 => (
                        StatusCode::BAD_REQUEST,
                        json!({
                            "status": "error",
                            "message": "Order is already executed.",
                            "error_type": "OrderException"
                        }).to_string(),
                    ),
                    CancelMode::ServerError500 => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"status":"error","message":"timeout","error_type":"GeneralException"}"#.to_string(),
                    ),
                }
            }),
        )
        .route(
            "/orders/{order_id}/trades",
            get(|State(st): State<ExecMockState>, Path(oid): Path<String>| async move {
                let return_empty = {
                    let mut rem = st.empty_trades_remaining.lock().unwrap();
                    if *rem > 0 {
                        *rem -= 1;
                        true
                    } else {
                        false
                    }
                };

                if return_empty {
                    return (
                        StatusCode::OK,
                        json!({ "status": "success", "data": [] }).to_string(),
                    );
                }
                let trades = st.trades_by_order.lock().unwrap().get(&oid).cloned().unwrap_or_default();
                (
                    StatusCode::OK,
                    json!({ "status": "success", "data": trades }).to_string(),
                )
            }),
        )
        .route(
            "/charges/orders",
            post(|State(st): State<ExecMockState>, Json(items): Json<Vec<Value>>| async move {
                let total = *st.charges_total.lock().unwrap();
                let resp: Vec<Value> = items
                    .into_iter()
                    .map(|item| {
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
                                "brokerage": total,
                                "stamp_duty": 0.0,
                                "gst": { "igst": 0.0, "cgst": 0.0, "sgst": 0.0, "total": 0.0 },
                                "total": total
                            }
                        })
                    })
                    .collect();
                (
                    StatusCode::OK,
                    json!({ "status": "success", "data": resp }).to_string(),
                )
            }),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn setup_exec_client(
    http_url: &str,
    ws_url: &str,
) -> (
    KiteExecutionClient,
    Rc<RefCell<Cache>>,
    mpsc::UnboundedReceiver<ExecutionEvent>,
) {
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
        cache.clone().into(),
    );
    let (tx, rx) = mpsc::unbounded_channel();
    client.set_sender(tx);
    (client, cache, rx)
}

fn add_order(cache: &Rc<RefCell<Cache>>, order: &OrderAny) {
    cache
        .borrow_mut()
        .add_order(order.clone(), None, None, false)
        .unwrap();
}

async fn drain_events(
    rx: &mut mpsc::UnboundedReceiver<ExecutionEvent>,
    wait_ms: u64,
) -> Vec<ExecutionEvent> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
    while let Ok(Some(ev)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        out.push(ev);
    }
    out
}

#[tokio::test]
async fn test_happy_path_and_pre_ack_race_with_duplicate_postbacks() {
    let st = ExecMockState::default();
    *st.charges_total.lock().unwrap() = 23.60;
    *st.place_status.lock().unwrap() = PlaceMode::DelayedOk(200);
    let http_url = start_exec_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, cache, mut rx) = setup_exec_client(&http_url, &ws.url);

    client.connect().await.unwrap();
    let connect_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !client.is_connected() && tokio::time::Instant::now() < connect_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(client.is_connected());
    // Initial AccountState emitted on connect.
    assert!(matches!(
        rx.recv().await.unwrap(),
        ExecutionEvent::Account(_)
    ));

    let cid = ClientOrderId::from("O-RACE-1");
    let tag = make_tag(cid);
    let order = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(cid)
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(10))
        .price(Price::from("1500.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &order);

    let complete_order = common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "COMPLETE",
        "BUY",
        "LIMIT",
        "CNC",
        10,
        10,
        1500.0,
        0.0,
        1500.0,
        Some(&tag),
        None,
    );
    *st.orders.lock().unwrap() = vec![complete_order.clone()];
    st.trades_by_order.lock().unwrap().insert(
        "200001".to_string(),
        vec![common::make_trade_json(
            "T-RACE-1",
            "200001",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            10,
            1500.0,
            "2026-01-15 09:15:02",
        )],
    );

    client
        .submit_order(SubmitOrder::from_order(
            &order,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
        ))
        .unwrap();

    // Wait briefly so WS connection is ready, then send OPEN + COMPLETE x3 + stale OPEN + external order.
    tokio::time::sleep(Duration::from_millis(40)).await;
    ws.send_order_update(&common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "OPEN",
        "BUY",
        "LIMIT",
        "CNC",
        10,
        0,
        1500.0,
        0.0,
        0.0,
        Some(&tag),
        None,
    ));
    ws.send_order_update(&complete_order);
    ws.send_order_update(&complete_order);
    ws.send_order_update(&complete_order);
    ws.send_order_update(&common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "OPEN",
        "BUY",
        "LIMIT",
        "CNC",
        10,
        0,
        1500.0,
        0.0,
        0.0,
        Some(&tag),
        None,
    ));
    // External order (placed on Kite app, unknown tag) must produce ZERO live events.
    ws.send_order_update(&common::make_order_json(
        "999999",
        "NSE",
        "INFY",
        408_065,
        "COMPLETE",
        "BUY",
        "MARKET",
        "CNC",
        5,
        5,
        0.0,
        0.0,
        1501.0,
        Some("extapp"),
        None,
    ));

    let events = drain_events(&mut rx, 700).await;
    let submitted = events
        .iter()
        .filter(|e| matches!(e, ExecutionEvent::Order(OrderEventAny::Submitted(_))))
        .count();
    let accepted = events
        .iter()
        .filter(|e| matches!(e, ExecutionEvent::Order(OrderEventAny::Accepted(_))))
        .count();
    let with_fills: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) => {
                Some((report, fills))
            }
            _ => None,
        })
        .collect();
    assert_eq!(submitted, 1, "events={events:?}");
    assert!(accepted <= 1, "duplicate Accepted emitted: {events:?}");
    assert_eq!(
        with_fills.len(),
        1,
        "expected exactly 1 OrderWithFills: {events:?}"
    );
    assert_eq!(with_fills[0].0.order_status, OrderStatus::Filled);
    assert_eq!(with_fills[0].1.len(), 1);
    assert_eq!(with_fills[0].1[0].trade_id.as_str(), "T-RACE-1");
    assert_eq!(
        with_fills[0].1[0].commission.as_decimal(),
        rust_decimal_macros::dec!(23.6)
    );

    // Also verify the chosen live fill path (OrderWithFills) through ExecutionEngine reconciliation:
    // transitions Submitted -> Accepted -> Filled once, with exact trade_id and commission, and
    // duplicate replay produces zero duplicate fills.
    {
        let eng_cache = Rc::new(RefCell::new(Cache::default()));
        let inst = InstrumentAny::Equity(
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
        eng_cache.borrow_mut().add_instrument(inst).unwrap();
        let mut submitted_order = order.clone();
        let submitted_ev = events
            .iter()
            .find_map(|e| match e {
                ExecutionEvent::Order(OrderEventAny::Submitted(s)) => {
                    Some(OrderEventAny::Submitted(*s))
                }
                _ => None,
            })
            .unwrap();
        submitted_order.apply(submitted_ev).unwrap();
        eng_cache
            .borrow_mut()
            .add_order(submitted_order, None, None, false)
            .unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let portfolio = Rc::new(RefCell::new(ExecutionEngine::new(
            clock,
            eng_cache.clone(),
            None,
        )));
        let report_msg =
            ExecutionReport::OrderWithFills(with_fills[0].0.clone(), with_fills[0].1.clone());
        portfolio
            .borrow_mut()
            .reconcile_execution_report(&report_msg);
        portfolio
            .borrow_mut()
            .reconcile_execution_report(&report_msg);
        let reconciled = eng_cache.borrow().order(&cid).unwrap().clone();
        assert_eq!(reconciled.status(), OrderStatus::Filled);
        assert_eq!(reconciled.filled_qty(), Quantity::from(10));
        assert_eq!(reconciled.trade_ids().len(), 1);
        assert_eq!(reconciled.trade_ids()[0].as_str(), "T-RACE-1");
    }

    // Confirm zero events for external order 999999.
    assert!(events.iter().all(|e| match e {
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, _)) => {
            r.venue_order_id.as_str() != "999999"
        }
        ExecutionEvent::Report(ExecutionReport::Order(r)) => r.venue_order_id.as_str() != "999999",
        _ => true,
    }));

    client.disconnect().await.unwrap();
    assert!(!client.is_connected());
}

#[tokio::test]
async fn test_rejections_local_denials_ambiguous_and_fno_lot_round_trip() {
    let st = ExecMockState::default();
    let http_url = start_exec_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, cache, mut rx) = setup_exec_client(&http_url, &ws.url);
    client.connect().await.unwrap();
    let _ = rx.recv().await.unwrap(); // initial AccountState

    // 1. Local denials -> POST count stays 0.
    let bad_po = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(ClientOrderId::from("O-PO"))
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .price(Price::from("1500.00"))
        .post_only(true)
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &bad_po);
    client
        .submit_order(SubmitOrder::from_order(
            &bad_po,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
        ))
        .unwrap();
    assert!(matches!(
        rx.recv().await.unwrap(),
        ExecutionEvent::Order(OrderEventAny::Denied(_))
    ));

    let list_ord = OrderTestBuilder::new(OrderType::Market)
        .client_order_id(ClientOrderId::from("O-LIST-1"))
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .time_in_force(TimeInForce::Day)
        .build();
    let order_list = OrderList::new(
        OrderListId::from("OL-1"),
        InstrumentId::from("INFY.NSE"),
        StrategyId::from("STRAT-1"),
        vec![list_ord.client_order_id()],
        UnixNanos::from(1),
    );
    client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            StrategyId::from("STRAT-1"),
            order_list,
            vec![list_ord.init_event().clone()],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    assert!(matches!(
        rx.recv().await.unwrap(),
        ExecutionEvent::Order(OrderEventAny::Denied(_))
    ));
    assert_eq!(*st.post_count.lock().unwrap(), 0);

    // 2. VenueRejected (400 OrderException).
    *st.place_status.lock().unwrap() = PlaceMode::OrderException;
    let rej_ord = OrderTestBuilder::new(OrderType::Market)
        .client_order_id(ClientOrderId::from("O-REJ"))
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &rej_ord);
    client
        .submit_order(SubmitOrder::from_order(
            &rej_ord,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(2),
        ))
        .unwrap();
    let evs = drain_events(&mut rx, 250).await;
    assert!(
        evs.iter()
            .any(|e| matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(_))))
    );

    // 3. TokenException (403) -> single POST, no blind retry.
    let before = *st.post_count.lock().unwrap();
    *st.place_status.lock().unwrap() = PlaceMode::TokenException;
    let tok_ord = OrderTestBuilder::new(OrderType::Market)
        .client_order_id(ClientOrderId::from("O-TOK"))
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &tok_ord);
    client
        .submit_order(SubmitOrder::from_order(
            &tok_ord,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(3),
        ))
        .unwrap();
    let evs = drain_events(&mut rx, 250).await;
    assert_eq!(*st.post_count.lock().unwrap(), before + 1);
    assert!(evs.iter().any(|e| matches!(
        e,
        ExecutionEvent::Order(OrderEventAny::Rejected(r)) if r.reason.as_str().contains("expired")
    )));

    // 4. Ambiguous HTTP 500 -> NEVER emit OrderRejected.
    *st.place_status.lock().unwrap() = PlaceMode::ServerError500;
    *st.orders.lock().unwrap() = Vec::new();
    let amb_ord = OrderTestBuilder::new(OrderType::Market)
        .client_order_id(ClientOrderId::from("O-AMB"))
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(1))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &amb_ord);
    client
        .submit_order(SubmitOrder::from_order(
            &amb_ord,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(4),
        ))
        .unwrap();
    let evs = drain_events(&mut rx, 350).await;
    assert!(
        evs.iter()
            .all(|e| !matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(_)))),
        "ambiguous submit must never emit Rejected: {evs:?}"
    );

    // 5. F&O lot round-trip: 2 lots -> POST quantity=130, fill leg 65 -> FillReport.last_qty=1.
    *st.place_status.lock().unwrap() = PlaceMode::Ok;
    *st.charges_total.lock().unwrap() = 20.0;
    let fno_cid = ClientOrderId::from("O-FNO-1");
    let fno_tag = make_tag(fno_cid);
    let fno_ord = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(fno_cid)
        .instrument_id(InstrumentId::from("NIFTY26JANFUT.NFO"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(2))
        .price(Price::from("24550.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &fno_ord);
    *st.orders.lock().unwrap() = vec![common::make_order_json(
        "200001",
        "NFO",
        "NIFTY26JANFUT",
        12_345_678,
        "OPEN",
        "BUY",
        "LIMIT",
        "NRML",
        130,
        65,
        24550.0,
        0.0,
        24550.0,
        Some(&fno_tag),
        None,
    )];
    st.trades_by_order.lock().unwrap().insert(
        "200001".to_string(),
        vec![common::make_trade_json(
            "T-FNO-1",
            "200001",
            "NFO",
            "NIFTY26JANFUT",
            12_345_678,
            "BUY",
            "NRML",
            65,
            24550.0,
            "2026-01-15 09:20:00",
        )],
    );
    client
        .submit_order(SubmitOrder::from_order(
            &fno_ord,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(5),
        ))
        .unwrap();
    let evs = drain_events(&mut rx, 500).await;
    assert!(
        st.last_post_body.lock().unwrap().contains("quantity=130"),
        "expected quantity=130 in POST body: {}",
        *st.last_post_body.lock().unwrap()
    );
    let fno_fill = evs.iter().find_map(|e| match e {
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) => fills.first(),
        _ => None,
    });
    assert_eq!(fno_fill.unwrap().last_qty, Quantity::from(1));

    // 6. Cancel already filled -> CancelRejected + refresh converges.
    *st.cancel_status.lock().unwrap() = CancelMode::AlreadyFilled400;
    client
        .cancel_order(CancelOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            fno_ord.strategy_id(),
            fno_ord.instrument_id(),
            fno_cid,
            Some(VenueOrderId::from("200001")),
            UUID4::new(),
            UnixNanos::from(6),
            None,
            None,
        ))
        .unwrap();
    let evs = drain_events(&mut rx, 400).await;
    assert!(
        evs.iter()
            .any(|e| matches!(e, ExecutionEvent::Order(OrderEventAny::CancelRejected(_))))
    );

    // 6b. Ambiguous cancel (HTTP 500) -> no CancelRejected / no fabricated Canceled.
    *st.cancel_status.lock().unwrap() = CancelMode::ServerError500;
    client
        .cancel_order(CancelOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            fno_ord.strategy_id(),
            fno_ord.instrument_id(),
            fno_cid,
            Some(VenueOrderId::from("200001")),
            UUID4::new(),
            UnixNanos::from(7),
            None,
            None,
        ))
        .unwrap();
    let evs = drain_events(&mut rx, 350).await;
    assert!(
        evs.iter().all(|e| !matches!(
            e,
            ExecutionEvent::Order(OrderEventAny::CancelRejected(_) | OrderEventAny::Canceled(_))
        )),
        "ambiguous cancel must not emit CancelRejected or Canceled: {evs:?}"
    );

    // 7. Modify cap: burst of 26 synchronously allows 25 PUTs and denies #26 locally with 0 extra PUTs.
    for i in 0..26_u32 {
        client
            .modify_order(ModifyOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from("KITE")),
                fno_ord.strategy_id(),
                fno_ord.instrument_id(),
                fno_cid,
                Some(VenueOrderId::from("200001")),
                None,
                Some(Price::from(if i == 25 { "24552.00" } else { "24551.00" })),
                None,
                UUID4::new(),
                UnixNanos::from(100 + u64::from(i)),
                None,
                None,
            ))
            .unwrap();
    }
    let evs = drain_events(&mut rx, 3_200).await;
    assert_eq!(*st.modify_count.lock().unwrap(), 25);
    assert_eq!(
        evs.iter()
            .filter(|e| matches!(e, ExecutionEvent::Order(OrderEventAny::ModifyDenied(_))))
            .count(),
        1,
        "expected exactly 1 ModifyDenied for burst of 26: {evs:?}"
    );

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_ws_reconnect_catches_up_missed_fills() {
    let st = ExecMockState::default();
    *st.charges_total.lock().unwrap() = 15.0;
    let http_url = start_exec_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, cache, mut rx) = setup_exec_client(&http_url, &ws.url);
    client.connect().await.unwrap();
    let _ = rx.recv().await.unwrap();

    let cid = ClientOrderId::from("O-REC-1");
    let tag = make_tag(cid);
    let order = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(cid)
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(5))
        .price(Price::from("1500.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &order);
    client
        .submit_order(SubmitOrder::from_order(
            &order,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
        ))
        .unwrap();
    let _ = drain_events(&mut rx, 300).await;

    // Order fills while exec WS is disconnected (no postback sent).
    *st.orders.lock().unwrap() = vec![common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "COMPLETE",
        "BUY",
        "LIMIT",
        "CNC",
        5,
        5,
        1500.0,
        0.0,
        1500.0,
        Some(&tag),
        None,
    )];
    st.trades_by_order.lock().unwrap().insert(
        "200001".to_string(),
        vec![common::make_trade_json(
            "T-REC-1",
            "200001",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            5,
            1500.0,
            "2026-01-15 09:25:00",
        )],
    );

    ws.force_drop();
    // Wait for kiteconnect ticker reconnect (~1s) + coalesce (200ms).
    let evs = drain_events(&mut rx, 2_200).await;
    assert!(
        evs.iter().any(|e| matches!(
            e,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, fills))
                if r.order_status == OrderStatus::Filled && fills.len() == 1 && fills[0].trade_id.as_str() == "T-REC-1"
        )),
        "expected catch-up fill after reconnect: {evs:?}"
    );

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_reconnect_catch_up_retries_after_orders_failure() {
    let st = ExecMockState::default();
    *st.charges_total.lock().unwrap() = 15.0;
    let http_url = start_exec_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, cache, mut rx) = setup_exec_client(&http_url, &ws.url);
    client.connect().await.unwrap();
    let _ = rx.recv().await.unwrap();

    let cid = ClientOrderId::from("O-REC-RETRY-1");
    let tag = make_tag(cid);
    let order = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(cid)
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(5))
        .price(Price::from("1500.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &order);
    client
        .submit_order(SubmitOrder::from_order(
            &order,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
        ))
        .unwrap();
    let _ = drain_events(&mut rx, 300).await;

    // Fail the first orders() call triggered by ReconnectCatchUp (dirty is empty).
    *st.fail_orders_remaining.lock().unwrap() = 1;
    *st.orders.lock().unwrap() = vec![common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "COMPLETE",
        "BUY",
        "LIMIT",
        "CNC",
        5,
        5,
        1500.0,
        0.0,
        1500.0,
        Some(&tag),
        None,
    )];
    st.trades_by_order.lock().unwrap().insert(
        "200001".to_string(),
        vec![common::make_trade_json(
            "T-REC-RETRY-1",
            "200001",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            5,
            1500.0,
            "2026-01-15 09:26:00",
        )],
    );

    ws.force_drop();
    // Wait for reconnect (~1s) + coalesce (200ms) + retry backoff (1s) + margin.
    let evs = drain_events(&mut rx, 3_500).await;
    assert!(
        evs.iter().any(|e| matches!(
            e,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, fills))
                if r.order_status == OrderStatus::Filled
                    && fills.len() == 1
                    && fills[0].trade_id.as_str() == "T-REC-RETRY-1"
        )),
        "expected retried catch-up fill after reconnect orders() failure: {evs:?}"
    );

    client.disconnect().await.unwrap();
}

#[rstest]
fn test_factory_resolves_account_id_reuses_session_and_shares_request_token() {
    let st = ExecMockState::default();
    let st_server = st.clone();
    // Host the mock server on its own runtime thread so block_on_nautilus_with inside
    // KiteExecutionClientFactory::create never starves the server.
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let http_url = start_exec_server(st_server).await;
            let ws = common::MockWsServer::start().await;
            addr_tx.send((http_url, ws.url.clone())).unwrap();
            std::future::pending::<()>().await;
        });
    });
    let (http_url, ws_url) = addr_rx.recv().unwrap();

    let cache = Rc::new(RefCell::new(Cache::default()));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let exec_cfg = KiteExecutionClientConfig::builder()
        .api_key(SecretString::from("test-key"))
        .api_secret(SecretString::from("test-secret"))
        .request_token(SecretString::from("req-token-shared-issue-1-2"))
        .base_url_http(http_url.clone())
        .base_url_ws(ws_url.clone())
        .exchanges(vec!["NSE".to_string()])
        .build();

    let mut exec_client = KiteExecutionClientFactory
        .create(
            TraderId::from("TRADER-001"),
            "KITE",
            &exec_cfg,
            cache.clone().into(),
            clock.clone(),
        )
        .unwrap();
    assert_eq!(exec_client.account_id().as_str(), "KITE-AB1234");
    assert_eq!(*st.session_token_count.lock().unwrap(), 1);
    assert_eq!(*st.profile_count.lock().unwrap(), 1);

    let data_cfg = KiteDataClientConfig::builder()
        .api_key(SecretString::from("test-key"))
        .api_secret(SecretString::from("test-secret"))
        .request_token(SecretString::from("req-token-shared-issue-1-2"))
        .base_url_http(http_url)
        .base_url_ws(ws_url)
        .exchanges(vec!["NSE".to_string()])
        .build();
    let mut data_client = KiteDataClientFactory
        .create("KITE", &data_cfg, cache.clone().into(), clock.clone())
        .unwrap();

    // Registering a factory-built exec client records the real account ID in cache.client_accounts.
    let mut eng = ExecutionEngine::new(clock, cache.clone(), None);
    let exec_client_for_reg = KiteExecutionClientFactory
        .create(
            TraderId::from("TRADER-001"),
            "KITE",
            &exec_cfg,
            cache.clone().into(),
            Rc::new(RefCell::new(VirtualClock::new())),
        )
        .unwrap();
    eng.register_client(exec_client_for_reg).unwrap();
    assert_eq!(
        cache
            .borrow()
            .account_id_for_client(&ClientId::from("KITE"))
            .copied(),
        Some(AccountId::from("KITE-AB1234"))
    );
    assert_eq!(*st.session_token_count.lock().unwrap(), 1);
    assert_eq!(*st.profile_count.lock().unwrap(), 2);

    // connect() reuses pre-authenticated session without repeating /user/profile or /session/token.
    let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
    let (data_tx, _data_rx) = mpsc::unbounded_channel::<DataEvent>();
    replace_exec_event_sender(exec_tx);
    replace_data_event_sender(data_tx);

    let client_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    client_rt.block_on(async {
        exec_client.connect().await.unwrap();
        assert_eq!(*st.profile_count.lock().unwrap(), 2);
        assert_eq!(*st.session_token_count.lock().unwrap(), 1);

        data_client.connect().await.unwrap();
        assert_eq!(*st.session_token_count.lock().unwrap(), 1);

        data_client.disconnect().await.unwrap();
        exec_client.disconnect().await.unwrap();
    });
}

#[tokio::test]
async fn test_empty_order_trades_for_complete_order_retries_until_fills_arrive() {
    let st = ExecMockState::default();
    *st.charges_total.lock().unwrap() = 12.5;
    *st.empty_trades_remaining.lock().unwrap() = 1;
    let http_url = start_exec_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, cache, mut rx) = setup_exec_client(&http_url, &ws.url);
    client.connect().await.unwrap();
    let _ = rx.recv().await.unwrap();

    let cid = ClientOrderId::from("O-EMPTY-TRADES-1");
    let tag = make_tag(cid);
    let order = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(cid)
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(10))
        .price(Price::from("1500.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &order);

    *st.orders.lock().unwrap() = vec![common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "COMPLETE",
        "BUY",
        "LIMIT",
        "CNC",
        10,
        10,
        1500.0,
        0.0,
        1500.0,
        Some(&tag),
        None,
    )];
    st.trades_by_order.lock().unwrap().insert(
        "200001".to_string(),
        vec![common::make_trade_json(
            "T-DELAY-1",
            "200001",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            10,
            1500.0,
            "2026-01-15 09:15:02",
        )],
    );

    client
        .submit_order(SubmitOrder::from_order(
            &order,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
        ))
        .unwrap();

    let evs = drain_events(&mut rx, 2_000).await;
    assert!(
        evs.iter()
            .all(|e| !matches!(e, ExecutionEvent::Order(OrderEventAny::Accepted(_)))),
        "empty order_trades must not finalize as plain Accepted: {evs:?}"
    );
    assert!(
        evs.iter().any(|e| matches!(
            e,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, fills))
                if r.order_status == OrderStatus::Filled
                    && fills.len() == 1
                    && fills[0].trade_id.as_str() == "T-DELAY-1"
        )),
        "expected retried fill after empty order_trades: {evs:?}"
    );

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_resting_open_order_price_and_qty_modify_emits_updated() {
    let st = ExecMockState::default();
    let http_url = start_exec_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, cache, mut rx) = setup_exec_client(&http_url, &ws.url);
    client.connect().await.unwrap();
    let _ = rx.recv().await.unwrap();

    let cid = ClientOrderId::from("O-MOD-OPEN-1");
    let tag = make_tag(cid);
    let order = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(cid)
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(10))
        .price(Price::from("1500.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &order);

    let initial_open = common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "OPEN",
        "BUY",
        "LIMIT",
        "CNC",
        10,
        0,
        1500.0,
        0.0,
        0.0,
        Some(&tag),
        None,
    );
    *st.orders.lock().unwrap() = vec![initial_open];

    client
        .submit_order(SubmitOrder::from_order(
            &order,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
        ))
        .unwrap();
    let evs = drain_events(&mut rx, 500).await;
    assert!(
        evs.iter()
            .any(|e| matches!(e, ExecutionEvent::Order(OrderEventAny::Accepted(_)))),
        "expected initial OrderAccepted: {evs:?}"
    );

    // Kite keeps status == "OPEN" and filled_quantity == 0 after modifying qty/price.
    let modified_open = common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "OPEN",
        "BUY",
        "LIMIT",
        "CNC",
        12,
        0,
        1505.0,
        0.0,
        0.0,
        Some(&tag),
        None,
    );
    *st.orders.lock().unwrap() = vec![modified_open.clone()];
    ws.send_order_update(&modified_open);

    let evs = drain_events(&mut rx, 600).await;
    assert!(
        evs.iter().any(|e| matches!(
            e,
            ExecutionEvent::Order(OrderEventAny::Updated(u))
                if u.quantity == Quantity::from(12) && u.price == Some(Price::from("1505.00"))
        )),
        "expected OrderUpdated for OPEN price/qty modification: {evs:?}"
    );

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_orders_fetch_failure_retries_dirty_fill_sync() {
    let st = ExecMockState::default();
    *st.charges_total.lock().unwrap() = 11.0;
    *st.fail_orders_remaining.lock().unwrap() = 1;
    let http_url = start_exec_server(st.clone()).await;
    let ws = common::MockWsServer::start().await;
    let (mut client, cache, mut rx) = setup_exec_client(&http_url, &ws.url);
    client.connect().await.unwrap();
    let _ = rx.recv().await.unwrap();

    let cid = ClientOrderId::from("O-ORD-FAIL-1");
    let tag = make_tag(cid);
    let order = OrderTestBuilder::new(OrderType::Limit)
        .client_order_id(cid)
        .instrument_id(InstrumentId::from("INFY.NSE"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(5))
        .price(Price::from("1500.00"))
        .time_in_force(TimeInForce::Day)
        .build();
    add_order(&cache, &order);

    *st.orders.lock().unwrap() = vec![common::make_order_json(
        "200001",
        "NSE",
        "INFY",
        408_065,
        "COMPLETE",
        "BUY",
        "LIMIT",
        "CNC",
        5,
        5,
        1500.0,
        0.0,
        1500.0,
        Some(&tag),
        None,
    )];
    st.trades_by_order.lock().unwrap().insert(
        "200001".to_string(),
        vec![common::make_trade_json(
            "T-RETRY-1",
            "200001",
            "NSE",
            "INFY",
            408_065,
            "BUY",
            "CNC",
            5,
            1500.0,
            "2026-01-15 09:30:00",
        )],
    );

    client
        .submit_order(SubmitOrder::from_order(
            &order,
            TraderId::from("TRADER-001"),
            Some(ClientId::from("KITE")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
        ))
        .unwrap();

    let evs = drain_events(&mut rx, 2_000).await;
    assert!(
        evs.iter().any(|e| matches!(
            e,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, fills))
                if r.order_status == OrderStatus::Filled
                    && fills.len() == 1
                    && fills[0].trade_id.as_str() == "T-RETRY-1"
        )),
        "expected retried fill after orders() failure: {evs:?}"
    );

    client.disconnect().await.unwrap();
}
