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

//! Shared mock Kite HTTP server, mock WebSocket ticker, and binary packet builder for tests.

#![allow(dead_code, unreachable_pub)]

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{broadcast, mpsc},
};
use tokio_tungstenite::tungstenite::Message;

pub const NSE_CSV: &str = include_str!("../../test_data/instruments_nse.csv");
pub const NFO_CSV: &str = include_str!("../../test_data/instruments_nfo.csv");
pub const BSE_CSV: &str = include_str!("../../test_data/instruments_bse.csv");
pub const BFO_CSV: &str = include_str!("../../test_data/instruments_bfo.csv");
pub const PROFILE_JSON: &str = include_str!("../../test_data/profile.json");
pub const MARGINS_JSON: &str = include_str!("../../test_data/margins.json");
pub const ERROR_ORDER_JSON: &str = include_str!("../../test_data/error_order.json");
pub const ERROR_TOKEN_JSON: &str = include_str!("../../test_data/error_token.json");

/// Starts a local WebSocket mock server capturing client text commands and broadcasting frames.
pub struct MockWsServer {
    pub url: String,
    pub received_text: Arc<Mutex<Vec<String>>>,
    pub outbound_tx: broadcast::Sender<Message>,
    pub connections: Arc<Mutex<usize>>,
    pub close_tx: mpsc::UnboundedSender<()>,
}

impl MockWsServer {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        let received_text = Arc::new(Mutex::new(Vec::new()));
        let connections = Arc::new(Mutex::new(0_usize));
        let (outbound_tx, _) = broadcast::channel::<Message>(256);
        let (close_tx, mut close_rx) = mpsc::unbounded_channel::<()>();

        let recv_clone = Arc::clone(&received_text);
        let conn_clone = Arc::clone(&connections);
        let out_clone = outbound_tx.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else { break; };
                        let Ok(ws) = tokio_tungstenite::accept_async(stream).await else { continue; };
                        *conn_clone.lock().unwrap() += 1;
                        let (mut sink, mut stream) = ws.split();
                        let mut rx = out_clone.subscribe();
                        let recv_inner = Arc::clone(&recv_clone);
                        let (conn_drop_tx, mut conn_drop_rx) = tokio::sync::oneshot::channel::<()>();
                        let drop_flag = Arc::new(Mutex::new(Some(conn_drop_tx)));
                        let drop_inner = Arc::clone(&drop_flag);
                        tokio::spawn(async move {
                            while let Some(Ok(msg)) = stream.next().await {
                                if let Message::Text(text) = msg {
                                    recv_inner.lock().unwrap().push(text.to_string());
                                }
                            }
                            if let Some(tx) = drop_inner.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                        });
                        tokio::spawn(async move {
                            loop {
                                tokio::select! {
                                    msg = rx.recv() => {
                                        match msg {
                                            Ok(frame) => {
                                                if sink.send(frame).await.is_err() {
                                                    break;
                                                }
                                            }
                                            Err(broadcast::error::RecvError::Lagged(_)) => {}
                                            Err(broadcast::error::RecvError::Closed) => break,
                                        }
                                    }
                                    _ = &mut conn_drop_rx => break,
                                }
                            }
                        });
                    }
                    _ = close_rx.recv() => break,
                }
            }
        });

        Self {
            url: format!("ws://{addr}/"),
            received_text,
            outbound_tx,
            connections,
            close_tx,
        }
    }

    pub fn send_binary(&self, frame: Vec<u8>) {
        let _ = self.outbound_tx.send(Message::Binary(frame.into()));
    }

    pub fn send_order_update(&self, order: &Value) {
        let frame = json!({ "type": "order", "data": order }).to_string();
        let _ = self.outbound_tx.send(Message::Text(frame.into()));
    }

    pub fn force_drop(&self) {
        let _ = self.outbound_tx.send(Message::Close(None));
    }

    pub fn sent_commands(&self) -> Vec<String> {
        self.received_text.lock().unwrap().clone()
    }
}

/// Encodes one or more Kite binary packets into a framed WS payload.
pub fn frame_packets(packets: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(packets.len() as u16).to_be_bytes());
    for pkt in packets {
        out.extend_from_slice(&(pkt.len() as u16).to_be_bytes());
        out.extend_from_slice(pkt);
    }
    out
}

/// Encodes an 8-byte Kite LTP packet (prices scaled by 100 for NSE/BSE/NFO/BFO).
pub fn ltp_packet(token: u32, last_price_paise: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(8);
    pkt.extend_from_slice(&token.to_be_bytes());
    pkt.extend_from_slice(&last_price_paise.to_be_bytes());
    pkt
}

/// Encodes a 44-byte Kite Quote packet (no depth, no timestamps).
pub fn quote_packet(token: u32, last_price_paise: u32, last_qty: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(44);
    pkt.extend_from_slice(&token.to_be_bytes());
    pkt.extend_from_slice(&last_price_paise.to_be_bytes());
    pkt.extend_from_slice(&last_qty.to_be_bytes());
    pkt.extend_from_slice(&last_price_paise.to_be_bytes()); // avg
    pkt.extend_from_slice(&1_000_u32.to_be_bytes()); // volume
    pkt.extend_from_slice(&500_u32.to_be_bytes()); // buy qty
    pkt.extend_from_slice(&400_u32.to_be_bytes()); // sell qty
    pkt.extend_from_slice(&last_price_paise.to_be_bytes()); // open
    pkt.extend_from_slice(&last_price_paise.to_be_bytes()); // high
    pkt.extend_from_slice(&last_price_paise.to_be_bytes()); // low
    pkt.extend_from_slice(&last_price_paise.to_be_bytes()); // close
    assert_eq!(pkt.len(), 44);
    pkt
}

/// Encodes a 184-byte Kite Full packet with 5 bid levels and 5 ask levels (prices scaled by `divisor`).
pub fn full_packet(
    token: u32,
    last_price: f64,
    exchange_time: u32,
    bids: &[(u32, f64, u16)],
    asks: &[(u32, f64, u16)],
) -> Vec<u8> {
    let divisor = match token & 0xff {
        3 => 10_000_000.0,
        6 | 12 => 10_000.0,
        _ => 100.0,
    };
    let enc = |p: f64| ((p * divisor).round() as u32).to_be_bytes();

    let mut pkt = Vec::with_capacity(184);
    pkt.extend_from_slice(&token.to_be_bytes());
    pkt.extend_from_slice(&enc(last_price));
    pkt.extend_from_slice(&10_u32.to_be_bytes()); // last_qty
    pkt.extend_from_slice(&enc(last_price)); // avg
    pkt.extend_from_slice(&1_000_u32.to_be_bytes()); // volume
    pkt.extend_from_slice(&500_u32.to_be_bytes()); // buy_qty
    pkt.extend_from_slice(&400_u32.to_be_bytes()); // sell_qty
    pkt.extend_from_slice(&enc(last_price)); // open
    pkt.extend_from_slice(&enc(last_price)); // high
    pkt.extend_from_slice(&enc(last_price)); // low
    pkt.extend_from_slice(&enc(last_price)); // close
    pkt.extend_from_slice(&exchange_time.to_be_bytes()); // last_trade_time
    pkt.extend_from_slice(&0_u32.to_be_bytes()); // oi
    pkt.extend_from_slice(&0_u32.to_be_bytes()); // oi high
    pkt.extend_from_slice(&0_u32.to_be_bytes()); // oi low
    pkt.extend_from_slice(&exchange_time.to_be_bytes()); // exchange_time

    for side in [bids, asks] {
        for i in 0..5 {
            if let Some(&(qty, price, orders)) = side.get(i) {
                pkt.extend_from_slice(&qty.to_be_bytes());
                pkt.extend_from_slice(&enc(price));
                pkt.extend_from_slice(&orders.to_be_bytes());
                pkt.extend_from_slice(&[0, 0]); // padding
            } else {
                pkt.extend_from_slice(&[0_u8; 12]);
            }
        }
    }
    assert_eq!(pkt.len(), 184);
    pkt
}

/// Builds a realistic Kite `Order` JSON object with sensible defaults.
#[allow(clippy::too_many_arguments)]
pub fn make_order_json(
    order_id: &str,
    exchange: &str,
    tradingsymbol: &str,
    instrument_token: u32,
    status: &str,
    transaction_type: &str,
    order_type: &str,
    product: &str,
    quantity: i64,
    filled_quantity: i64,
    price: f64,
    trigger_price: f64,
    average_price: f64,
    tag: Option<&str>,
    status_message: Option<&str>,
) -> Value {
    json!({
        "account_id": "AB1234",
        "placed_by": "AB1234",
        "order_id": order_id,
        "exchange_order_id": "100000000000001",
        "parent_order_id": null,
        "status": status,
        "status_message": status_message,
        "status_message_raw": status_message,
        "order_timestamp": "2026-01-15 09:15:00",
        "exchange_update_timestamp": "2026-01-15 09:15:01",
        "exchange_timestamp": "2026-01-15 09:15:01",
        "variety": "regular",
        "modified": false,
        "meta": {},
        "exchange": exchange,
        "tradingsymbol": tradingsymbol,
        "instrument_token": instrument_token,
        "order_type": order_type,
        "transaction_type": transaction_type,
        "validity": "DAY",
        "validity_ttl": null,
        "product": product,
        "quantity": quantity,
        "disclosed_quantity": 0,
        "price": price,
        "trigger_price": trigger_price,
        "average_price": average_price,
        "filled_quantity": filled_quantity,
        "pending_quantity": (quantity - filled_quantity).max(0),
        "cancelled_quantity": if status == "CANCELLED" { (quantity - filled_quantity).max(0) } else { 0 },
        "auction_number": null,
        "market_protection": null,
        "tag": tag,
        "tags": tag.map_or_default(|t| vec![t]),
        "guid": null
    })
}

/// Builds a realistic Kite `Trade` JSON object.
#[allow(clippy::too_many_arguments)]
pub fn make_trade_json(
    trade_id: &str,
    order_id: &str,
    exchange: &str,
    tradingsymbol: &str,
    instrument_token: u32,
    transaction_type: &str,
    product: &str,
    quantity: i64,
    average_price: f64,
    ts_ist: &str,
) -> Value {
    json!({
        "average_price": average_price,
        "quantity": quantity,
        "trade_id": trade_id,
        "product": product,
        "fill_timestamp": ts_ist,
        "exchange_timestamp": ts_ist,
        "exchange_order_id": "100000000000001",
        "order_id": order_id,
        "transaction_type": transaction_type,
        "tradingsymbol": tradingsymbol,
        "exchange": exchange,
        "instrument_token": instrument_token
    })
}
