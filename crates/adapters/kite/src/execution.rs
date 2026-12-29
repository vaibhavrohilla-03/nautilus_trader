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

//! Live Zerodha Kite Connect execution client, coalescing fill-sync worker, and reports.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use kiteconnect::{
    AllMargins, CloseReason, KiteConnect, KiteTicker, Order as KiteOrder, Position as KitePosition,
    TickerEvent, TickerEvents, Trade as KiteTrade, UserProfile, Variety,
};
use nautilus_common::{
    cache::CacheView,
    clients::{ExecutionClient, generate_mass_status as compose_mass_status},
    live::{
        get_runtime,
        runner::{try_get_data_event_sender, try_get_exec_event_sender},
        sender::EventSender,
    },
    messages::{
        DataEvent, ExecutionEvent,
        execution::{
            CancelAllOrders, CancelOrder, GenerateFillReports, GenerateOrderStatusReport,
            GenerateOrderStatusReports, GeneratePositionStatusReports, ModifyOrder, QueryAccount,
            QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
};
use nautilus_core::{
    DurationNanos, Params, UnixNanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_live::{
    ExecutionClientCore, ExecutionEventEmitter, execution::failure::CommandFailure,
};
use nautilus_model::{
    accounts::AccountAny,
    data::Data,
    enums::{LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce},
    events::OrderEventAny,
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, TradeId, Venue, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use tokio::{sync::mpsc, task::JoinHandle, time::Instant};

use crate::{
    common::{
        commission::{OrderChargeMetadata, compute_prefix_commissions, sort_order_trades},
        consts::{
            ACCOUNT_REFRESH_THROTTLE, AMBIGUOUS_ORDER_BACKOFF_SECS, FILL_SYNC_COALESCE,
            MAX_ORDER_MODIFICATIONS,
        },
        convert::{
            decimal_to_inr_money, f64_to_decimal, f64_to_price, ist_naive_to_unix_nanos,
            kite_f64_units_to_lots, kite_units_to_lots, make_tag, optional_positive_price,
            unix_nanos_to_ist_naive,
        },
        error::{classify_order_error, format_kite_error},
        instruments::fetch_kite_instruments,
        orders::{build_modify_order_params, build_place_order_params},
        rate::RateLimiters,
        session::ResolvedCredentials,
        symbology::{
            TokenMap, instrument_id_from_kite, is_supported_exchange, parse_exchange,
            parse_kite_order_type, parse_product, parse_transaction_type, parse_variety,
        },
    },
    config::KiteExecutionClientConfig,
    tracker::{OrderEffect, OrderStateTracker, OrderUpdateInput, map_kite_report_status},
};

const MAX_FILL_SYNC_RETRIES: u32 = 5;
const REFRESH_ALL_RETRY_KEY: &str = "__refresh_all__";
const RECONNECT_CATCH_UP_RETRY_KEY: &str = "__reconnect_catch_up__";

#[derive(Debug)]
enum FillSyncSignal {
    Dirty(String),
    RefreshAll,
    ReconnectCatchUp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OrderSnapshot {
    status: String,
    filled_units: i64,
    quantity: Option<Decimal>,
    price: Option<Decimal>,
    trigger_price: Option<Decimal>,
}

impl OrderSnapshot {
    fn from_order(order: &KiteOrder, filled_units: i64) -> Self {
        Self {
            status: order.status.clone(),
            filled_units,
            quantity: f64_to_decimal(order.quantity).ok(),
            price: f64_to_decimal(order.price).ok(),
            trigger_price: f64_to_decimal(order.trigger_price).ok(),
        }
    }
}

#[derive(Debug)]
struct ExecutionState {
    account_id: AccountId,
    token_map: TokenMap,
    cid_by_tag: HashMap<String, ClientOrderId>,
    cid_by_venue_id: HashMap<String, ClientOrderId>,
    venue_id_by_cid: HashMap<ClientOrderId, String>,
    modify_count_by_venue_id: HashMap<String, u32>,
    trackers: HashMap<ClientOrderId, OrderStateTracker>,
    order_meta: HashMap<ClientOrderId, OrderAny>,
    last_order_snapshot: HashMap<String, OrderSnapshot>,
    retry_counts: HashMap<String, u32>,
    last_account_refresh: Option<Instant>,
}

impl ExecutionState {
    fn new(account_id: AccountId) -> Self {
        Self {
            account_id,
            token_map: TokenMap::new(),
            cid_by_tag: HashMap::new(),
            cid_by_venue_id: HashMap::new(),
            venue_id_by_cid: HashMap::new(),
            modify_count_by_venue_id: HashMap::new(),
            trackers: HashMap::new(),
            order_meta: HashMap::new(),
            last_order_snapshot: HashMap::new(),
            retry_counts: HashMap::new(),
            last_account_refresh: None,
        }
    }

    fn resolve_cid_for_kite_order(&mut self, order: &KiteOrder) -> Option<ClientOrderId> {
        if let Some(cid) = self.cid_by_venue_id.get(&order.order_id).copied() {
            return Some(cid);
        }
        let matched = order
            .tag
            .as_deref()
            .and_then(|tag| self.cid_by_tag.get(tag).copied())
            .or_else(|| {
                order
                    .tags
                    .iter()
                    .find_map(|tag| self.cid_by_tag.get(tag).copied())
            });

        if let Some(cid) = matched {
            self.bind_ids(cid, &order.order_id);
        }
        matched
    }

    fn bind_ids(&mut self, cid: ClientOrderId, venue_order_id: &str) {
        if !venue_order_id.is_empty() {
            self.cid_by_venue_id.insert(venue_order_id.to_owned(), cid);
            self.venue_id_by_cid.insert(cid, venue_order_id.to_owned());
        }
    }

    fn lookup_lot_and_precision(&self, id: &InstrumentId) -> anyhow::Result<(u64, u8)> {
        let lot_size = self
            .token_map
            .lot_size_for_instrument(id)
            .ok_or_else(|| anyhow::anyhow!("Unknown Kite instrument for lot_size lookup: {id}"))?;
        let precision = self
            .token_map
            .price_precision_for_instrument(id)
            .ok_or_else(|| {
                anyhow::anyhow!("Unknown Kite instrument for price_precision lookup: {id}")
            })?;
        Ok((lot_size, precision))
    }
}

/// Multi-exchange execution client for Zerodha Kite Connect v3.
#[derive(Debug)]
pub struct KiteExecutionClient {
    core: ExecutionClientCore,
    emitter: ExecutionEventEmitter,
    clock: &'static AtomicTime,
    config: KiteExecutionClientConfig,
    credentials: ResolvedCredentials,
    rate_limiters: Arc<RateLimiters>,
    cache: CacheView,
    state: Arc<Mutex<ExecutionState>>,
    kite: Option<KiteConnect>,
    pre_authenticated: Option<(KiteConnect, UserProfile)>,
    ticker: Option<KiteTicker>,
    fill_sync_tx: Option<mpsc::UnboundedSender<FillSyncSignal>>,
    ws_task: Option<JoinHandle<()>>,
    fill_sync_task: Option<JoinHandle<()>>,
    command_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    ws_connected: Arc<AtomicBool>,
    disposed: bool,
}

impl KiteExecutionClient {
    /// Creates a disconnected [`KiteExecutionClient`].
    #[must_use]
    pub fn new(
        core: ExecutionClientCore,
        config: KiteExecutionClientConfig,
        credentials: ResolvedCredentials,
        rate_limiters: Arc<RateLimiters>,
        cache: CacheView,
    ) -> Self {
        let clock = get_atomic_clock_realtime();
        let emitter = ExecutionEventEmitter::new(
            clock,
            core.trader_id,
            core.account_id,
            core.account_type,
            core.base_currency,
        );
        let state = Arc::new(Mutex::new(ExecutionState::new(core.account_id)));
        Self {
            core,
            emitter,
            clock,
            config,
            credentials,
            rate_limiters,
            cache,
            state,
            kite: None,
            pre_authenticated: None,
            ticker: None,
            fill_sync_tx: None,
            ws_task: None,
            fill_sync_task: None,
            command_tasks: Arc::new(Mutex::new(Vec::new())),
            ws_connected: Arc::new(AtomicBool::new(false)),
            disposed: false,
        }
    }

    /// Attaches an already-authenticated Kite REST client and profile fetched during factory
    /// creation so the first `connect()` reuses them without repeating session exchange or
    /// `GET /user/profile`.
    #[must_use]
    pub fn with_authenticated_session(mut self, kite: KiteConnect, profile: UserProfile) -> Self {
        self.pre_authenticated = Some((kite, profile));
        self
    }

    /// Explicitly installs an execution event sender (useful in standalone tests outside `LiveNode`).
    pub fn set_sender(&mut self, sender: impl Into<EventSender<ExecutionEvent>>) {
        self.emitter.set_sender(sender);
    }

    fn ensure_emitter_sender(&mut self) {
        if !self.emitter.is_initialized()
            && let Some(sender) = try_get_exec_event_sender()
        {
            self.emitter.set_sender(sender);
        }
    }

    fn abort_tasks(&mut self) {
        self.ws_connected.store(false, Ordering::Release);

        if let Some(ticker) = self.ticker.take() {
            ticker.close();
        }
        self.fill_sync_tx = None;

        if let Some(handle) = self.ws_task.take() {
            handle.abort();
        }

        if let Some(handle) = self.fill_sync_task.take() {
            handle.abort();
        }
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.command_tasks.lock().expect("command_tasks lock");
            guard.drain(..).collect()
        };

        for handle in handles {
            handle.abort();
        }
    }

    fn spawn_command(&self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        let handle = get_runtime().spawn(fut);
        self.command_tasks
            .lock()
            .expect("command_tasks lock")
            .push(handle);
    }

    fn require_connected_kite(&self) -> anyhow::Result<KiteConnect> {
        self.kite
            .clone()
            .ok_or_else(|| anyhow::anyhow!("KiteExecutionClient is not connected"))
    }

    fn hydrate_from_cache(&self, account_id: AccountId) {
        let cache = self.cache.borrow();
        let orders = cache.orders(None, None, None, Some(&account_id), None);
        let mut state = self.state.lock().expect("exec state lock");

        for order_ref in orders {
            let order = order_ref.clone();
            let cid = order.client_order_id();
            let tag = make_tag(cid);
            state.cid_by_tag.insert(tag, cid);
            if let Some(venue_order_id) = order.venue_order_id() {
                state.bind_ids(cid, venue_order_id.as_str());
            }
            let tracker = state.trackers.entry(cid).or_default();
            for trade_id in order.trade_ids() {
                tracker.mark_trade_seen(trade_id.as_str());
            }

            match order.status() {
                OrderStatus::Accepted
                | OrderStatus::Triggered
                | OrderStatus::PendingUpdate
                | OrderStatus::PendingCancel
                | OrderStatus::PartiallyFilled => {
                    tracker.mark_accepted();
                }
                terminal @ (OrderStatus::Filled
                | OrderStatus::Canceled
                | OrderStatus::Expired
                | OrderStatus::Rejected
                | OrderStatus::Denied) => {
                    tracker.mark_terminal(terminal);
                }
                _ => {}
            }
            state.order_meta.insert(cid, order);
        }
    }

    fn spawn_exec_ws_consumer(
        &self,
        mut events: TickerEvents,
        fill_sync_tx: mpsc::UnboundedSender<FillSyncSignal>,
    ) -> JoinHandle<()> {
        let state = Arc::clone(&self.state);
        let ws_connected = Arc::clone(&self.ws_connected);

        get_runtime().spawn(async move {
            let mut saw_initial_connect = false;

            while let Some(event) = events.recv().await {
                match event {
                    TickerEvent::Connected => {
                        ws_connected.store(true, Ordering::Release);

                        if saw_initial_connect {
                            log::info!(
                                "Kite execution WebSocket reconnected; triggering catch-up sync"
                            );
                            let _ = fill_sync_tx.send(FillSyncSignal::ReconnectCatchUp);
                        } else {
                            saw_initial_connect = true;
                            log::info!("Kite execution WebSocket connected");
                        }
                    }
                    TickerEvent::OrderUpdate(order) => {
                        let maybe_cid = {
                            let mut guard = state.lock().expect("exec state lock");
                            guard.resolve_cid_for_kite_order(&order)
                        };

                        match maybe_cid {
                            Some(_) => {
                                let _ = fill_sync_tx.send(FillSyncSignal::Dirty(order.order_id));
                            }
                            None => {
                                log::info!(
                                    "Ignoring external Kite order update (order_id={}, symbol={}:{}, status={}); visible in reconciliation reports only",
                                    order.order_id,
                                    order.exchange,
                                    order.tradingsymbol,
                                    order.status
                                );
                            }
                        }
                    }
                    TickerEvent::InvalidOrderUpdate { error, frame } => {
                        log::error!(
                            "Invalid Kite order update frame on execution WS ({error}): {frame}; triggering reconciliation refresh"
                        );
                        let _ = fill_sync_tx.send(FillSyncSignal::RefreshAll);
                    }
                    TickerEvent::Reconnecting {
                        attempt,
                        delay,
                        reason,
                    } => {
                        ws_connected.store(false, Ordering::Release);
                        log::warn!(
                            "Kite execution WebSocket reconnecting (attempt={attempt}, delay={delay:?}): {reason}"
                        );
                    }
                    TickerEvent::Closed(reason) => {
                        ws_connected.store(false, Ordering::Release);

                        if matches!(reason, CloseReason::AuthRejected(_)) {
                            log::error!(
                                "Kite execution WebSocket closed due to auth rejection (re-authenticate daily access token): {reason}"
                            );
                        } else {
                            log::info!("Kite execution WebSocket closed: {reason}");
                        }
                        break;
                    }
                    TickerEvent::Ticks(_) | TickerEvent::Message(_) => {}
                    _ => {}
                }
            }
        })
    }

    fn spawn_fill_sync_worker(
        &self,
        kite: KiteConnect,
        mut rx: mpsc::UnboundedReceiver<FillSyncSignal>,
        tx: mpsc::UnboundedSender<FillSyncSignal>,
    ) -> JoinHandle<()> {
        let state = Arc::clone(&self.state);
        let rate_limiters = Arc::clone(&self.rate_limiters);
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let configured_exchanges = self.config.exchanges.clone();

        get_runtime().spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut dirty: HashSet<String> = HashSet::new();
                let mut refresh_all = false;
                let mut reconnect = false;
                record_signal(first, &mut dirty, &mut refresh_all, &mut reconnect);

                // Coalesce burst postbacks into a single orders() snapshot pass.
                let deadline = Instant::now() + FILL_SYNC_COALESCE;
                loop {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }

                    match tokio::time::timeout(remaining, rx.recv()).await {
                        Ok(Some(sig)) => {
                            record_signal(sig, &mut dirty, &mut refresh_all, &mut reconnect);
                        }
                        Ok(None) => return,
                        Err(_) => break,
                    }
                }

                run_fill_sync_pass(
                    &kite,
                    &rate_limiters,
                    &state,
                    &emitter,
                    clock,
                    &configured_exchanges,
                    dirty,
                    refresh_all,
                    reconnect,
                    &tx,
                )
                .await;
            }
        })
    }

    fn resolve_venue_order_id(
        &self,
        cid: ClientOrderId,
        explicit: Option<VenueOrderId>,
    ) -> Option<String> {
        if let Some(vid) = explicit {
            return Some(vid.as_str().to_owned());
        }
        {
            let guard = self.state.lock().expect("exec state lock");
            if let Some(vid) = guard.venue_id_by_cid.get(&cid) {
                return Some(vid.clone());
            }
        }
        let cache = self.cache.borrow();
        cache
            .order(&cid)
            .and_then(|o| o.venue_order_id().map(|v| v.as_str().to_owned()))
    }
}

impl Drop for KiteExecutionClient {
    fn drop(&mut self) {
        self.abort_tasks();
    }
}

fn record_signal(
    sig: FillSyncSignal,
    dirty: &mut HashSet<String>,
    refresh_all: &mut bool,
    reconnect: &mut bool,
) {
    match sig {
        FillSyncSignal::Dirty(order_id) => {
            dirty.insert(order_id);
        }
        FillSyncSignal::RefreshAll => {
            *refresh_all = true;
        }
        FillSyncSignal::ReconnectCatchUp => {
            *refresh_all = true;
            *reconnect = true;
        }
    }
}

#[expect(clippy::too_many_arguments)]
async fn run_fill_sync_pass(
    kite: &KiteConnect,
    rate_limiters: &RateLimiters,
    state: &Arc<Mutex<ExecutionState>>,
    emitter: &ExecutionEventEmitter,
    clock: &'static AtomicTime,
    configured_exchanges: &[String],
    dirty: HashSet<String>,
    refresh_all: bool,
    reconnect: bool,
    retry_tx: &mpsc::UnboundedSender<FillSyncSignal>,
) {
    rate_limiters.general.acquire().await;
    let orders = match kite.orders().await {
        Ok(orders) => orders,
        Err(e) => {
            if e.is_session_expired() {
                log::error!(
                    "Kite access token expired during fill sync; operator must re-authenticate: {}",
                    format_kite_error(&e)
                );
            } else {
                log::warn!("Kite fill sync orders() failed: {}", format_kite_error(&e));
            }

            for order_id in &dirty {
                schedule_fill_sync_retry(state, retry_tx, order_id);
            }

            if refresh_all {
                if reconnect {
                    schedule_signal_retry(
                        state,
                        retry_tx,
                        RECONNECT_CATCH_UP_RETRY_KEY,
                        FillSyncSignal::ReconnectCatchUp,
                    );
                } else {
                    schedule_signal_retry(
                        state,
                        retry_tx,
                        REFRESH_ALL_RETRY_KEY,
                        FillSyncSignal::RefreshAll,
                    );
                }
            }
            return;
        }
    };

    let mut candidates: Vec<(ClientOrderId, KiteOrder, u64, u8, i64, bool)> = Vec::new();
    let mut missing_metadata_orders: Vec<String> = Vec::new();
    {
        let mut guard = state.lock().expect("exec state lock");

        if refresh_all {
            guard.retry_counts.remove(REFRESH_ALL_RETRY_KEY);
            guard.retry_counts.remove(RECONNECT_CATCH_UP_RETRY_KEY);
        }

        for order in orders {
            if !is_supported_exchange(&order.exchange)
                || !configured_exchanges.iter().any(|ex| ex == &order.exchange)
            {
                continue;
            }
            let Some(cid) = guard.resolve_cid_for_kite_order(&order) else {
                continue;
            };
            let is_dirty = refresh_all || dirty.contains(&order.order_id);
            if !is_dirty {
                continue;
            }
            let filled_units = match f64_to_decimal(order.filled_quantity)
                .ok()
                .and_then(|d| d.to_i64())
            {
                Some(units) => units,
                None => {
                    log::error!(
                        "Invalid filled_quantity {} for Kite order_id={}",
                        order.filled_quantity,
                        order.order_id
                    );
                    continue;
                }
            };
            let snapshot = OrderSnapshot::from_order(&order, filled_units);
            let last_seen = guard.last_order_snapshot.get(&order.order_id);
            let tracker_done = guard
                .trackers
                .get(&cid)
                .is_some_and(OrderStateTracker::is_terminal);
            let tracker_filled = guard
                .trackers
                .get(&cid)
                .map_or(0, OrderStateTracker::last_filled_units);

            if !reconnect
                && tracker_done
                && filled_units <= tracker_filled
                && last_seen == Some(&snapshot)
            {
                continue;
            }

            if !reconnect && last_seen == Some(&snapshot) && filled_units == tracker_filled {
                continue;
            }

            let instrument_id = instrument_id_from_kite(&order.exchange, &order.tradingsymbol);
            let Ok((lot_size, price_precision)) = guard.lookup_lot_and_precision(&instrument_id)
            else {
                log::error!(
                    "Missing instrument metadata for {instrument_id} while syncing Kite order {}; scheduling retry",
                    order.order_id
                );
                missing_metadata_orders.push(order.order_id.clone());
                continue;
            };

            let need_trades = filled_units > 0
                && (filled_units > tracker_filled || order.status == "COMPLETE" || reconnect);
            candidates.push((
                cid,
                order,
                lot_size,
                price_precision,
                filled_units,
                need_trades,
            ));
        }
    }

    for order_id in &missing_metadata_orders {
        schedule_fill_sync_retry(state, retry_tx, order_id);
    }

    if candidates.is_empty() {
        return;
    }

    // Fetch authoritative trade legs for orders needing fill sync.
    let mut trades_by_order: HashMap<String, Vec<KiteTrade>> = HashMap::new();
    let mut metadata_by_order: HashMap<String, OrderChargeMetadata> = HashMap::new();
    let mut failed_trade_orders: HashSet<String> = HashSet::new();

    for (_cid, order, _lot_size, _prec, filled_units, need_trades) in &candidates {
        if !*need_trades {
            continue;
        }
        rate_limiters.general.acquire().await;

        match kite.order_trades(&order.order_id).await {
            Ok(mut trades) => {
                if trades.is_empty() {
                    log::warn!(
                        "Kite order_trades({}) returned empty while filled_units={filled_units}; scheduling retry",
                        order.order_id
                    );
                    failed_trade_orders.insert(order.order_id.clone());
                    continue;
                }

                if let Err(e) = sort_order_trades(&mut trades) {
                    log::warn!("Failed to sort Kite trades for {}: {e}", order.order_id);
                    failed_trade_orders.insert(order.order_id.clone());
                    continue;
                }

                match extract_order_charge_metadata(order) {
                    Ok(meta) => {
                        metadata_by_order.insert(order.order_id.clone(), meta);
                        trades_by_order.insert(order.order_id.clone(), trades);
                    }
                    Err(e) => {
                        log::warn!(
                            "Failed to build charge metadata for {}: {e}",
                            order.order_id
                        );
                        failed_trade_orders.insert(order.order_id.clone());
                    }
                }
            }
            Err(e) => {
                log::warn!(
                    "Kite order_trades({}) failed: {}",
                    order.order_id,
                    format_kite_error(&e)
                );
                failed_trade_orders.insert(order.order_id.clone());
            }
        }
    }

    // Compute telescoping prefix commissions for all fetched trade sets in one batched pass.
    let commissions_by_order = if trades_by_order.is_empty() {
        HashMap::new()
    } else {
        match compute_prefix_commissions(kite, rate_limiters, &trades_by_order, &metadata_by_order)
            .await
        {
            Ok(map) => map,
            Err(e) => {
                log::warn!(
                    "Kite /charges/orders failed during fill sync (emitting no fills this pass): {e}"
                );

                for order_id in trades_by_order.keys() {
                    failed_trade_orders.insert(order_id.clone());
                }
                HashMap::new()
            }
        }
    };

    let account_id = emitter.account_id();
    let ts_init = clock.get_time_ns();
    let mut activity_occurred = false;

    for (cid, order, lot_size, price_precision, filled_units, need_trades) in candidates {
        if failed_trade_orders.contains(&order.order_id) {
            schedule_fill_sync_retry(state, retry_tx, &order.order_id);
            continue;
        }

        let instrument_id = instrument_id_from_kite(&order.exchange, &order.tradingsymbol);
        let fills = if need_trades
            && let Some(trades) = trades_by_order.get(&order.order_id)
            && let Some(commissions) = commissions_by_order.get(&order.order_id)
        {
            let built: anyhow::Result<Vec<FillReport>> = trades
                .iter()
                .zip(commissions.iter())
                .map(|(trade, &commission)| {
                    build_fill_report(
                        account_id,
                        trade,
                        instrument_id,
                        lot_size,
                        price_precision,
                        commission,
                        Some(cid),
                        ts_init,
                    )
                })
                .collect();

            match built {
                Ok(list) => list,
                Err(e) => {
                    log::error!(
                        "Failed to convert Kite fill reports for order {}: {e}",
                        order.order_id
                    );
                    schedule_fill_sync_retry(state, retry_tx, &order.order_id);
                    continue;
                }
            }
        } else {
            Vec::new()
        };

        let qty = match kite_f64_units_to_lots(order.quantity, lot_size, order.instrument_token) {
            Ok(q) => q,
            Err(e) => {
                log::error!("Invalid order quantity for {}: {e}", order.order_id);
                continue;
            }
        };
        let price = optional_positive_price(order.price, price_precision)
            .ok()
            .flatten();
        let trigger_price = optional_positive_price(order.trigger_price, price_precision)
            .ok()
            .flatten();
        let ts_event = order_ts_last(&order).unwrap_or(ts_init);

        let (effects, order_any_opt, status_report_opt) = {
            let mut guard = state.lock().expect("exec state lock");
            guard.retry_counts.remove(&order.order_id);
            let tracker = guard.trackers.entry(cid).or_default();
            let effects = tracker.apply(OrderUpdateInput {
                status: order.status.clone(),
                status_message: order.status_message.clone(),
                quantity: qty,
                price,
                trigger_price,
                fills,
                venue_filled_units: filled_units,
            });
            guard.last_order_snapshot.insert(
                order.order_id.clone(),
                OrderSnapshot::from_order(&order, filled_units),
            );
            let order_any_opt = guard.order_meta.get(&cid).cloned();
            let status_report = build_order_status_report(
                account_id,
                &order,
                lot_size,
                price_precision,
                Some(cid),
                ts_init,
            )
            .ok();
            (effects, order_any_opt, status_report)
        };

        let has_fills = effects
            .iter()
            .any(|e| matches!(e, OrderEffect::EmitFills(_)));
        let venue_order_id = VenueOrderId::from(order.order_id.as_str());

        for effect in effects {
            match effect {
                OrderEffect::EnsureAccepted => {
                    if !has_fills {
                        if let Some(ref ord) = order_any_opt {
                            emitter.emit_order_accepted(ord, venue_order_id, ts_event);
                            activity_occurred = true;
                        } else if let Some(ref report) = status_report_opt {
                            emitter.send_order_status_report(report.clone());
                            activity_occurred = true;
                        }
                    }
                }
                OrderEffect::EmitFills(new_fills) => {
                    if let Some(ref report) = status_report_opt {
                        emitter.send_order_with_fills(report.clone(), new_fills);
                        activity_occurred = true;
                    } else {
                        for fill in new_fills {
                            emitter.send_fill_report(fill);
                        }
                        activity_occurred = true;
                    }
                }
                OrderEffect::EmitUpdated {
                    quantity,
                    price,
                    trigger_price,
                } => {
                    if let Some(ref ord) = order_any_opt {
                        emitter.emit_order_updated(
                            ord,
                            venue_order_id,
                            quantity,
                            price,
                            trigger_price,
                            None,
                            ts_event,
                        );
                        activity_occurred = true;
                    }
                }
                OrderEffect::EmitCanceled => {
                    if !has_fills && let Some(ref ord) = order_any_opt {
                        emitter.emit_order_canceled(ord, Some(venue_order_id), ts_event);
                        activity_occurred = true;
                    }
                }
                OrderEffect::EmitRejected(reason) => {
                    if let Some(ref ord) = order_any_opt {
                        emitter.emit_order_rejected(ord, &reason, ts_event, false);
                        activity_occurred = true;
                    }
                }
                OrderEffect::EmitExpired => {
                    if !has_fills && let Some(ref ord) = order_any_opt {
                        emitter.emit_order_expired(ord, Some(venue_order_id), ts_event);
                        activity_occurred = true;
                    }
                }
                OrderEffect::UnknownStatus(raw) => {
                    log::warn!(
                        "Unknown Kite order status '{raw}' for order_id={}; triggering reconciliation refresh",
                        order.order_id
                    );
                }
                OrderEffect::Ignore => {}
            }
        }
    }

    if activity_occurred {
        let should_refresh = {
            let mut guard = state.lock().expect("exec state lock");
            let now = Instant::now();
            match guard.last_account_refresh {
                Some(prev) if now.duration_since(prev) < ACCOUNT_REFRESH_THROTTLE => false,
                _ => {
                    guard.last_account_refresh = Some(now);
                    true
                }
            }
        };

        if should_refresh
            && let Err(e) =
                refresh_and_emit_account_state(kite, rate_limiters, emitter, clock).await
        {
            log::error!("Failed to refresh Kite margins after activity: {e}");
        }
    }
}

fn schedule_fill_sync_retry(
    state: &Arc<Mutex<ExecutionState>>,
    tx: &mpsc::UnboundedSender<FillSyncSignal>,
    order_id: &str,
) {
    schedule_signal_retry(
        state,
        tx,
        order_id,
        FillSyncSignal::Dirty(order_id.to_owned()),
    );
}

fn schedule_signal_retry(
    state: &Arc<Mutex<ExecutionState>>,
    tx: &mpsc::UnboundedSender<FillSyncSignal>,
    retry_key: &str,
    signal: FillSyncSignal,
) {
    let attempt = {
        let mut guard = state.lock().expect("exec state lock");
        let count = guard.retry_counts.entry(retry_key.to_owned()).or_insert(0);
        *count += 1;
        *count
    };

    if attempt > MAX_FILL_SYNC_RETRIES {
        log::error!(
            "Exhausted fill-sync retries for Kite sync key={retry_key}; periodic reconciliation must recover"
        );
        return;
    }
    let tx = tx.clone();

    get_runtime().spawn(async move {
        tokio::time::sleep(Duration::from_secs(u64::from(attempt))).await;
        let _ = tx.send(signal);
    });
}

fn extract_order_charge_metadata(order: &KiteOrder) -> anyhow::Result<OrderChargeMetadata> {
    Ok(OrderChargeMetadata {
        exchange: parse_exchange(&order.exchange)?,
        tradingsymbol: order.tradingsymbol.clone(),
        transaction_type: parse_transaction_type(&order.transaction_type)?,
        variety: parse_variety(&order.variety)?,
        product: parse_product(&order.product)?,
        order_type: parse_kite_order_type(&order.order_type)?,
    })
}

fn build_account_balance(margins: &AllMargins) -> anyhow::Result<AccountBalance> {
    let net_dec = f64_to_decimal(margins.equity.net)?;
    let debits_dec = f64_to_decimal(margins.equity.utilised.debits)?;
    let locked_dec = if debits_dec > Decimal::ZERO {
        debits_dec
    } else {
        Decimal::ZERO
    };
    let free = decimal_to_inr_money(net_dec)?;
    let locked = decimal_to_inr_money(locked_dec)?;
    let total = free
        .checked_add(locked)
        .ok_or_else(|| anyhow::anyhow!("INR AccountBalance total overflow"))?;
    AccountBalance::new_checked(total, locked, free)
        .map_err(|e| anyhow::anyhow!("Invalid Kite AccountBalance: {e}"))
}

async fn refresh_and_emit_account_state(
    kite: &KiteConnect,
    rate_limiters: &RateLimiters,
    emitter: &ExecutionEventEmitter,
    clock: &'static AtomicTime,
) -> anyhow::Result<()> {
    rate_limiters.general.acquire().await;
    let margins = kite
        .margins()
        .await
        .map_err(|e| anyhow::anyhow!("Failed to fetch Kite margins: {}", format_kite_error(&e)))?;
    let balance = build_account_balance(&margins)?;
    let ts_event = clock.get_time_ns();
    emitter.try_emit_account_state(vec![balance], Vec::new(), true, ts_event, None)?;
    Ok(())
}

fn order_ts_last(order: &KiteOrder) -> anyhow::Result<UnixNanos> {
    let dt = order
        .exchange_update_timestamp
        .or(order.exchange_timestamp)
        .unwrap_or(order.order_timestamp);
    ist_naive_to_unix_nanos(dt)
}

fn build_order_status_report(
    account_id: AccountId,
    order: &KiteOrder,
    lot_size: u64,
    price_precision: u8,
    client_order_id: Option<ClientOrderId>,
    ts_init: UnixNanos,
) -> anyhow::Result<OrderStatusReport> {
    let instrument_id = instrument_id_from_kite(&order.exchange, &order.tradingsymbol);
    let side = match parse_transaction_type(&order.transaction_type)? {
        kiteconnect::TransactionType::Buy => OrderSide::Buy,
        kiteconnect::TransactionType::Sell => OrderSide::Sell,
        _ => anyhow::bail!(
            "Unsupported Kite transaction_type '{}'",
            order.transaction_type
        ),
    };
    let order_type = match order.order_type.as_str() {
        "MARKET" => OrderType::Market,
        "LIMIT" => OrderType::Limit,
        "SL-M" => OrderType::StopMarket,
        "SL" => OrderType::StopLimit,
        other => anyhow::bail!("Unsupported Kite order_type '{other}' in status report"),
    };
    let time_in_force = match order.validity.as_str() {
        "IOC" => TimeInForce::Ioc,
        _ => TimeInForce::Day,
    };
    let quantity = kite_f64_units_to_lots(order.quantity, lot_size, order.instrument_token)?;
    let filled_qty =
        kite_f64_units_to_lots(order.filled_quantity, lot_size, order.instrument_token)?;
    let order_status = map_kite_report_status(&order.status, filled_qty, quantity);
    let ts_accepted = ist_naive_to_unix_nanos(order.order_timestamp)?;
    let ts_last = order_ts_last(order)?;

    let mut report = OrderStatusReport::new(
        account_id,
        instrument_id,
        client_order_id,
        VenueOrderId::from(order.order_id.as_str()),
        Some(side),
        order_type,
        time_in_force,
        order_status,
        quantity,
        filled_qty,
        ts_accepted,
        ts_last,
        ts_init,
        None,
    );
    report.price = optional_positive_price(order.price, price_precision)?;
    report.trigger_price = optional_positive_price(order.trigger_price, price_precision)?;
    if order.average_price > 0.0 {
        report.avg_px = Some(f64_to_decimal(order.average_price)?);
    }

    if matches!(order_status, OrderStatus::Canceled | OrderStatus::Rejected) {
        report.cancel_reason = order.status_message.clone();
    }
    Ok(report)
}

#[expect(clippy::too_many_arguments)]
fn build_fill_report(
    account_id: AccountId,
    trade: &KiteTrade,
    instrument_id: InstrumentId,
    lot_size: u64,
    price_precision: u8,
    commission: Money,
    client_order_id: Option<ClientOrderId>,
    ts_init: UnixNanos,
) -> anyhow::Result<FillReport> {
    let order_side = match parse_transaction_type(&trade.transaction_type)? {
        kiteconnect::TransactionType::Buy => OrderSide::Buy,
        kiteconnect::TransactionType::Sell => OrderSide::Sell,
        _ => anyhow::bail!(
            "Unsupported Kite transaction_type '{}'",
            trade.transaction_type
        ),
    };
    let last_qty = kite_f64_units_to_lots(trade.quantity, lot_size, trade.instrument_token)?;
    let last_px = f64_to_price(trade.average_price, price_precision)?;
    let ts_event = ist_naive_to_unix_nanos(trade.exchange_timestamp)
        .or_else(|_| ist_naive_to_unix_nanos(trade.fill_timestamp))?;

    Ok(FillReport::new(
        account_id,
        instrument_id,
        VenueOrderId::from(trade.order_id.as_str()),
        TradeId::from(trade.trade_id.as_str()),
        order_side,
        last_qty,
        last_px,
        commission,
        LiquiditySide::NoLiquiditySide,
        client_order_id,
        None,
        ts_event,
        ts_init,
        None,
    ))
}

fn build_position_status_report(
    account_id: AccountId,
    pos: &KitePosition,
    lot_size: u64,
    ts_init: UnixNanos,
) -> anyhow::Result<PositionStatusReport> {
    let instrument_id = instrument_id_from_kite(&pos.exchange, &pos.tradingsymbol);
    let abs_units = pos.quantity.unsigned_abs();
    let abs_i64 = i64::try_from(abs_units).map_err(|_| {
        anyhow::anyhow!(
            "Position quantity overflow for Kite instrument_token {}",
            pos.instrument_token
        )
    })?;
    let quantity = kite_units_to_lots(abs_i64, lot_size, pos.instrument_token)?;
    let side = match pos.quantity.cmp(&0) {
        std::cmp::Ordering::Greater => PositionSide::Long,
        std::cmp::Ordering::Less => PositionSide::Short,
        std::cmp::Ordering::Equal => PositionSide::Flat,
    };
    let avg_px_open = if pos.quantity != 0 && pos.average_price > 0.0 {
        Some(f64_to_decimal(pos.average_price)?)
    } else {
        None
    };

    Ok(PositionStatusReport::new(
        account_id,
        instrument_id,
        side,
        quantity,
        ts_init,
        ts_init,
        None,
        None,
        avg_px_open,
    ))
}

#[async_trait(?Send)]
impl ExecutionClient for KiteExecutionClient {
    fn is_connected(&self) -> bool {
        self.core.is_connected() && self.ws_connected.load(Ordering::Acquire)
    }

    fn client_id(&self) -> ClientId {
        self.core.client_id
    }

    fn account_id(&self) -> AccountId {
        self.core.account_id
    }

    fn venue(&self) -> Venue {
        self.core.venue
    }

    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }

    fn handles_order_venue(&self, venue: Venue) -> bool {
        self.config.exchanges.iter().any(|ex| ex == venue.as_str())
    }

    fn requires_authoritative_fills(&self) -> bool {
        true
    }

    fn retain_unresolved_submissions(&self) -> bool {
        true
    }

    fn provides_bulk_position_coverage(&self, _instrument_id: InstrumentId) -> bool {
        false
    }

    fn calculate_commission(
        &self,
        _instrument: &InstrumentAny,
        _last_qty: Quantity,
        _last_px: Price,
        _liquidity_side: LiquiditySide,
    ) -> anyhow::Result<Option<Money>> {
        anyhow::bail!(
            "Kite does not allow inferred fill commissions; authoritative fills via /charges/orders are required"
        )
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.emitter
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.disposed, "KiteExecutionClient has been disposed");
        self.ensure_emitter_sender();
        anyhow::ensure!(
            self.emitter.is_initialized(),
            "KiteExecutionClient execution sender is not initialized"
        );
        self.core.set_started();
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.core.set_disconnected();
        self.core.set_stopped();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        let mut guard = self.state.lock().expect("exec state lock");
        *guard = ExecutionState::new(self.core.account_id);
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        self.disposed = true;
        Ok(())
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.disposed, "KiteExecutionClient has been disposed");

        if self.core.is_connected() && self.ws_task.as_ref().is_some_and(|h| !h.is_finished()) {
            return Ok(());
        }

        if self.ws_task.is_some() || self.ticker.is_some() || self.fill_sync_task.is_some() {
            self.abort_tasks();
            self.core.set_disconnected();
        }
        self.ensure_emitter_sender();
        anyhow::ensure!(
            self.emitter.is_initialized(),
            "KiteExecutionClient execution sender is not initialized"
        );

        let (kite, profile) = if let Some((kite, profile)) = self.pre_authenticated.take() {
            (kite, profile)
        } else {
            let kite = self.credentials.connect_client().await?;
            self.rate_limiters.general.acquire().await;
            let profile = kite.profile().await.map_err(|e| {
                anyhow::anyhow!(
                    "Failed to fetch Kite user profile: {}",
                    format_kite_error(&e)
                )
            })?;
            (kite, profile)
        };
        let account_id = AccountId::from(format!("KITE-{}", profile.user_id));
        anyhow::ensure!(
            account_id == self.core.account_id,
            "Kite profile account_id {account_id} does not match registered client account_id {}",
            self.core.account_id
        );
        log::info!(
            "Connected Kite execution client for user_id={} account_id={account_id}",
            profile.user_id
        );

        for exchange in &self.config.exchanges {
            if !profile.exchanges.is_empty() && !profile.exchanges.iter().any(|ex| ex == exchange) {
                log::warn!(
                    "Kite profile for {} does not list configured exchange {exchange} (enabled: {:?})",
                    profile.user_id,
                    profile.exchanges
                );
            }
        }

        // Collect in-scope instruments present in orders/positions for CSV fallback resolution.
        let mut required_ids = HashSet::new();
        self.rate_limiters.general.acquire().await;

        match kite.orders().await {
            Ok(orders) => {
                for order in orders {
                    if is_supported_exchange(&order.exchange)
                        && self.config.exchanges.contains(&order.exchange)
                    {
                        required_ids.insert(instrument_id_from_kite(
                            &order.exchange,
                            &order.tradingsymbol,
                        ));
                    }
                }
            }
            Err(e) => {
                log::warn!(
                    "Failed to fetch Kite orders() for startup instrument discovery: {}",
                    format_kite_error(&e)
                );
            }
        }
        self.rate_limiters.general.acquire().await;

        match kite.positions().await {
            Ok(positions) => {
                for pos in positions.net {
                    if is_supported_exchange(&pos.exchange)
                        && self.config.exchanges.contains(&pos.exchange)
                    {
                        required_ids
                            .insert(instrument_id_from_kite(&pos.exchange, &pos.tradingsymbol));
                    }
                }
            }
            Err(e) => {
                log::warn!(
                    "Failed to fetch Kite positions() for startup instrument discovery: {}",
                    format_kite_error(&e)
                );
            }
        }

        let ts_init = self.clock.get_time_ns();
        let (instruments, token_map) = fetch_kite_instruments(
            &kite,
            &self.rate_limiters,
            &self.config.exchanges,
            &required_ids,
            ts_init,
        )
        .await?;
        self.state.lock().expect("exec state lock").token_map = token_map;

        if let Some(data_sender) = try_get_data_event_sender() {
            for instrument in instruments {
                let _ = data_sender.send(DataEvent::Data(Data::Instrument(Box::new(instrument))));
            }
        }

        self.hydrate_from_cache(account_id);

        // Fail connect if initial margins cannot be loaded (never emit zero balances).
        refresh_and_emit_account_state(&kite, &self.rate_limiters, &self.emitter, self.clock)
            .await?;
        self.state
            .lock()
            .expect("exec state lock")
            .last_account_refresh = Some(Instant::now());

        let (fill_sync_tx, fill_sync_rx) = mpsc::unbounded_channel();
        let fill_sync_task =
            self.spawn_fill_sync_worker(kite.clone(), fill_sync_rx, fill_sync_tx.clone());

        let ws_url = self.credentials.ticker_url()?;
        let (ticker, events) = kite.ticker().url(ws_url).spawn().map_err(|e| {
            anyhow::anyhow!(
                "Failed to spawn Kite execution ticker: {}",
                format_kite_error(&e)
            )
        })?;
        let ws_task = self.spawn_exec_ws_consumer(events, fill_sync_tx.clone());

        self.kite = Some(kite);
        self.ticker = Some(ticker);
        self.fill_sync_tx = Some(fill_sync_tx);
        self.fill_sync_task = Some(fill_sync_task);
        self.ws_task = Some(ws_task);
        self.core.set_connected();
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.core.set_disconnected();
        Ok(())
    }

    fn on_instrument(&mut self, instrument: InstrumentAny) {
        if !self.handles_order_venue(instrument.id().venue) {
            return;
        }

        if let Some(token) = instrument
            .info()
            .and_then(|info| info.get("instrument_token"))
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            && let Ok(lot_size) = crate::common::convert::instrument_lot_size_units(&instrument)
        {
            let mut guard = self.state.lock().expect("exec state lock");
            let _ = guard.token_map.insert(
                token,
                instrument.id().venue.as_str(),
                instrument.id().symbol.as_str(),
                &instrument,
                lot_size,
            );
        }
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let lot_size = {
            let guard = self.state.lock().expect("exec state lock");
            guard
                .token_map
                .lot_size_for_instrument(&order.instrument_id())
        };
        let Some(lot_size) = lot_size else {
            self.emitter.emit_order_denied(
                &order,
                &format!("Unknown Kite instrument: {}", order.instrument_id()),
            );
            return Ok(());
        };

        let params = match build_place_order_params(
            &order,
            &self.config.exchanges,
            &self.config.equity_product,
            &self.config.derivative_product,
            lot_size,
        ) {
            Ok(params) => params,
            Err(e) => {
                self.emitter.emit_order_denied(&order, &e.to_string());
                return Ok(());
            }
        };

        let kite = match self.require_connected_kite() {
            Ok(kite) => kite,
            Err(e) => {
                self.emitter.emit_order_denied(&order, &e.to_string());
                return Ok(());
            }
        };

        let cid = order.client_order_id();
        let tag = make_tag(cid);
        {
            let mut guard = self.state.lock().expect("exec state lock");
            guard.cid_by_tag.insert(tag.clone(), cid);
            guard.order_meta.insert(cid, order.clone());
            guard.trackers.entry(cid).or_default();
        }
        self.emitter.emit_order_submitted(&order);

        let rate_limiters = Arc::clone(&self.rate_limiters);
        let state = Arc::clone(&self.state);
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let fill_sync_tx = self.fill_sync_tx.clone();

        self.spawn_command(async move {
            rate_limiters.orders.acquire().await;
            let result = kite.place_order(Variety::Regular, params).await;
            match result {
                Ok(resp) => {
                    if resp.order_id.trim().is_empty() || !resp.children.is_empty() {
                        log::warn!(
                            "Ambiguous Kite place_order response for {cid} (tag={tag}, order_id='{}', children={})",
                            resp.order_id,
                            resp.children.len()
                        );
                        resolve_ambiguous_submit(kite, rate_limiters, state, fill_sync_tx, cid, tag)
                            .await;
                        return;
                    }
                    // Kite POST /orders returns order_id upon OMS queueing (before exchange ack or RMS reject).
                    // Bind IDs here and let the fill-sync worker emit OrderAccepted / OrderRejected from venue status.
                    {
                        let mut guard = state.lock().expect("exec state lock");
                        guard.bind_ids(cid, &resp.order_id);
                    }

                    if let Some(tx) = fill_sync_tx {
                        let _ = tx.send(FillSyncSignal::Dirty(resp.order_id));
                    }
                }
                Err(e) => match classify_order_error(&e) {
                    CommandFailure::NotSent(reason) | CommandFailure::VenueRejected(reason) => {
                        if e.is_session_expired() {
                            log::error!(
                                "Kite access token expired on submit {cid}; operator must re-authenticate"
                            );
                        }
                        {
                            let mut guard = state.lock().expect("exec state lock");
                            guard
                                .trackers
                                .entry(cid)
                                .or_default()
                                .mark_terminal(OrderStatus::Rejected);
                        }
                        emitter.emit_order_rejected(&order, &reason, clock.get_time_ns(), false);
                    }
                    CommandFailure::Ambiguous(reason) => {
                        log::warn!(
                            "Ambiguous Kite place_order failure for {cid} (tag={tag}): {reason}; never emitting OrderRejected, starting bounded lookup"
                        );
                        resolve_ambiguous_submit(kite, rate_limiters, state, fill_sync_tx, cid, tag)
                            .await;
                    }
                },
            }
        });

        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        for init in &cmd.order_inits {
            if let Ok(order) = self.core.get_order(&init.client_order_id) {
                self.emitter.emit_order_denied(
                    &order,
                    "Order lists/brackets are not supported on Kite Connect regular variety",
                );
            } else {
                let order =
                    OrderAny::from_events(vec![OrderEventAny::Initialized(init.clone())])
                        .map_err(|e| anyhow::anyhow!("Failed to build OrderAny for denial: {e}"))?;
                self.emitter.emit_order_denied(
                    &order,
                    "Order lists/brackets are not supported on Kite Connect regular variety",
                );
            }
        }
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let ts_now = self.clock.get_time_ns();
        let Some(venue_order_id) =
            self.resolve_venue_order_id(cmd.client_order_id, cmd.venue_order_id)
        else {
            self.emitter.emit_order_modify_denied_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                None,
                "Cannot modify Kite order: venue_order_id is unknown",
                ts_now,
                Some(cmd.command_id),
            );
            return Ok(());
        };

        let lot_size = {
            let guard = self.state.lock().expect("exec state lock");
            guard.token_map.lot_size_for_instrument(&cmd.instrument_id)
        };
        let Some(lot_size) = lot_size else {
            self.emitter.emit_order_modify_denied_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                Some(VenueOrderId::from(venue_order_id.as_str())),
                &format!("Unknown Kite instrument: {}", cmd.instrument_id),
                ts_now,
                Some(cmd.command_id),
            );
            return Ok(());
        };

        let params = match build_modify_order_params(&cmd, lot_size) {
            Ok(params) => params,
            Err(e) => {
                self.emitter.emit_order_modify_denied_event(
                    cmd.strategy_id,
                    cmd.instrument_id,
                    cmd.client_order_id,
                    Some(VenueOrderId::from(venue_order_id.as_str())),
                    &e.to_string(),
                    ts_now,
                    Some(cmd.command_id),
                );
                return Ok(());
            }
        };

        let kite = match self.require_connected_kite() {
            Ok(kite) => kite,
            Err(e) => {
                self.emitter.emit_order_modify_denied_event(
                    cmd.strategy_id,
                    cmd.instrument_id,
                    cmd.client_order_id,
                    Some(VenueOrderId::from(venue_order_id.as_str())),
                    &e.to_string(),
                    ts_now,
                    Some(cmd.command_id),
                );
                return Ok(());
            }
        };

        let limit_reached = {
            let mut guard = self.state.lock().expect("exec state lock");
            let count = guard
                .modify_count_by_venue_id
                .entry(venue_order_id.clone())
                .or_insert(0);

            if *count >= MAX_ORDER_MODIFICATIONS {
                true
            } else {
                *count += 1;
                false
            }
        };

        if limit_reached {
            self.emitter.emit_order_modify_denied_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                Some(VenueOrderId::from(venue_order_id.as_str())),
                "Kite maximum of 25 modifications per order reached",
                ts_now,
                Some(cmd.command_id),
            );
            return Ok(());
        }

        let rate_limiters = Arc::clone(&self.rate_limiters);
        let state = Arc::clone(&self.state);
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let fill_sync_tx = self.fill_sync_tx.clone();

        self.spawn_command(async move {
            rate_limiters.general.acquire().await;

            match kite
                .modify_order(Variety::Regular, &venue_order_id, params)
                .await
            {
                Ok(_) => {
                    if let Some(tx) = fill_sync_tx {
                        let _ = tx.send(FillSyncSignal::Dirty(venue_order_id));
                    }
                }
                Err(e) => {
                    let vid = Some(VenueOrderId::from(venue_order_id.as_str()));

                    match classify_order_error(&e) {
                        CommandFailure::NotSent(reason) => {
                            {
                                let mut guard = state.lock().expect("exec state lock");

                                if let Some(count) =
                                    guard.modify_count_by_venue_id.get_mut(&venue_order_id)
                                {
                                    *count = count.saturating_sub(1);
                                }
                            }
                            emitter.emit_order_modify_denied_event(
                                cmd.strategy_id,
                                cmd.instrument_id,
                                cmd.client_order_id,
                                vid,
                                &reason,
                                clock.get_time_ns(),
                                Some(cmd.command_id),
                            );
                        }
                        CommandFailure::VenueRejected(reason) => {
                            emitter.emit_order_modify_rejected_event(
                                cmd.strategy_id,
                                cmd.instrument_id,
                                cmd.client_order_id,
                                vid,
                                &reason,
                                clock.get_time_ns(),
                                Some(cmd.command_id),
                            );

                            if let Some(tx) = fill_sync_tx {
                                let _ = tx.send(FillSyncSignal::Dirty(venue_order_id));
                            }
                        }
                        CommandFailure::Ambiguous(reason) => {
                            log::warn!(
                                "Ambiguous Kite modify_order failure for {venue_order_id}: {reason}; scheduling refresh"
                            );

                            if let Some(tx) = fill_sync_tx {
                                let _ = tx.send(FillSyncSignal::Dirty(venue_order_id));
                            }
                        }
                    }
                }
            }
        });

        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let ts_now = self.clock.get_time_ns();
        let Some(venue_order_id) =
            self.resolve_venue_order_id(cmd.client_order_id, cmd.venue_order_id)
        else {
            self.emitter.emit_order_cancel_denied_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                None,
                "Cannot cancel Kite order: venue_order_id is unknown",
                ts_now,
                Some(cmd.command_id),
            );
            return Ok(());
        };

        let kite = match self.require_connected_kite() {
            Ok(kite) => kite,
            Err(e) => {
                self.emitter.emit_order_cancel_denied_event(
                    cmd.strategy_id,
                    cmd.instrument_id,
                    cmd.client_order_id,
                    Some(VenueOrderId::from(venue_order_id.as_str())),
                    &e.to_string(),
                    ts_now,
                    Some(cmd.command_id),
                );
                return Ok(());
            }
        };

        let rate_limiters = Arc::clone(&self.rate_limiters);
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let fill_sync_tx = self.fill_sync_tx.clone();

        self.spawn_command(async move {
            rate_limiters.general.acquire().await;

            match kite
                .cancel_order(Variety::Regular, &venue_order_id, None)
                .await
            {
                Ok(_) => {
                    if let Some(tx) = fill_sync_tx {
                        let _ = tx.send(FillSyncSignal::Dirty(venue_order_id));
                    }
                }
                Err(e) => {
                    let vid = Some(VenueOrderId::from(venue_order_id.as_str()));

                    match classify_order_error(&e) {
                        CommandFailure::NotSent(reason) => {
                            emitter.emit_order_cancel_denied_event(
                                cmd.strategy_id,
                                cmd.instrument_id,
                                cmd.client_order_id,
                                vid,
                                &reason,
                                clock.get_time_ns(),
                                Some(cmd.command_id),
                            );
                        }
                        CommandFailure::VenueRejected(reason) => {
                            emitter.emit_order_cancel_rejected_event(
                                cmd.strategy_id,
                                cmd.instrument_id,
                                cmd.client_order_id,
                                vid,
                                &reason,
                                clock.get_time_ns(),
                                Some(cmd.command_id),
                            );
                            // Refresh so already-filled / already-cancelled state converges.
                            if let Some(tx) = fill_sync_tx {
                                let _ = tx.send(FillSyncSignal::Dirty(venue_order_id));
                            }
                        }
                        CommandFailure::Ambiguous(reason) => {
                            log::warn!(
                                "Ambiguous Kite cancel_order failure for {venue_order_id}: {reason}; scheduling refresh"
                            );

                            if let Some(tx) = fill_sync_tx {
                                let _ = tx.send(FillSyncSignal::Dirty(venue_order_id));
                            }
                        }
                    }
                }
            }
        });

        Ok(())
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let kite = self.require_connected_kite()?;
        let rate_limiters = Arc::clone(&self.rate_limiters);
        let state = Arc::clone(&self.state);
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let configured_exchanges = self.config.exchanges.clone();
        let fill_sync_tx = self.fill_sync_tx.clone();

        self.spawn_command(async move {
            rate_limiters.general.acquire().await;
            let orders = match kite.orders().await {
                Ok(orders) => orders,
                Err(e) => {
                    log::error!(
                        "Kite cancel_all_orders failed fetching orders(): {}",
                        format_kite_error(&e)
                    );
                    return;
                }
            };

            for order in orders {
                if !is_supported_exchange(&order.exchange)
                    || !configured_exchanges.iter().any(|ex| ex == &order.exchange)
                {
                    continue;
                }
                let inst_id = instrument_id_from_kite(&order.exchange, &order.tradingsymbol);
                if inst_id != cmd.instrument_id {
                    continue;
                }

                if let Some(side_filter) = cmd.order_side {
                    let order_side = match order.transaction_type.as_str() {
                        "BUY" => OrderSide::Buy,
                        "SELL" => OrderSide::Sell,
                        _ => continue,
                    };

                    if order_side != side_filter {
                        continue;
                    }
                }

                if matches!(
                    order.status.as_str(),
                    "COMPLETE" | "CANCELLED" | "REJECTED" | "LAPSED"
                ) {
                    continue;
                }

                rate_limiters.general.acquire().await;

                match kite
                    .cancel_order(Variety::Regular, &order.order_id, None)
                    .await
                {
                    Ok(_) => {
                        if let Some(ref tx) = fill_sync_tx {
                            let _ = tx.send(FillSyncSignal::Dirty(order.order_id.clone()));
                        }
                    }
                    Err(e) => {
                        let cid_opt = {
                            let mut guard = state.lock().expect("exec state lock");
                            guard.resolve_cid_for_kite_order(&order)
                        };
                        let failure = classify_order_error(&e);
                        log::warn!(
                            "Kite cancel_all_orders cancel({}) failed: {failure:?}",
                            order.order_id
                        );

                        if let Some(cid) = cid_opt {
                            let vid = Some(VenueOrderId::from(order.order_id.as_str()));

                            match failure {
                                CommandFailure::NotSent(reason) => {
                                    emitter.emit_order_cancel_denied_event(
                                        cmd.strategy_id,
                                        inst_id,
                                        cid,
                                        vid,
                                        &reason,
                                        clock.get_time_ns(),
                                        Some(cmd.command_id),
                                    );
                                }
                                CommandFailure::VenueRejected(reason) => {
                                    emitter.emit_order_cancel_rejected_event(
                                        cmd.strategy_id,
                                        inst_id,
                                        cid,
                                        vid,
                                        &reason,
                                        clock.get_time_ns(),
                                        Some(cmd.command_id),
                                    );
                                }
                                CommandFailure::Ambiguous(_) => {}
                            }
                        }

                        if let Some(ref tx) = fill_sync_tx {
                            let _ = tx.send(FillSyncSignal::Dirty(order.order_id));
                        }
                    }
                }
            }
        });

        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        let kite = self.require_connected_kite()?;
        let rate_limiters = Arc::clone(&self.rate_limiters);
        let emitter = self.emitter.clone();
        let clock = self.clock;
        self.spawn_command(async move {
            if let Err(e) =
                refresh_and_emit_account_state(&kite, &rate_limiters, &emitter, clock).await
            {
                log::error!("Kite query_account failed: {e}");
            }
        });
        Ok(())
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        let kite = self.require_connected_kite()?;
        let rate_limiters = Arc::clone(&self.rate_limiters);
        let state = Arc::clone(&self.state);
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let known_vid = self.resolve_venue_order_id(cmd.client_order_id, cmd.venue_order_id);

        self.spawn_command(async move {
            rate_limiters.general.acquire().await;
            let orders = match kite.orders().await {
                Ok(orders) => orders,
                Err(e) => {
                    log::error!(
                        "Kite query_order failed for {}: {}",
                        cmd.client_order_id,
                        format_kite_error(&e)
                    );
                    return;
                }
            };
            let target_tag = make_tag(cmd.client_order_id);
            let matched = orders.into_iter().find(|order| {
                if let Some(ref vid) = known_vid
                    && &order.order_id == vid
                {
                    return true;
                }
                order.tag.as_deref() == Some(target_tag.as_str())
                    || order.tags.iter().any(|t| t == &target_tag)
            });
            let Some(order) = matched else {
                log::warn!(
                    "Kite query_order found no matching order for {}",
                    cmd.client_order_id
                );
                return;
            };
            let instrument_id = instrument_id_from_kite(&order.exchange, &order.tradingsymbol);
            let (account_id, lot_size, precision) = {
                let mut guard = state.lock().expect("exec state lock");
                guard.bind_ids(cmd.client_order_id, &order.order_id);
                match guard.lookup_lot_and_precision(&instrument_id) {
                    Ok((lot, prec)) => (guard.account_id, lot, prec),
                    Err(e) => {
                        log::error!("Kite query_order metadata lookup failed: {e}");
                        return;
                    }
                }
            };

            match build_order_status_report(
                account_id,
                &order,
                lot_size,
                precision,
                Some(cmd.client_order_id),
                clock.get_time_ns(),
            ) {
                Ok(report) => emitter.send_order_status_report(report),
                Err(e) => log::error!("Kite query_order report mapping failed: {e}"),
            }
        });
        Ok(())
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let kite = self.require_connected_kite()?;
        self.rate_limiters.general.acquire().await;
        let orders = kite.orders().await.map_err(|e| {
            anyhow::anyhow!("Failed to fetch Kite orders(): {}", format_kite_error(&e))
        })?;

        let target_tag = cmd.client_order_id.map(make_tag);
        let matched = orders.into_iter().find(|order| {
            if let Some(vid) = cmd.venue_order_id
                && order.order_id == vid.as_str()
            {
                return true;
            }

            if let Some(ref tag) = target_tag
                && (order.tag.as_deref() == Some(tag.as_str())
                    || order.tags.iter().any(|t| t == tag))
            {
                return true;
            }
            false
        });
        let Some(order) = matched else {
            return Ok(None);
        };

        if !self.config.exchanges.iter().any(|ex| ex == &order.exchange) {
            return Ok(None);
        }
        let instrument_id = instrument_id_from_kite(&order.exchange, &order.tradingsymbol);
        if let Some(filter_id) = cmd.instrument_id
            && filter_id != instrument_id
        {
            return Ok(None);
        }

        let (account_id, cid, lot_size, precision) = {
            let mut guard = self.state.lock().expect("exec state lock");
            let cid = guard.resolve_cid_for_kite_order(&order);
            let (lot_size, precision) = guard.lookup_lot_and_precision(&instrument_id)?;
            (guard.account_id, cid, lot_size, precision)
        };
        let report = build_order_status_report(
            account_id,
            &order,
            lot_size,
            precision,
            cid,
            self.clock.get_time_ns(),
        )?;
        Ok(Some(report))
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let kite = self.require_connected_kite()?;
        self.rate_limiters.general.acquire().await;
        let orders = kite.orders().await.map_err(|e| {
            anyhow::anyhow!("Failed to fetch Kite orders(): {}", format_kite_error(&e))
        })?;

        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::new();

        for order in orders {
            if !self.config.exchanges.iter().any(|ex| ex == &order.exchange) {
                continue;
            }
            let instrument_id = instrument_id_from_kite(&order.exchange, &order.tradingsymbol);
            if let Some(filter_id) = cmd.instrument_id
                && filter_id != instrument_id
            {
                continue;
            }

            if cmd.open_only
                && matches!(
                    order.status.as_str(),
                    "COMPLETE" | "CANCELLED" | "REJECTED" | "LAPSED"
                )
            {
                continue;
            }
            let ts_last = order_ts_last(&order)?;

            if let Some(start) = cmd.start
                && ts_last < start
            {
                continue;
            }

            if let Some(end) = cmd.end
                && ts_last > end
            {
                continue;
            }

            let (account_id, cid, lot_size, precision) = {
                let mut guard = self.state.lock().expect("exec state lock");
                let cid = guard.resolve_cid_for_kite_order(&order);
                let (lot_size, precision) = guard.lookup_lot_and_precision(&instrument_id)?;
                (guard.account_id, cid, lot_size, precision)
            };
            reports.push(build_order_status_report(
                account_id, &order, lot_size, precision, cid, ts_init,
            )?);
        }
        Ok(reports)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let kite = self.require_connected_kite()?;
        self.rate_limiters.general.acquire().await;
        let orders = kite.orders().await.map_err(|e| {
            anyhow::anyhow!("Failed to fetch Kite orders(): {}", format_kite_error(&e))
        })?;

        self.rate_limiters.general.acquire().await;
        let trades = match cmd.venue_order_id {
            Some(vid) => kite.order_trades(vid.as_str()).await.map_err(|e| {
                anyhow::anyhow!(
                    "Failed to fetch Kite order_trades({}): {}",
                    vid,
                    format_kite_error(&e)
                )
            })?,
            None => kite.trades().await.map_err(|e| {
                anyhow::anyhow!("Failed to fetch Kite trades(): {}", format_kite_error(&e))
            })?,
        };

        let mut order_map: HashMap<String, KiteOrder> = HashMap::new();
        for order in orders {
            order_map.insert(order.order_id.clone(), order);
        }

        let mut trades_by_order: HashMap<String, Vec<KiteTrade>> = HashMap::new();
        let mut metadata_by_order: HashMap<String, OrderChargeMetadata> = HashMap::new();

        // Keep ALL trades for every matching order so telescoping prefixes stay exact across
        // partial fills; time-window filters apply after computing per-leg commissions.
        for trade in trades {
            if !self.config.exchanges.iter().any(|ex| ex == &trade.exchange) {
                continue;
            }
            let instrument_id = instrument_id_from_kite(&trade.exchange, &trade.tradingsymbol);
            if let Some(filter_id) = cmd.instrument_id
                && filter_id != instrument_id
            {
                continue;
            }

            if let Some(vid) = cmd.venue_order_id
                && trade.order_id != vid.as_str()
            {
                continue;
            }
            let parent = order_map.get(&trade.order_id).ok_or_else(|| {
                anyhow::anyhow!(
                    "Missing parent order metadata in orders() for Kite trade {} (order_id={})",
                    trade.trade_id,
                    trade.order_id
                )
            })?;
            metadata_by_order
                .entry(trade.order_id.clone())
                .or_insert(extract_order_charge_metadata(parent)?);
            trades_by_order
                .entry(trade.order_id.clone())
                .or_default()
                .push(trade);
        }

        if trades_by_order.is_empty() {
            return Ok(Vec::new());
        }

        for list in trades_by_order.values_mut() {
            sort_order_trades(list)?;
        }

        let commissions_by_order = compute_prefix_commissions(
            &kite,
            &self.rate_limiters,
            &trades_by_order,
            &metadata_by_order,
        )
        .await?;

        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::new();

        for (order_id, order_trades) in trades_by_order {
            let commissions = commissions_by_order.get(&order_id).ok_or_else(|| {
                anyhow::anyhow!("Missing computed commissions for Kite order_id={order_id}")
            })?;
            let parent = &order_map[&order_id];
            let (account_id, cid) = {
                let mut guard = self.state.lock().expect("exec state lock");
                (guard.account_id, guard.resolve_cid_for_kite_order(parent))
            };

            for (trade, &commission) in order_trades.iter().zip(commissions.iter()) {
                let instrument_id = instrument_id_from_kite(&trade.exchange, &trade.tradingsymbol);
                let (lot_size, price_precision) = {
                    let guard = self.state.lock().expect("exec state lock");
                    guard.lookup_lot_and_precision(&instrument_id)?
                };
                let report = build_fill_report(
                    account_id,
                    trade,
                    instrument_id,
                    lot_size,
                    price_precision,
                    commission,
                    cid,
                    ts_init,
                )?;

                if let Some(start) = cmd.start
                    && report.ts_event < start
                {
                    continue;
                }

                if let Some(end) = cmd.end
                    && report.ts_event > end
                {
                    continue;
                }
                reports.push(report);
            }
        }

        reports.sort_by(|a, b| {
            a.ts_event
                .cmp(&b.ts_event)
                .then_with(|| a.trade_id.cmp(&b.trade_id))
        });
        Ok(reports)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let kite = self.require_connected_kite()?;
        self.rate_limiters.general.acquire().await;
        let positions = kite.positions().await.map_err(|e| {
            anyhow::anyhow!(
                "Failed to fetch Kite positions(): {}",
                format_kite_error(&e)
            )
        })?;

        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::new();

        for pos in positions.net {
            if !self.config.exchanges.iter().any(|ex| ex == &pos.exchange) {
                continue;
            }
            let instrument_id = instrument_id_from_kite(&pos.exchange, &pos.tradingsymbol);
            if let Some(filter_id) = cmd.instrument_id
                && filter_id != instrument_id
            {
                continue;
            }
            let (account_id, lot_size) = {
                let guard = self.state.lock().expect("exec state lock");
                let (lot_size, _) = guard.lookup_lot_and_precision(&instrument_id)?;
                (guard.account_id, lot_size)
            };
            reports.push(build_position_status_report(
                account_id, &pos, lot_size, ts_init,
            )?);
        }
        Ok(reports)
    }

    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let ts_init = self.clock.get_time_ns();
        let start = lookback_mins
            .map(DurationNanos::try_from_mins)
            .transpose()?
            .map(|lookback| ts_init.saturating_sub(lookback));

        let Some(mut mass_status) = compose_mass_status(self, lookback_mins, ts_init).await? else {
            return Ok(None);
        };

        // Kite orders() and trades() are day-scoped: without a lookback the actual venue bound
        // is unknown, and a lookback extending before today's IST session start is incomplete.
        let reports_complete = match start {
            Some(window_start) => {
                let today_ist = unix_nanos_to_ist_naive(ts_init)?.date();
                let ist_day_start = ist_naive_to_unix_nanos(
                    today_ist
                        .and_hms_opt(0, 0, 0)
                        .expect("valid midnight timestamp"),
                )?;
                window_start >= ist_day_start
            }
            None => false,
        };
        mass_status.set_report_window(start, reports_complete);
        Ok(Some(mass_status))
    }
}

async fn resolve_ambiguous_submit(
    kite: KiteConnect,
    rate_limiters: Arc<RateLimiters>,
    state: Arc<Mutex<ExecutionState>>,
    fill_sync_tx: Option<mpsc::UnboundedSender<FillSyncSignal>>,
    cid: ClientOrderId,
    tag: String,
) {
    for (attempt, &delay_secs) in AMBIGUOUS_ORDER_BACKOFF_SECS.iter().enumerate() {
        tokio::time::sleep(Duration::from_secs(delay_secs)).await;
        rate_limiters.general.acquire().await;
        let orders = match kite.orders().await {
            Ok(orders) => orders,
            Err(e) => {
                log::warn!(
                    "Ambiguous submit lookup attempt {} for {cid} failed: {}",
                    attempt + 1,
                    format_kite_error(&e)
                );
                continue;
            }
        };

        if let Some(found) = orders.into_iter().find(|order| {
            order.tag.as_deref() == Some(tag.as_str()) || order.tags.iter().any(|t| t == &tag)
        }) {
            log::info!(
                "Resolved ambiguous Kite submit for {cid} (tag={tag}) -> order_id={}",
                found.order_id
            );
            {
                let mut guard = state.lock().expect("exec state lock");
                guard.bind_ids(cid, &found.order_id);
            }

            if let Some(tx) = fill_sync_tx {
                let _ = tx.send(FillSyncSignal::Dirty(found.order_id));
            }
            return;
        }
    }
    log::error!(
        "Unresolved ambiguous Kite order submission for {cid} (tag={tag}) after bounded lookup; leaving in-flight without emitting OrderRejected"
    );
}
