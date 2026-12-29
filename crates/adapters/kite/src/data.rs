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

//! Live Zerodha Kite Connect market data client.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::Context;
use async_trait::async_trait;
use kiteconnect::{CloseReason, KiteConnect, KiteTicker, Mode, Tick, TickerEvent, TickerEvents};
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent, DataResponse,
        data::{
            BarsResponse, DataRequestFailed, InstrumentResponse, InstrumentsResponse, RequestBars,
            RequestInstrument, RequestInstruments, SubscribeBookDeltas, SubscribeQuotes,
            SubscribeTrades, UnsubscribeBookDeltas, UnsubscribeQuotes,
        },
    },
    providers::InstrumentProvider,
};
use nautilus_core::{
    DurationNanos, UnixNanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_model::{
    data::{Bar, BookOrder, Data, OrderBookDelta, OrderBookDeltas, QuoteTick, bar::BarType},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::Instrument,
    types::{Price, Quantity},
};
use tokio::task::JoinHandle;

use crate::{
    common::{
        consts::MAX_WS_SUBSCRIPTIONS,
        convert::{
            f64_to_price, fixed_datetime_to_unix_nanos, kite_units_to_lots, unix_nanos_to_ist_naive,
        },
        error::format_kite_error,
        instruments::KiteInstrumentProvider,
        rate::RateLimiters,
        session::ResolvedCredentials,
        symbology::{
            TokenMap, bar_spec_to_kite_interval, instrument_id_from_kite, is_supported_exchange,
        },
    },
    config::KiteDataClientConfig,
};

#[derive(Debug, Default)]
struct SubscriptionState {
    desired: HashMap<u32, Mode>,
    quote_subs: HashSet<u32>,
    book_subs: HashSet<u32>,
    book_snapshot_pending: HashSet<u32>,
}

/// Multi-exchange data client streaming Kite `Mode::Full` quotes and 5-level book snapshots.
#[derive(Debug)]
pub struct KiteDataClient {
    clock: &'static AtomicTime,
    client_id: ClientId,
    config: KiteDataClientConfig,
    credentials: ResolvedCredentials,
    rate_limiters: Arc<RateLimiters>,
    provider: KiteInstrumentProvider,
    token_map: Arc<RwLock<TokenMap>>,
    subs: Arc<Mutex<SubscriptionState>>,
    sender: Option<EventSender<DataEvent>>,
    kite: Option<KiteConnect>,
    ticker: Option<KiteTicker>,
    ws_task: Option<JoinHandle<()>>,
    command_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    connected: Arc<AtomicBool>,
    disposed: bool,
}

impl KiteDataClient {
    /// Creates a disconnected [`KiteDataClient`].
    #[must_use]
    pub fn new(
        client_id: ClientId,
        config: KiteDataClientConfig,
        credentials: ResolvedCredentials,
        rate_limiters: Arc<RateLimiters>,
    ) -> Self {
        let provider =
            KiteInstrumentProvider::new(config.exchanges.clone(), Arc::clone(&rate_limiters));
        Self {
            clock: get_atomic_clock_realtime(),
            client_id,
            config,
            credentials,
            rate_limiters,
            provider,
            token_map: Arc::new(RwLock::new(TokenMap::new())),
            subs: Arc::new(Mutex::new(SubscriptionState::default())),
            sender: None,
            kite: None,
            ticker: None,
            ws_task: None,
            command_tasks: Arc::new(Mutex::new(Vec::new())),
            connected: Arc::new(AtomicBool::new(false)),
            disposed: false,
        }
    }

    /// Explicitly installs an event sender (useful in standalone tests outside `LiveNode`).
    pub fn set_sender(&mut self, sender: impl Into<EventSender<DataEvent>>) {
        self.sender = Some(sender.into());
    }

    /// Returns a read-only reference to the loaded instrument provider.
    #[must_use]
    pub const fn provider(&self) -> &KiteInstrumentProvider {
        &self.provider
    }

    fn require_sender(&mut self) -> anyhow::Result<EventSender<DataEvent>> {
        if let Some(sender) = &self.sender {
            return Ok(sender.clone());
        }
        let sender = try_get_data_event_sender()
            .context("data event sender is not installed for KiteDataClient")?;
        self.sender = Some(sender.clone());
        Ok(sender)
    }

    fn abort_tasks(&mut self) {
        if let Some(ticker) = self.ticker.take() {
            ticker.close();
        }

        if let Some(handle) = self.ws_task.take() {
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

    fn spawn_ws_consumer(
        &self,
        mut events: TickerEvents,
        sender: EventSender<DataEvent>,
    ) -> JoinHandle<()> {
        let token_map = Arc::clone(&self.token_map);
        let subs = Arc::clone(&self.subs);
        let connected = Arc::clone(&self.connected);
        let clock = self.clock;

        get_runtime().spawn(async move {
            while let Some(event) = events.recv().await {
                match event {
                    TickerEvent::Connected => {
                        log::info!("Kite data WebSocket connected");
                        connected.store(true, Ordering::Release);
                        let mut state = subs.lock().expect("subs lock");
                        let book_tokens: Vec<u32> = state.book_subs.iter().copied().collect();
                        state.book_snapshot_pending.extend(book_tokens);
                    }
                    TickerEvent::Ticks(ticks) => {
                        let ts_init = clock.get_time_ns();
                        for tick in ticks {
                            process_tick(&tick, &token_map, &subs, &sender, ts_init);
                        }
                    }
                    TickerEvent::OrderUpdate(_) | TickerEvent::InvalidOrderUpdate { .. } => {
                        // Order updates are handled by the dedicated execution WebSocket.
                    }
                    TickerEvent::Reconnecting {
                        attempt,
                        delay,
                        reason,
                    } => {
                        connected.store(false, Ordering::Release);
                        log::warn!(
                            "Kite data WebSocket reconnecting (attempt={attempt}, delay={delay:?}): {reason}"
                        );
                    }
                    TickerEvent::Message(message) => {
                        log::debug!("Kite data WebSocket message: {message}");
                    }
                    TickerEvent::Closed(reason) => {
                        if matches!(reason, CloseReason::AuthRejected(_)) {
                            log::error!(
                                "Kite data WebSocket closed due to auth rejection (re-authenticate daily access token): {reason}"
                            );
                        } else {
                            log::info!("Kite data WebSocket closed: {reason}");
                        }
                        connected.store(false, Ordering::Release);
                        break;
                    }
                    _ => {}
                }
            }
        })
    }

    fn apply_subscribe(
        &self,
        instrument_ids: &[InstrumentId],
        is_book: bool,
    ) -> anyhow::Result<()> {
        if instrument_ids.is_empty() {
            return Ok(());
        }
        let tokens: Vec<u32> = {
            let map = self.token_map.read().expect("token_map lock");
            instrument_ids
                .iter()
                .map(|id| {
                    map.token_for_instrument(id)
                        .ok_or_else(|| anyhow::anyhow!("Unknown Kite instrument_id: {id}"))
                })
                .collect::<anyhow::Result<Vec<u32>>>()?
        };

        let next_desired = {
            let state = self.subs.lock().expect("subs lock");
            let mut projected = state.desired.clone();
            for &token in &tokens {
                projected.insert(token, Mode::Full);
            }
            anyhow::ensure!(
                projected.len() <= MAX_WS_SUBSCRIPTIONS,
                "Kite WebSocket subscription limit exceeded: {} > {MAX_WS_SUBSCRIPTIONS}",
                projected.len()
            );
            projected
        };

        if let Some(ticker) = &self.ticker {
            ticker
                .set_subscriptions(next_desired.clone())
                .map_err(|e| {
                    anyhow::anyhow!(
                        "Failed to update Kite ticker subscriptions: {}",
                        format_kite_error(&e)
                    )
                })?;
        }

        let mut state = self.subs.lock().expect("subs lock");
        state.desired = next_desired;

        for token in tokens {
            if is_book {
                state.book_subs.insert(token);
                state.book_snapshot_pending.insert(token);
            } else {
                state.quote_subs.insert(token);
            }
        }
        Ok(())
    }

    fn apply_unsubscribe(
        &self,
        instrument_ids: &[InstrumentId],
        is_book: bool,
    ) -> anyhow::Result<()> {
        if instrument_ids.is_empty() {
            return Ok(());
        }
        let tokens: Vec<u32> = {
            let map = self.token_map.read().expect("token_map lock");
            instrument_ids
                .iter()
                .filter_map(|id| map.token_for_instrument(id))
                .collect()
        };

        let (next_desired, changed) = {
            let mut state = self.subs.lock().expect("subs lock");
            let mut changed = false;

            for token in tokens {
                if is_book {
                    state.book_subs.remove(&token);
                    state.book_snapshot_pending.remove(&token);
                } else {
                    state.quote_subs.remove(&token);
                }

                if !state.quote_subs.contains(&token) && !state.book_subs.contains(&token) {
                    changed |= state.desired.remove(&token).is_some();
                }
            }
            (state.desired.clone(), changed)
        };

        if changed && let Some(ticker) = &self.ticker {
            ticker.set_subscriptions(next_desired).map_err(|e| {
                anyhow::anyhow!(
                    "Failed to update Kite ticker subscriptions: {}",
                    format_kite_error(&e)
                )
            })?;
        }
        Ok(())
    }

    async fn discover_account_instruments(&self, kite: &KiteConnect) -> HashSet<InstrumentId> {
        let mut required = HashSet::new();
        self.rate_limiters.general.acquire().await;

        match kite.orders().await {
            Ok(orders) => {
                for order in orders {
                    if is_supported_exchange(&order.exchange)
                        && self.config.exchanges.contains(&order.exchange)
                    {
                        required.insert(instrument_id_from_kite(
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
                        required.insert(instrument_id_from_kite(&pos.exchange, &pos.tradingsymbol));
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
        required
    }
}

impl Drop for KiteDataClient {
    fn drop(&mut self) {
        self.abort_tasks();
    }
}

#[async_trait(?Send)]
impl DataClient for KiteDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        None
    }

    fn start(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.disposed, "KiteDataClient has been disposed");
        let _ = self.require_sender()?;
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.connected.store(false, Ordering::Release);
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.connected.store(false, Ordering::Release);
        self.subs.lock().expect("subs lock").desired.clear();
        self.subs.lock().expect("subs lock").quote_subs.clear();
        self.subs.lock().expect("subs lock").book_subs.clear();
        self.subs
            .lock()
            .expect("subs lock")
            .book_snapshot_pending
            .clear();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        self.disposed = true;
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.disposed, "KiteDataClient has been disposed");

        if self.is_connected() || self.ws_task.as_ref().is_some_and(|h| !h.is_finished()) {
            return Ok(());
        }

        if self.ws_task.is_some() || self.ticker.is_some() {
            self.abort_tasks();
        }

        let sender = self.require_sender()?;
        let kite = self.credentials.connect_client().await?;

        self.rate_limiters.general.acquire().await;
        let profile = kite.profile().await.map_err(|e| {
            anyhow::anyhow!(
                "Failed to fetch Kite user profile: {}",
                format_kite_error(&e)
            )
        })?;
        log::info!("Connected Kite data client for user_id={}", profile.user_id);
        for exchange in &self.config.exchanges {
            if !profile.exchanges.is_empty() && !profile.exchanges.iter().any(|ex| ex == exchange) {
                log::warn!(
                    "Kite profile for {} does not list configured exchange {exchange} (enabled: {:?})",
                    profile.user_id,
                    profile.exchanges
                );
            }
        }

        let required_ids = self.discover_account_instruments(&kite).await;
        let ts_init = self.clock.get_time_ns();
        let instruments = self
            .provider
            .load_with_client(&kite, &required_ids, ts_init)
            .await?;
        self.provider.set_client(kite.clone());

        {
            let mut map = self.token_map.write().expect("token_map lock");
            *map = self.provider.token_map().clone();
        }

        for instrument in instruments {
            if let Err(e) = sender.send(DataEvent::Data(Data::Instrument(Box::new(instrument)))) {
                log::error!("Failed to emit loaded Kite instrument: {e}");
            }
        }

        let ws_url = self.credentials.ticker_url()?;
        let (ticker, events) = kite.ticker().url(ws_url).spawn().map_err(|e| {
            anyhow::anyhow!(
                "Failed to spawn Kite data ticker: {}",
                format_kite_error(&e)
            )
        })?;

        let desired = self.subs.lock().expect("subs lock").desired.clone();
        if !desired.is_empty() {
            ticker.set_subscriptions(desired).map_err(|e| {
                anyhow::anyhow!(
                    "Failed to replay Kite data subscriptions: {}",
                    format_kite_error(&e)
                )
            })?;
        }

        self.ws_task = Some(self.spawn_ws_consumer(events, sender));
        self.ticker = Some(ticker);
        self.kite = Some(kite);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.connected.store(false, Ordering::Release);
        Ok(())
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        self.apply_subscribe(&cmd.instrument_ids, false)
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        self.apply_unsubscribe(&cmd.instrument_ids, false)
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        self.apply_subscribe(&cmd.instrument_ids, true)
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        self.apply_unsubscribe(&cmd.instrument_ids, true)
    }

    fn subscribe_trades(&mut self, _cmd: SubscribeTrades) -> anyhow::Result<()> {
        anyhow::bail!(
            "Live subscribe_trades is not supported on Kite Connect (snapshot stream lacks trade IDs and aggressor side)"
        )
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let sender = self
            .sender
            .clone()
            .or_else(try_get_data_event_sender)
            .context("data event sender is not installed for KiteDataClient")?;
        let instrument_id = request.single_instrument_id()?;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let ts_init = self.clock.get_time_ns();

        if let Some(instrument) = self.provider.store().find(&instrument_id) {
            let response = DataResponse::Instrument(Box::new(InstrumentResponse::new(
                request.request_id,
                client_id,
                instrument_id,
                instrument.clone(),
                None,
                None,
                ts_init,
                request.params,
            )));
            let _ = sender.send(DataEvent::Response(response));
        } else {
            let _ = sender.send(DataEvent::RequestFailed(DataRequestFailed {
                request_id: request.request_id,
                reason: format!("Kite instrument not loaded: {instrument_id}"),
                response: None,
            }));
        }
        Ok(())
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let sender = self
            .sender
            .clone()
            .or_else(try_get_data_event_sender)
            .context("data event sender is not installed for KiteDataClient")?;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let ts_init = self.clock.get_time_ns();
        let venue = request.venue.unwrap_or_else(|| Venue::from("KITE"));

        let data: Vec<_> = self
            .provider
            .store()
            .get_all()
            .values()
            .filter(|inst| request.venue.is_none_or(|v| inst.id().venue == v))
            .cloned()
            .collect();

        let response = DataResponse::Instruments(InstrumentsResponse::new(
            request.request_id,
            client_id,
            venue,
            data,
            None,
            None,
            ts_init,
            request.params,
        ));
        let _ = sender.send(DataEvent::Response(response));
        Ok(())
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let bar_type = request.single_bar_type()?;
        let (interval, max_days) = bar_spec_to_kite_interval(&bar_type.spec())?;
        let instrument_id = bar_type.instrument_id();
        let (token, lot_size, price_precision) = {
            let map = self.token_map.read().expect("token_map lock");
            let token = map.token_for_instrument(&instrument_id).ok_or_else(|| {
                anyhow::anyhow!("Unknown Kite instrument_id for bars: {instrument_id}")
            })?;
            let lot_size = map.lot_size_for_instrument(&instrument_id).unwrap_or(1);
            let precision = map
                .price_precision_for_instrument(&instrument_id)
                .unwrap_or(2);
            (token, lot_size, precision)
        };

        let kite = self
            .kite
            .clone()
            .ok_or_else(|| anyhow::anyhow!("KiteDataClient is not connected"))?;
        let sender = self
            .sender
            .clone()
            .or_else(try_get_data_event_sender)
            .context("data event sender is not installed for KiteDataClient")?;
        let rate_limiters = Arc::clone(&self.rate_limiters);
        let clock = self.clock;
        let request_id = request.request_id;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let params = request.params;
        let limit = request.limit.map(std::num::NonZeroUsize::get);

        let end_nanos = match request.end {
            Some(ts) => UnixNanos::from(
                u64::try_from(ts.as_nanosecond()).context("end timestamp out of range")?,
            ),
            None => clock.get_time_ns(),
        };
        let start_nanos = match request.start {
            Some(ts) => UnixNanos::from(
                u64::try_from(ts.as_nanosecond()).context("start timestamp out of range")?,
            ),
            None => end_nanos.saturating_sub(DurationNanos::new(86_400_000_000_000)),
        };
        anyhow::ensure!(
            start_nanos <= end_nanos,
            "Kite request_bars start ({start_nanos}) must be <= end ({end_nanos})"
        );

        let handle = get_runtime().spawn(async move {
            let result = fetch_chunked_bars(
                &kite,
                &rate_limiters,
                token,
                bar_type,
                interval,
                max_days,
                start_nanos,
                end_nanos,
                limit,
                lot_size,
                price_precision,
                clock.get_time_ns(),
            )
            .await;

            match result {
                Ok(bars) => {
                    let response = DataResponse::Bars(BarsResponse::new(
                        request_id,
                        client_id,
                        bar_type,
                        bars,
                        Some(start_nanos),
                        Some(end_nanos),
                        clock.get_time_ns(),
                        params,
                    ));

                    if let Err(e) = sender.send(DataEvent::Response(response)) {
                        log::error!("Failed to send Kite bars response: {e}");
                    }
                }
                Err(e) => {
                    log::error!("Kite bars request failed for {bar_type}: {e:#}");
                    let _ = sender.send(DataEvent::RequestFailed(DataRequestFailed {
                        request_id,
                        reason: format!("{e:#}"),
                        response: None,
                    }));
                }
            }
        });

        self.command_tasks
            .lock()
            .expect("command_tasks lock")
            .push(handle);
        Ok(())
    }
}

fn process_tick(
    tick: &Tick,
    token_map: &Arc<RwLock<TokenMap>>,
    subs: &Arc<Mutex<SubscriptionState>>,
    sender: &EventSender<DataEvent>,
    ts_init: UnixNanos,
) {
    let (instrument_id, lot_size, price_precision) = {
        let map = token_map.read().expect("token_map lock");
        let Some(instrument_id) = map.instrument_id_for_token(tick.instrument_token) else {
            return;
        };
        let lot_size = map.lot_size_for_instrument(&instrument_id).unwrap_or(1);
        let precision = map
            .price_precision_for_instrument(&instrument_id)
            .unwrap_or(2);
        (instrument_id, lot_size, precision)
    };

    let (want_quote, want_book) = {
        let mut state = subs.lock().expect("subs lock");
        let want_quote = state.quote_subs.contains(&tick.instrument_token);
        let want_book = state.book_subs.contains(&tick.instrument_token);
        if want_book {
            state.book_snapshot_pending.remove(&tick.instrument_token);
        }
        (want_quote, want_book)
    };

    if !want_quote && !want_book {
        return;
    }

    let Some(depth) = &tick.depth else {
        // Ignore 8B LTP and 44B Quote packets (no depth / no timestamps).
        return;
    };

    let ts_event = match tick.exchange_time {
        Some(secs) => UnixNanos::from(u64::from(secs) * 1_000_000_000),
        None => {
            log::debug!(
                "Kite Full tick missing exchange_time for {instrument_id}; falling back to receipt time"
            );
            ts_init
        }
    };

    if want_quote
        && let (Some(best_bid), Some(best_ask)) = (depth.buy.first(), depth.sell.first())
        && best_bid.price > 0.0
        && best_ask.price > 0.0
        && best_bid.quantity > 0
        && best_ask.quantity > 0
    {
        match build_quote_tick(
            instrument_id,
            best_bid.price,
            best_ask.price,
            best_bid.quantity,
            best_ask.quantity,
            lot_size,
            price_precision,
            tick.instrument_token,
            ts_event,
            ts_init,
        ) {
            Ok(quote) => {
                if let Err(e) = sender.send(DataEvent::Data(Data::Quote(quote))) {
                    log::error!("Failed to emit Kite QuoteTick: {e}");
                }
            }
            Err(e) => {
                log::warn!("Skipping Kite QuoteTick for {instrument_id}: {e}");
            }
        }
    }

    if want_book {
        match build_book_deltas(
            instrument_id,
            depth,
            lot_size,
            price_precision,
            tick.instrument_token,
            ts_event,
            ts_init,
        ) {
            Ok(deltas) => {
                if let Err(e) = sender.send(DataEvent::Data(Data::BookDeltas(Box::new(deltas)))) {
                    log::error!("Failed to emit Kite OrderBookDeltas: {e}");
                }
            }
            Err(e) => {
                log::warn!("Skipping Kite OrderBookDeltas for {instrument_id}: {e}");
            }
        }
    }
}

#[expect(clippy::too_many_arguments)]
fn build_quote_tick(
    instrument_id: InstrumentId,
    bid_price: f64,
    ask_price: f64,
    bid_qty_units: u32,
    ask_qty_units: u32,
    lot_size: u64,
    price_precision: u8,
    instrument_token: u32,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> anyhow::Result<QuoteTick> {
    let bid_px = f64_to_price(bid_price, price_precision)?;
    let ask_px = f64_to_price(ask_price, price_precision)?;
    let bid_size = kite_units_to_lots(i64::from(bid_qty_units), lot_size, instrument_token)?;
    let ask_size = kite_units_to_lots(i64::from(ask_qty_units), lot_size, instrument_token)?;
    QuoteTick::new_checked(
        instrument_id,
        bid_px,
        ask_px,
        bid_size,
        ask_size,
        ts_event,
        ts_init,
    )
    .map_err(|e| anyhow::anyhow!("Invalid QuoteTick: {e}"))
}

fn build_book_deltas(
    instrument_id: InstrumentId,
    depth: &kiteconnect::ticker::MarketDepth,
    lot_size: u64,
    price_precision: u8,
    instrument_token: u32,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> anyhow::Result<OrderBookDeltas> {
    let valid_bids: Vec<(Price, Quantity)> = depth
        .buy
        .iter()
        .filter(|level| level.price > 0.0 && level.quantity > 0)
        .map(|level| {
            Ok((
                f64_to_price(level.price, price_precision)?,
                kite_units_to_lots(i64::from(level.quantity), lot_size, instrument_token)?,
            ))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    let valid_asks: Vec<(Price, Quantity)> = depth
        .sell
        .iter()
        .filter(|level| level.price > 0.0 && level.quantity > 0)
        .map(|level| {
            Ok((
                f64_to_price(level.price, price_precision)?,
                kite_units_to_lots(i64::from(level.quantity), lot_size, instrument_token)?,
            ))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    let total = valid_bids.len() + valid_asks.len();
    let mut deltas = Vec::with_capacity(total + 1);
    let snapshot_flag = RecordFlag::F_SNAPSHOT as u8;
    let mut clear = OrderBookDelta::clear(instrument_id, 0, ts_event, ts_init);
    if total == 0 {
        clear.flags |= RecordFlag::F_LAST as u8;
    }
    deltas.push(clear);

    let mut count = 0_usize;

    for (side, levels) in [(OrderSide::Buy, valid_bids), (OrderSide::Sell, valid_asks)] {
        for (price, size) in levels {
            count += 1;
            let mut flags = snapshot_flag;
            if count == total {
                flags |= RecordFlag::F_LAST as u8;
            }
            let order = BookOrder::new(side, price, size, 0);
            deltas.push(
                OrderBookDelta::new_checked(
                    instrument_id,
                    BookAction::Add,
                    order,
                    flags,
                    0,
                    ts_event,
                    ts_init,
                )
                .map_err(|e| anyhow::anyhow!("Invalid OrderBookDelta: {e}"))?,
            );
        }
    }

    Ok(OrderBookDeltas::new(instrument_id, deltas))
}

#[expect(clippy::too_many_arguments)]
async fn fetch_chunked_bars(
    kite: &KiteConnect,
    rate_limiters: &RateLimiters,
    token: u32,
    bar_type: BarType,
    interval: &str,
    max_days: i64,
    start_nanos: UnixNanos,
    end_nanos: UnixNanos,
    limit: Option<usize>,
    lot_size: u64,
    price_precision: u8,
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<Bar>> {
    let start_ist = unix_nanos_to_ist_naive(start_nanos)?;
    let end_ist = unix_nanos_to_ist_naive(end_nanos)?;
    let interval_nanos = u64::try_from(bar_type.spec().timedelta().as_nanos())
        .map_err(|_| anyhow::anyhow!("Invalid bar interval duration for {bar_type}"))?;
    let max_span = chrono::Duration::days(max_days);

    let mut bars_by_open: BTreeMap<UnixNanos, Bar> = BTreeMap::new();
    let mut chunk_start = start_ist;

    loop {
        let candidate_end = chunk_start + max_span;
        let chunk_end = if candidate_end < end_ist {
            candidate_end
        } else {
            end_ist
        };

        rate_limiters.historical.acquire().await;
        let candles = kite
            .historical_data(token, interval, chunk_start, chunk_end, false, false)
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "Kite historical_data failed for {bar_type} ({chunk_start}..{chunk_end}): {}",
                    format_kite_error(&e)
                )
            })?;

        for candle in candles {
            let open_ns = fixed_datetime_to_unix_nanos(candle.date)?;
            // Nautilus time bars default to timestamp-on-close (`time_bars_timestamp_on_close = true`).
            let close_ns = open_ns.saturating_add(DurationNanos::new(interval_nanos));
            let open = f64_to_price(candle.open, price_precision)?;
            let high = f64_to_price(candle.high, price_precision)?;
            let low = f64_to_price(candle.low, price_precision)?;
            let close = f64_to_price(candle.close, price_precision)?;
            let volume_i64 = i64::try_from(candle.volume)
                .map_err(|_| anyhow::anyhow!("Candle volume overflows i64: {}", candle.volume))?;
            let volume = match kite_units_to_lots(volume_i64, lot_size, token) {
                Ok(volume) => volume,
                Err(e) => {
                    log::warn!("Skipping Kite historical candle for {bar_type} at {open_ns}: {e}");
                    continue;
                }
            };
            let bar = Bar::new_checked(bar_type, open, high, low, close, volume, close_ns, ts_init)
                .map_err(|e| anyhow::anyhow!("Invalid Kite Bar for {bar_type}: {e}"))?;
            bars_by_open.insert(open_ns, bar);
        }

        if chunk_end >= end_ist {
            break;
        }
        chunk_start = chunk_end;
    }

    let mut bars: Vec<Bar> = bars_by_open.into_values().collect();
    if let Some(max_len) = limit
        && bars.len() > max_len
    {
        bars.drain(0..bars.len() - max_len);
    }
    Ok(bars)
}
