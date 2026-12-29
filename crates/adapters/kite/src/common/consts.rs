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

//! Venue identifiers, limits, and protocol constants for the Kite adapter.

use std::{sync::LazyLock, time::Duration};

use nautilus_model::identifiers::{AccountId, ClientId, Venue};
use ustr::Ustr;

/// Venue name string for Zerodha Kite Connect.
pub const KITE: &str = "KITE";

/// Placeholder account ID used before `GET /user/profile` resolves the user ID at connect.
pub const DEFAULT_ACCOUNT_ID: &str = "KITE-UNAUTHENTICATED";

/// Default configured exchanges for Indian equities and equity derivatives.
pub const DEFAULT_EXCHANGES: [&str; 4] = ["NSE", "BSE", "NFO", "BFO"];

/// Supported Kite instrument types mapped into Nautilus instruments.
pub const SUPPORTED_INSTRUMENT_TYPES: [&str; 4] = ["EQ", "FUT", "CE", "PE"];

/// Default product for equity orders (delivery, avoids MIS intraday auto square-off).
pub const DEFAULT_EQUITY_PRODUCT: &str = "CNC";

/// Default product for derivative orders (normal margin, avoids MIS intraday auto square-off).
pub const DEFAULT_DERIVATIVE_PRODUCT: &str = "NRML";

/// Fixed UTC+05:30 offset for Indian Standard Time (no DST).
pub const IST_OFFSET_SECS: i32 = 19_800;

/// Maximum instruments allowed on a single Kite ticker WebSocket connection.
pub const MAX_WS_SUBSCRIPTIONS: usize = 3_000;

/// Maximum modifications permitted per order by Zerodha.
pub const MAX_ORDER_MODIFICATIONS: u32 = 25;

/// Maximum orders submitted in a single `POST /charges/orders` batch.
pub const MAX_CHARGES_BATCH_SIZE: usize = 50;

/// Rate-limit spacing for quote endpoints (1 req/s with safety margin).
pub const QUOTE_SPACING_MS: u64 = 1_050;

/// Rate-limit spacing for historical candle endpoints (3 req/s with safety margin).
pub const HISTORICAL_SPACING_MS: u64 = 350;

/// Rate-limit spacing for order placement (10 req/s with safety margin).
pub const ORDERS_SPACING_MS: u64 = 105;

/// Rate-limit spacing for the shared general REST bucket (10 req/s with safety margin).
pub const GENERAL_SPACING_MS: u64 = 105;

/// Coalescing window for postback-triggered fill synchronization.
pub const FILL_SYNC_COALESCE: Duration = Duration::from_millis(200);

/// Minimum interval between automatic margin refreshes triggered by order/fill activity.
pub const ACCOUNT_REFRESH_THROTTLE: Duration = Duration::from_secs(2);

/// Backoff schedule for bounded reconciliation lookups of ambiguous order submissions.
pub const AMBIGUOUS_ORDER_BACKOFF_SECS: [u64; 5] = [1, 2, 5, 10, 15];

/// Environment variable name for the Kite Connect API key.
pub const ENV_KITE_API_KEY: &str = "KITE_API_KEY";

/// Environment variable name for a pre-authenticated Kite Connect access token.
pub const ENV_KITE_ACCESS_TOKEN: &str = "KITE_ACCESS_TOKEN";

/// Environment variable name for the Kite Connect API secret.
pub const ENV_KITE_API_SECRET: &str = "KITE_API_SECRET";

/// Environment variable name for a single-use Kite Connect request token.
pub const ENV_KITE_REQUEST_TOKEN: &str = "KITE_REQUEST_TOKEN";

/// Kite client identifier.
pub static KITE_CLIENT_ID: LazyLock<ClientId> = LazyLock::new(|| ClientId::new(Ustr::from(KITE)));

/// Kite broker venue identifier.
pub static KITE_VENUE: LazyLock<Venue> = LazyLock::new(|| Venue::new(Ustr::from(KITE)));

/// Placeholder account identifier before `connect()` resolves the user ID.
pub static KITE_DEFAULT_ACCOUNT_ID: LazyLock<AccountId> =
    LazyLock::new(|| AccountId::new(Ustr::from(DEFAULT_ACCOUNT_ID)));
