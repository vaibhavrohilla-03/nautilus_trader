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

//! Kite Connect credential resolution, client builder, and startup session exchange.

use std::{collections::HashMap, fmt::Debug, sync::OnceLock, time::Duration};

use kiteconnect::{AccessToken, ApiSecret, DEFAULT_TICKER_URL, KiteConnect};
use nautilus_core::string::secret::SecretString;

use super::{
    consts::{
        ENV_KITE_ACCESS_TOKEN, ENV_KITE_API_KEY, ENV_KITE_API_SECRET, ENV_KITE_REQUEST_TOKEN,
    },
    error::format_kite_error,
};

/// Resolved credential material after applying explicit config fields and environment fallbacks.
#[derive(Clone)]
pub struct ResolvedCredentials {
    pub api_key: SecretString,
    pub access_token: Option<SecretString>,
    pub api_secret: Option<SecretString>,
    pub request_token: Option<SecretString>,
    pub base_url_http: Option<String>,
    pub base_url_ws: Option<String>,
    pub timeout_secs: Option<u64>,
}

fn request_token_cache() -> &'static tokio::sync::Mutex<HashMap<(String, String), AccessToken>> {
    static CACHE: OnceLock<tokio::sync::Mutex<HashMap<(String, String), AccessToken>>> =
        OnceLock::new();
    CACHE.get_or_init(|| tokio::sync::Mutex::new(HashMap::new()))
}

impl Debug for ResolvedCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(ResolvedCredentials))
            .field("api_key", &"<redacted>")
            .field(
                "access_token",
                &self.access_token.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "api_secret",
                &self.api_secret.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "request_token",
                &self.request_token.as_ref().map(|_| "<redacted>"),
            )
            .field("base_url_http", &self.base_url_http)
            .field("base_url_ws", &self.base_url_ws)
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

impl ResolvedCredentials {
    /// Resolves credentials using explicit config values first and `KITE_*` environment variables
    /// as fallback, failing immediately if required material is missing.
    ///
    /// # Errors
    ///
    /// Returns an error if `api_key` is missing or neither `access_token` nor
    /// `(request_token, api_secret)` is supplied.
    pub fn resolve(
        api_key: Option<&SecretString>,
        access_token: Option<&SecretString>,
        api_secret: Option<&SecretString>,
        request_token: Option<&SecretString>,
        base_url_http: Option<&str>,
        base_url_ws: Option<&str>,
        timeout_secs: Option<u64>,
    ) -> anyhow::Result<Self> {
        let api_key = resolve_secret(api_key, ENV_KITE_API_KEY).ok_or_else(|| {
            anyhow::anyhow!("Missing Kite API key (set api_key or {ENV_KITE_API_KEY})")
        })?;
        let access_token = resolve_secret(access_token, ENV_KITE_ACCESS_TOKEN);
        let api_secret = resolve_secret(api_secret, ENV_KITE_API_SECRET);
        let request_token = resolve_secret(request_token, ENV_KITE_REQUEST_TOKEN);

        let has_access = access_token.is_some();
        let has_exchange = request_token.is_some() && api_secret.is_some();
        anyhow::ensure!(
            has_access || has_exchange,
            "Kite credentials require access_token (or {ENV_KITE_ACCESS_TOKEN}) or both request_token and api_secret ({ENV_KITE_REQUEST_TOKEN}, {ENV_KITE_API_SECRET})"
        );

        Ok(Self {
            api_key,
            access_token,
            api_secret,
            request_token,
            base_url_http: base_url_http.map(|u| u.trim_end_matches('/').to_owned()),
            base_url_ws: base_url_ws.map(ToOwned::to_owned),
            timeout_secs,
        })
    }

    /// Parses the configured ticker WebSocket URL (or the default Kite ticker endpoint).
    ///
    /// # Errors
    ///
    /// Returns an error if the URL fails parsing or contains a query string.
    pub fn ticker_url(&self) -> anyhow::Result<url::Url> {
        let raw = self.base_url_ws.as_deref().unwrap_or(DEFAULT_TICKER_URL);
        let url = url::Url::parse(raw)
            .map_err(|e| anyhow::anyhow!("Invalid Kite WebSocket URL '{raw}': {e}"))?;
        anyhow::ensure!(
            matches!(url.scheme(), "ws" | "wss")
                && url.host_str().is_some()
                && url.query().is_none(),
            "Kite WebSocket URL must be a ws/wss host without query parameters"
        );
        Ok(url)
    }

    /// Builds an authenticated [`KiteConnect`] client, exchanging `request_token` + `api_secret`
    /// once at startup if no `access_token` was supplied directly.
    ///
    /// # Errors
    ///
    /// Returns an error if client construction or startup session exchange fails.
    pub async fn connect_client(&self) -> anyhow::Result<KiteConnect> {
        let mut builder = KiteConnect::builder(self.api_key.expose_secret());
        if let Some(base_url) = &self.base_url_http {
            builder = builder.base_url(base_url.as_str());
        }

        if let Some(secs) = self.timeout_secs {
            builder = builder.timeout(Duration::from_secs(secs));
        }

        if let Some(token) = &self.access_token {
            let access_token = AccessToken::new(token.expose_secret()).map_err(|e| {
                anyhow::anyhow!("Invalid Kite access_token: {}", format_kite_error(&e))
            })?;
            builder = builder.access_token(access_token);
            return builder.build().map_err(|e| {
                anyhow::anyhow!(
                    "Failed to build KiteConnect client: {}",
                    format_kite_error(&e)
                )
            });
        }

        let request_token = self
            .request_token
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Missing Kite request_token for session exchange"))?;
        let api_secret_raw = self
            .api_secret
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Missing Kite api_secret for session exchange"))?;
        let api_secret = ApiSecret::new(api_secret_raw.expose_secret())
            .map_err(|e| anyhow::anyhow!("Invalid Kite api_secret: {}", format_kite_error(&e)))?;

        // Serialize exchange per request_token so data and execution clients never exchange a
        // single-use request_token twice.
        let cache_key = (
            self.api_key.expose_secret().to_owned(),
            request_token.expose_secret().to_owned(),
        );
        let mut cache = request_token_cache().lock().await;
        if let Some(cached_token) = cache.get(&cache_key).cloned() {
            drop(cache);
            builder = builder.access_token(cached_token);
            return builder.build().map_err(|e| {
                anyhow::anyhow!(
                    "Failed to build KiteConnect client: {}",
                    format_kite_error(&e)
                )
            });
        }

        let mut client = builder.build().map_err(|e| {
            anyhow::anyhow!(
                "Failed to build KiteConnect client: {}",
                format_kite_error(&e)
            )
        })?;

        let session = client
            .generate_session(request_token.expose_secret(), &api_secret)
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to exchange Kite request_token: {}",
                    format_kite_error(&e)
                )
            })?;

        cache.insert(cache_key, session.access_token.clone());
        client.set_access_token(session.access_token);
        Ok(client)
    }
}

fn resolve_secret(explicit: Option<&SecretString>, env_var: &str) -> Option<SecretString> {
    if let Some(value) = explicit
        && !value.expose_secret().trim().is_empty()
    {
        return Some(value.clone());
    }
    std::env::var(env_var)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(SecretString::from)
}
