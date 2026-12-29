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

//! Configuration structures for the Zerodha Kite Connect adapter.

use std::fmt::{Debug, Display};

use kiteconnect::Product;
use nautilus_common::config::{ConfigError, ConfigResult, check_unique_values};
use nautilus_core::string::secret::{SecretString, redact_option};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::common::{
    consts::{DEFAULT_DERIVATIVE_PRODUCT, DEFAULT_EQUITY_PRODUCT, DEFAULT_EXCHANGES},
    symbology::{is_supported_exchange, parse_product},
};

fn default_exchanges() -> Vec<String> {
    DEFAULT_EXCHANGES.into_iter().map(String::from).collect()
}

fn default_equity_product() -> String {
    DEFAULT_EQUITY_PRODUCT.to_string()
}

fn default_derivative_product() -> String {
    DEFAULT_DERIVATIVE_PRODUCT.to_string()
}

/// Configuration for the Kite Connect data client.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader._libnautilus.kite", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.kite")
)]
pub struct KiteDataClientConfig {
    /// Kite Connect API key; falls back to `KITE_API_KEY` when absent.
    pub api_key: Option<SecretString>,
    /// Pre-authenticated daily access token; falls back to `KITE_ACCESS_TOKEN`.
    pub access_token: Option<SecretString>,
    /// API secret used once at startup with `request_token`; falls back to `KITE_API_SECRET`.
    pub api_secret: Option<SecretString>,
    /// Single-use request token from browser login; falls back to `KITE_REQUEST_TOKEN`.
    pub request_token: Option<SecretString>,
    /// Optional host-only HTTP(S) base URL override (no path, query, or credentials).
    pub base_url_http: Option<String>,
    /// Optional WS(S) ticker base URL override (no query or credentials).
    pub base_url_ws: Option<String>,
    /// Optional REST timeout in seconds (`None` uses `kiteconnect` default of 15s).
    pub timeout_secs: Option<u64>,
    /// Exchanges loaded and streamed (defaults to `["NSE", "BSE", "NFO", "BFO"]`).
    #[builder(default = default_exchanges())]
    pub exchanges: Vec<String>,
}

impl Debug for KiteDataClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(KiteDataClientConfig))
            .field("api_key", &redact_option(self.api_key.as_ref()))
            .field("access_token", &redact_option(self.access_token.as_ref()))
            .field("api_secret", &redact_option(self.api_secret.as_ref()))
            .field("request_token", &redact_option(self.request_token.as_ref()))
            .field("base_url_http", &self.base_url_http)
            .field("base_url_ws", &self.base_url_ws)
            .field("timeout_secs", &self.timeout_secs)
            .field("exchanges", &self.exchanges)
            .finish()
    }
}

impl Display for KiteDataClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[cfg(feature = "python")]
nautilus_core::impl_pyo3_config_getters!(KiteDataClientConfig {
    base_url_http: Option<String>,
    base_url_ws: Option<String>,
    timeout_secs: Option<u64>,
    exchanges: Vec<String>,
});

impl Default for KiteDataClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl KiteDataClientConfig {
    /// Creates a configuration with default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns whether an explicit `api_key` is set.
    #[must_use]
    pub fn has_api_key(&self) -> bool {
        self.api_key
            .as_ref()
            .is_some_and(|s| !s.expose_secret().trim().is_empty())
    }

    /// Returns whether an explicit `access_token` is set.
    #[must_use]
    pub fn has_access_token(&self) -> bool {
        self.access_token
            .as_ref()
            .is_some_and(|s| !s.expose_secret().trim().is_empty())
    }

    /// Validates endpoint URLs, timeout, and configured exchanges.
    ///
    /// Does not read environment variables.
    ///
    /// # Errors
    ///
    /// Returns an error if any URL, timeout, or exchange list entry is invalid.
    pub fn validate(&self) -> ConfigResult<()> {
        validate_transport(
            self.base_url_http.as_deref(),
            self.base_url_ws.as_deref(),
            self.timeout_secs,
        )?;
        validate_exchanges(&self.exchanges)?;
        Ok(())
    }
}

/// Configuration for the Kite Connect execution client.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader._libnautilus.kite", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.kite")
)]
pub struct KiteExecutionClientConfig {
    /// Kite Connect API key; falls back to `KITE_API_KEY` when absent.
    pub api_key: Option<SecretString>,
    /// Pre-authenticated daily access token; falls back to `KITE_ACCESS_TOKEN`.
    pub access_token: Option<SecretString>,
    /// API secret used once at startup with `request_token`; falls back to `KITE_API_SECRET`.
    pub api_secret: Option<SecretString>,
    /// Single-use request token from browser login; falls back to `KITE_REQUEST_TOKEN`.
    pub request_token: Option<SecretString>,
    /// Optional host-only HTTP(S) base URL override (no path, query, or credentials).
    pub base_url_http: Option<String>,
    /// Optional WS(S) ticker base URL override (no query or credentials).
    pub base_url_ws: Option<String>,
    /// Optional REST timeout in seconds (`None` uses `kiteconnect` default of 15s).
    pub timeout_secs: Option<u64>,
    /// Exchanges handled by this execution client (defaults to `["NSE", "BSE", "NFO", "BFO"]`).
    #[builder(default = default_exchanges())]
    pub exchanges: Vec<String>,
    /// Kite product code for equity orders (`"CNC"` default).
    #[builder(default = default_equity_product())]
    pub equity_product: String,
    /// Kite product code for derivative orders (`"NRML"` default).
    #[builder(default = default_derivative_product())]
    pub derivative_product: String,
}

impl Debug for KiteExecutionClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(KiteExecutionClientConfig))
            .field("api_key", &redact_option(self.api_key.as_ref()))
            .field("access_token", &redact_option(self.access_token.as_ref()))
            .field("api_secret", &redact_option(self.api_secret.as_ref()))
            .field("request_token", &redact_option(self.request_token.as_ref()))
            .field("base_url_http", &self.base_url_http)
            .field("base_url_ws", &self.base_url_ws)
            .field("timeout_secs", &self.timeout_secs)
            .field("exchanges", &self.exchanges)
            .field("equity_product", &self.equity_product)
            .field("derivative_product", &self.derivative_product)
            .finish()
    }
}

impl Display for KiteExecutionClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[cfg(feature = "python")]
nautilus_core::impl_pyo3_config_getters!(KiteExecutionClientConfig {
    base_url_http: Option<String>,
    base_url_ws: Option<String>,
    timeout_secs: Option<u64>,
    exchanges: Vec<String>,
    equity_product: String,
    derivative_product: String,
});

impl Default for KiteExecutionClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl KiteExecutionClientConfig {
    /// Creates a configuration with default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns whether an explicit `api_key` is set.
    #[must_use]
    pub fn has_api_key(&self) -> bool {
        self.api_key
            .as_ref()
            .is_some_and(|s| !s.expose_secret().trim().is_empty())
    }

    /// Returns whether an explicit `access_token` is set.
    #[must_use]
    pub fn has_access_token(&self) -> bool {
        self.access_token
            .as_ref()
            .is_some_and(|s| !s.expose_secret().trim().is_empty())
    }

    /// Validates endpoint URLs, timeout, exchanges, and product codes.
    ///
    /// Does not read environment variables.
    ///
    /// # Errors
    ///
    /// Returns an error if any field is invalid.
    pub fn validate(&self) -> ConfigResult<()> {
        validate_transport(
            self.base_url_http.as_deref(),
            self.base_url_ws.as_deref(),
            self.timeout_secs,
        )?;
        validate_exchanges(&self.exchanges)?;
        validate_regular_product("equity_product", &self.equity_product)?;
        validate_regular_product("derivative_product", &self.derivative_product)?;
        Ok(())
    }
}

fn validate_transport(
    base_url_http: Option<&str>,
    base_url_ws: Option<&str>,
    timeout_secs: Option<u64>,
) -> ConfigResult<()> {
    if let Some(raw) = base_url_http {
        let stripped = raw.trim_end_matches('/');
        let url = Url::parse(stripped).map_err(|_| {
            ConfigError::invalid_value("base_url_http", "expected an absolute HTTP(S) host URL")
        })?;

        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
        {
            return Err(ConfigError::invalid_value(
                "base_url_http",
                "must be a host-only HTTP(S) URL without path, query, fragment, or credentials",
            ));
        }
    }

    if let Some(raw) = base_url_ws {
        let url = Url::parse(raw).map_err(|_| {
            ConfigError::invalid_value("base_url_ws", "expected an absolute WS(S) URL")
        })?;

        if !matches!(url.scheme(), "ws" | "wss")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ConfigError::invalid_value(
                "base_url_ws",
                "must be a WS(S) URL without query, fragment, or credentials",
            ));
        }
    }

    if let Some(secs) = timeout_secs
        && secs == 0
    {
        return Err(ConfigError::invalid_value(
            "timeout_secs",
            "must be positive",
        ));
    }

    Ok(())
}

fn validate_exchanges(exchanges: &[String]) -> ConfigResult<()> {
    if exchanges.is_empty() {
        return Err(ConfigError::invalid_value(
            "exchanges",
            "must contain at least one supported exchange",
        ));
    }
    check_unique_values("exchanges", exchanges)?;
    for exchange in exchanges {
        if !is_supported_exchange(exchange) {
            return Err(ConfigError::invalid_value(
                "exchanges",
                format!("unsupported exchange '{exchange}'; expected one of {DEFAULT_EXCHANGES:?}"),
            ));
        }
    }
    Ok(())
}

fn validate_regular_product(field: &str, value: &str) -> ConfigResult<()> {
    match parse_product(value) {
        Ok(Product::Cnc | Product::Nrml | Product::Mis | Product::Mtf) => Ok(()),
        Ok(other) => Err(ConfigError::invalid_value(
            field,
            format!(
                "product '{other}' is not supported with regular variety; use CNC, NRML, MIS, or MTF"
            ),
        )),
        Err(_) => Err(ConfigError::invalid_value(
            field,
            format!("invalid Kite product '{value}'; expected CNC, NRML, MIS, or MTF"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_defaults_and_serde_roundtrip() {
        let data = KiteDataClientConfig::default();
        let exec = KiteExecutionClientConfig::default();
        assert_eq!(data.exchanges, vec!["NSE", "BSE", "NFO", "BFO"]);
        assert_eq!(exec.equity_product, "CNC");
        assert_eq!(exec.derivative_product, "NRML");
        assert_eq!(data.validate(), Ok(()));
        assert_eq!(exec.validate(), Ok(()));

        let data_json = serde_json::to_string(&data).unwrap();
        assert_eq!(
            serde_json::from_str::<KiteDataClientConfig>(&data_json).unwrap(),
            data
        );
        let exec_json = serde_json::to_string(&exec).unwrap();
        assert_eq!(
            serde_json::from_str::<KiteExecutionClientConfig>(&exec_json).unwrap(),
            exec
        );
    }

    #[rstest]
    fn test_deny_unknown_fields() {
        assert!(
            serde_json::from_str::<KiteDataClientConfig>(r#"{"proxy_url":"http://x"}"#).is_err()
        );
        assert!(
            serde_json::from_str::<KiteExecutionClientConfig>(r#"{"unknown_field":1}"#).is_err()
        );
    }

    #[rstest]
    fn test_secret_redaction_in_debug_and_display() {
        let canary = "s3cr3t-canary";
        let data = KiteDataClientConfig::builder()
            .api_key(SecretString::from(canary))
            .access_token(SecretString::from(canary))
            .api_secret(SecretString::from(canary))
            .request_token(SecretString::from(canary))
            .build();
        let exec = KiteExecutionClientConfig::builder()
            .api_key(SecretString::from(canary))
            .access_token(SecretString::from(canary))
            .api_secret(SecretString::from(canary))
            .request_token(SecretString::from(canary))
            .build();

        for rendered in [
            format!("{data:?}"),
            format!("{data}"),
            format!("{exec:?}"),
            format!("{exec}"),
        ] {
            assert!(!rendered.contains(canary), "secret leaked: {rendered}");
            assert_eq!(rendered.matches("<redacted>").count(), 4, "{rendered}");
        }
    }

    #[rstest]
    fn test_invalid_configs_rejected() {
        let bad_http = KiteDataClientConfig::builder()
            .base_url_http("http://127.0.0.1:8080/api".to_string())
            .build();
        assert!(bad_http.validate().is_err());

        let bad_ws = KiteDataClientConfig::builder()
            .base_url_ws("ws://127.0.0.1:8080/?token=abc".to_string())
            .build();
        assert!(bad_ws.validate().is_err());

        let bad_ex = KiteDataClientConfig::builder()
            .exchanges(vec!["MCX".to_string()])
            .build();
        assert!(bad_ex.validate().is_err());

        let bad_prod = KiteExecutionClientConfig::builder()
            .equity_product("BO".to_string())
            .build();
        assert!(bad_prod.validate().is_err());

        let zero_timeout = KiteDataClientConfig::builder().timeout_secs(0).build();
        assert!(zero_timeout.validate().is_err());
    }
}
