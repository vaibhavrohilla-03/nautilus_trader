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

//! Factories for Zerodha Kite Connect data and execution clients.

use std::{any::Any, cell::RefCell, rc::Rc, sync::Arc};

use nautilus_common::{
    cache::CacheView,
    clients::{DataClient, ExecutionClient},
    clock::Clock,
    factories::{ClientConfig, DataClientFactory, ExecutionClientFactory},
    live::block_on_nautilus_with,
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, OmsType},
    identifiers::{AccountId, ClientId, TraderId},
    types::Currency,
};

use crate::{
    common::{
        consts::{KITE, KITE_VENUE},
        error::format_kite_error,
        rate::shared_rate_limiters,
        session::ResolvedCredentials,
    },
    config::{KiteDataClientConfig, KiteExecutionClientConfig},
    data::KiteDataClient,
    execution::KiteExecutionClient,
};

impl ClientConfig for KiteDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ClientConfig for KiteExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Factory for creating Kite Connect data clients.
#[derive(Debug, Clone, Default)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader._libnautilus.kite", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.kite")
)]
pub struct KiteDataClientFactory;

impl KiteDataClientFactory {
    /// Creates a new [`KiteDataClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl DataClientFactory for KiteDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<KiteDataClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for KiteDataClientFactory. Expected KiteDataClientConfig, was {config:?}"
                )
            })?;

        config.validate()?;
        let credentials = ResolvedCredentials::resolve(
            config.api_key.as_ref(),
            config.access_token.as_ref(),
            config.api_secret.as_ref(),
            config.request_token.as_ref(),
            config.base_url_http.as_deref(),
            config.base_url_ws.as_deref(),
            config.timeout_secs,
        )?;
        let rate_limiters = shared_rate_limiters();
        let client = KiteDataClient::new(
            ClientId::from(name),
            config.clone(),
            credentials,
            rate_limiters,
        );
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        KITE
    }

    fn config_type(&self) -> &'static str {
        "KiteDataClientConfig"
    }
}

/// Factory for creating Kite Connect execution clients.
#[derive(Debug, Clone, Default)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader._libnautilus.kite", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.kite")
)]
pub struct KiteExecutionClientFactory;

impl KiteExecutionClientFactory {
    /// Creates a new [`KiteExecutionClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl ExecutionClientFactory for KiteExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = config
            .as_any()
            .downcast_ref::<KiteExecutionClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for KiteExecutionClientFactory. Expected KiteExecutionClientConfig, was {config:?}"
                )
            })?;

        config.validate()?;
        let credentials = ResolvedCredentials::resolve(
            config.api_key.as_ref(),
            config.access_token.as_ref(),
            config.api_secret.as_ref(),
            config.request_token.as_ref(),
            config.base_url_http.as_deref(),
            config.base_url_ws.as_deref(),
            config.timeout_secs,
        )?;
        let rate_limiters = shared_rate_limiters();
        let creds = credentials.clone();
        let limiters = Arc::clone(&rate_limiters);
        let (kite, profile) = block_on_nautilus_with(move || async move {
            let kite = creds.connect_client().await?;
            limiters.general.acquire().await;
            let profile = kite.profile().await.map_err(|e| {
                anyhow::anyhow!(
                    "Failed to fetch Kite user profile: {}",
                    format_kite_error(&e)
                )
            })?;
            Ok::<_, anyhow::Error>((kite, profile))
        })?;
        let account_id = AccountId::from(format!("KITE-{}", profile.user_id));

        let core = ExecutionClientCore::new(
            trader_id,
            ClientId::from(name),
            *KITE_VENUE,
            OmsType::Netting,
            account_id,
            AccountType::Margin,
            Some(Currency::INR()),
            cache.clone(),
        );

        let client =
            KiteExecutionClient::new(core, config.clone(), credentials, rate_limiters, cache)
                .with_authenticated_session(kite, profile);
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        KITE
    }

    fn config_type(&self) -> &'static str {
        "KiteExecutionClientConfig"
    }
}
