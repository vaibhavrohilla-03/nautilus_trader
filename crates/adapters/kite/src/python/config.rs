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

//! Python projection of the Rust Kite Connect configs.

use nautilus_common::python::config_error_to_pyvalue_err;
use nautilus_core::string::secret::SecretString;
use pyo3::prelude::*;

use crate::config::{KiteDataClientConfig, KiteExecutionClientConfig};

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl KiteDataClientConfig {
    /// Configuration for the Kite Connect data client.
    #[new]
    #[pyo3(signature = (
        api_key = None,
        access_token = None,
        api_secret = None,
        request_token = None,
        base_url_http = None,
        base_url_ws = None,
        timeout_secs = None,
        exchanges = None,
    ))]
    #[expect(
        clippy::too_many_arguments,
        reason = "thin projection of the Rust config fields"
    )]
    fn py_new(
        api_key: Option<String>,
        access_token: Option<String>,
        api_secret: Option<String>,
        request_token: Option<String>,
        base_url_http: Option<String>,
        base_url_ws: Option<String>,
        timeout_secs: Option<u64>,
        exchanges: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let defaults = Self::default();
        let config = Self {
            api_key: api_key.map(SecretString::from),
            access_token: access_token.map(SecretString::from),
            api_secret: api_secret.map(SecretString::from),
            request_token: request_token.map(SecretString::from),
            base_url_http,
            base_url_ws,
            timeout_secs,
            exchanges: exchanges.unwrap_or(defaults.exchanges),
        };
        config.validate().map_err(config_error_to_pyvalue_err)?;
        Ok(config)
    }

    #[getter(has_api_key)]
    fn py_has_api_key(&self) -> bool {
        Self::has_api_key(self)
    }

    #[getter(has_access_token)]
    fn py_has_access_token(&self) -> bool {
        Self::has_access_token(self)
    }

    fn __repr__(&self) -> String {
        format!("{self:?}")
    }

    fn __str__(&self) -> String {
        self.__repr__()
    }
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl KiteExecutionClientConfig {
    /// Configuration for the Kite Connect execution client.
    #[new]
    #[pyo3(signature = (
        api_key = None,
        access_token = None,
        api_secret = None,
        request_token = None,
        base_url_http = None,
        base_url_ws = None,
        timeout_secs = None,
        exchanges = None,
        equity_product = None,
        derivative_product = None,
    ))]
    #[expect(
        clippy::too_many_arguments,
        reason = "thin projection of the Rust config fields"
    )]
    fn py_new(
        api_key: Option<String>,
        access_token: Option<String>,
        api_secret: Option<String>,
        request_token: Option<String>,
        base_url_http: Option<String>,
        base_url_ws: Option<String>,
        timeout_secs: Option<u64>,
        exchanges: Option<Vec<String>>,
        equity_product: Option<String>,
        derivative_product: Option<String>,
    ) -> PyResult<Self> {
        let defaults = Self::default();
        let config = Self {
            api_key: api_key.map(SecretString::from),
            access_token: access_token.map(SecretString::from),
            api_secret: api_secret.map(SecretString::from),
            request_token: request_token.map(SecretString::from),
            base_url_http,
            base_url_ws,
            timeout_secs,
            exchanges: exchanges.unwrap_or(defaults.exchanges),
            equity_product: equity_product.unwrap_or(defaults.equity_product),
            derivative_product: derivative_product.unwrap_or(defaults.derivative_product),
        };
        config.validate().map_err(config_error_to_pyvalue_err)?;
        Ok(config)
    }

    #[getter(has_api_key)]
    fn py_has_api_key(&self) -> bool {
        Self::has_api_key(self)
    }

    #[getter(has_access_token)]
    fn py_has_access_token(&self) -> bool {
        Self::has_access_token(self)
    }

    fn __repr__(&self) -> String {
        format!("{self:?}")
    }

    fn __str__(&self) -> String {
        self.__repr__()
    }
}
