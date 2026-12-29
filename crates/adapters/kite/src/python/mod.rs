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

//! Python bindings from `pyo3`.

mod config;
mod factories;

use std::sync::OnceLock;

use nautilus_common::factories::{ClientConfig, DataClientFactory, ExecutionClientFactory};
use nautilus_core::python::{to_pyruntime_err, to_pyvalue_err};
use nautilus_system::get_global_pyo3_registry;
use pyo3::prelude::*;

use crate::{
    common::consts::{KITE, KITE_CLIENT_ID, KITE_VENUE},
    config::{KiteDataClientConfig, KiteExecutionClientConfig},
    factories::{KiteDataClientFactory, KiteExecutionClientFactory},
};

#[expect(clippy::needless_pass_by_value)]
fn extract_kite_data_factory(
    py: Python<'_>,
    factory: Py<PyAny>,
) -> PyResult<Box<dyn DataClientFactory>> {
    match factory.extract::<KiteDataClientFactory>(py) {
        Ok(factory) => Ok(Box::new(factory)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract KiteDataClientFactory: {e}"
        ))),
    }
}

#[expect(clippy::needless_pass_by_value)]
fn extract_kite_exec_factory(
    py: Python<'_>,
    factory: Py<PyAny>,
) -> PyResult<Box<dyn ExecutionClientFactory>> {
    match factory.extract::<KiteExecutionClientFactory>(py) {
        Ok(factory) => Ok(Box::new(factory)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract KiteExecutionClientFactory: {e}"
        ))),
    }
}

#[expect(clippy::needless_pass_by_value)]
fn extract_kite_data_config(py: Python<'_>, config: Py<PyAny>) -> PyResult<Box<dyn ClientConfig>> {
    match config.extract::<KiteDataClientConfig>(py) {
        Ok(config) => Ok(Box::new(config)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract KiteDataClientConfig: {e}"
        ))),
    }
}

#[expect(clippy::needless_pass_by_value)]
fn extract_kite_exec_config(py: Python<'_>, config: Py<PyAny>) -> PyResult<Box<dyn ClientConfig>> {
    match config.extract::<KiteExecutionClientConfig>(py) {
        Ok(config) => Ok(Box::new(config)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract KiteExecutionClientConfig: {e}"
        ))),
    }
}

/// Loaded as `nautilus_trader._libnautilus.kite`.
///
/// # Errors
///
/// Returns an error if a binding or extractor fails to register.
#[pymodule]
pub fn kite(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add(stringify!(KITE), KITE)?;
    m.add(stringify!(KITE_CLIENT_ID), *KITE_CLIENT_ID)?;
    m.add(stringify!(KITE_VENUE), *KITE_VENUE)?;
    m.add_class::<KiteDataClientConfig>()?;
    m.add_class::<KiteDataClientFactory>()?;
    m.add_class::<KiteExecutionClientConfig>()?;
    m.add_class::<KiteExecutionClientFactory>()?;
    register_extractors()
}

fn register_extractors() -> PyResult<()> {
    static REGISTERED: OnceLock<Result<(), String>> = OnceLock::new();
    REGISTERED
        .get_or_init(register_extractors_once)
        .clone()
        .map_err(to_pyruntime_err)
}

fn register_extractors_once() -> Result<(), String> {
    let registry = get_global_pyo3_registry();
    registry
        .register_factory_extractor(KITE.to_string(), extract_kite_data_factory)
        .map_err(|e| format!("Failed to register Kite data factory extractor: {e}"))?;
    registry
        .register_exec_factory_extractor(KITE.to_string(), extract_kite_exec_factory)
        .map_err(|e| format!("Failed to register Kite exec factory extractor: {e}"))?;
    registry
        .register_config_extractor("KiteDataClientConfig".to_string(), extract_kite_data_config)
        .map_err(|e| format!("Failed to register Kite data config extractor: {e}"))?;
    registry
        .register_config_extractor(
            "KiteExecutionClientConfig".to_string(),
            extract_kite_exec_config,
        )
        .map_err(|e| format!("Failed to register Kite exec config extractor: {e}"))?;

    Ok(())
}
