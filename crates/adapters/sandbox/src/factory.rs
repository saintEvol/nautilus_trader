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

//! Factory for creating sandbox execution clients.

use std::{any::Any, cell::RefCell, rc::Rc};

use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    clock::Clock,
    factories::{ClientConfig, SimulatedExecutionClientFactory},
    live::clock::LiveClock,
};
use nautilus_execution::{client::core::ExecutionClientCore, models::fee::FeeModelHandle};
use nautilus_model::identifiers::{ClientId, TraderId};

use crate::{config::SandboxExecutionClientConfig, execution::SandboxExecutionClient};

impl ClientConfig for SandboxExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Factory for creating sandbox execution clients.
#[derive(Debug, Default, Clone)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.adapters.sandbox",
        unsendable,
        from_py_object
    )
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.sandbox")
)]
pub struct SandboxExecutionClientFactory;

impl SandboxExecutionClientFactory {
    /// Creates a new [`SandboxExecutionClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// A live gateway can know a market is halted without a strategy
    /// subscribing to status messages. Check at matching time, including
    /// buffered ticks and orders restored from the cache.
    #[must_use]
    pub fn with_market_filter(
        self,
        filter: impl Fn(nautilus_model::identifiers::InstrumentId, nautilus_core::UnixNanos) -> bool
        + 'static,
        fee_model_factory: Option<fn() -> FeeModelHandle>,
    ) -> impl SimulatedExecutionClientFactory + Clone {
        ConfiguredSandboxExecutionClientFactory {
            market_filter: Some(Rc::new(filter)),
            fee_model_factory,
        }
    }

    /// Returns a factory using the runtime fee model factory, overriding `config.fee_model`.
    ///
    /// The function is called once per client and should return a fresh model
    /// handle to keep account-specific state isolated.
    #[must_use]
    pub const fn with_fee_model_factory(
        self,
        factory: fn() -> FeeModelHandle,
    ) -> impl SimulatedExecutionClientFactory + Clone {
        ConfiguredSandboxExecutionClientFactory {
            market_filter: None,
            fee_model_factory: Some(factory),
        }
    }
}

impl SimulatedExecutionClientFactory for SandboxExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: Rc<RefCell<Cache>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        ConfiguredSandboxExecutionClientFactory {
            market_filter: None,
            fee_model_factory: None,
        }
        .create(trader_id, name, config, cache)
    }

    fn name(&self) -> &'static str {
        "SANDBOX"
    }

    fn config_type(&self) -> &'static str {
        "SandboxExecutionClientConfig"
    }
}

#[derive(Clone)]
struct ConfiguredSandboxExecutionClientFactory {
    market_filter: Option<crate::execution::MarketFilter>,
    fee_model_factory: Option<fn() -> FeeModelHandle>,
}

impl std::fmt::Debug for ConfiguredSandboxExecutionClientFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfiguredSandboxExecutionClientFactory")
            .field("market_filter", &self.market_filter.is_some())
            .field("fee_model_factory", &self.fee_model_factory.is_some())
            .finish()
    }
}

impl SimulatedExecutionClientFactory for ConfiguredSandboxExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: Rc<RefCell<Cache>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let sandbox_config = config
            .as_any()
            .downcast_ref::<SandboxExecutionClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for SandboxExecutionClientFactory. Expected SandboxExecutionClientConfig, was {config:?}",
                )
            })?
            .clone();

        let client_id = ClientId::from(name);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(LiveClock::default()));

        let core = ExecutionClientCore::new(
            trader_id,
            client_id,
            sandbox_config.venue,
            sandbox_config.oms_type,
            sandbox_config.account_id,
            sandbox_config.account_type,
            sandbox_config.base_currency,
            cache.clone(),
        );

        let client = match self.fee_model_factory {
            Some(factory) => SandboxExecutionClient::new_with_fee_model(
                core,
                sandbox_config,
                clock,
                cache,
                factory(),
            )?,
            None => SandboxExecutionClient::new(core, sandbox_config, clock, cache)?,
        };
        client.set_market_filter(self.market_filter.clone());
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        SandboxExecutionClientFactory.name()
    }

    fn config_type(&self) -> &'static str {
        SandboxExecutionClientFactory.config_type()
    }
}
