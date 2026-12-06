//! Rust interface to the pinned NautilusTrader engine.

pub mod hyperliquid;
mod strategy_bridge;

use std::{cell::Cell, io};

use nautilus_common::{enums::Environment, logging::logger::LoggerConfig};
use nautilus_core::consts::NAUTILUS_VERSION;
use nautilus_data::engine::config::DataEngineConfig;
use nautilus_model::{
    identifiers::TraderId,
    types::fixed::{FIXED_PRECISION, FIXED_PRECISION_STANDARD},
};
use nautilus_system::kernel::NautilusKernel;

pub use strategy_bridge::{StrategyQuoteBridge, strategy_fixture_quotes};

const HIGH_PRECISION: bool = FIXED_PRECISION > FIXED_PRECISION_STANDARD;
const _: () = assert!(HIGH_PRECISION);

thread_local! {
    static KERNEL_ACTIVE: Cell<bool> = const { Cell::new(false) };
}

/// Build output reported by the loaded library. The label is set at compile time.
#[inline(never)]
pub fn build_id() -> &'static str {
    option_env!("VELO_ENGINE_BUILD_LABEL").unwrap_or("nautilus-0.69.0+09d9233f")
}

pub fn upstream_version() -> &'static str {
    NAUTILUS_VERSION
}

pub fn high_precision() -> bool {
    HIGH_PRECISION
}

/// An initialized kernel with no clients, credentials or external stores.
/// Nautilus uses a thread-local message bus, so only one instance per thread can be active.
pub struct OfflineKernel(NautilusKernel);

impl OfflineKernel {
    pub fn initialize() -> Result<Self, Box<dyn std::error::Error>> {
        Self::with_data_config(None)
    }

    fn with_data_config(
        data_config: Option<DataEngineConfig>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if KERNEL_ACTIVE.get() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "Nautilus kernel already initialized on this thread",
            )
            .into());
        }

        let logging = LoggerConfig {
            bypass_logging: true,
            ..LoggerConfig::default()
        };
        let mut builder = NautilusKernel::builder(
            String::from("Velo offline"),
            TraderId::new_checked("VELO-001")?,
            Environment::Backtest,
        )
        .with_logging_config(logging)
        .with_load_state(false)
        .with_save_state(false);
        if let Some(data_config) = data_config {
            builder = builder.with_data_engine_config(data_config);
        }
        let kernel = builder.build()?;
        KERNEL_ACTIVE.set(true);
        Ok(Self(kernel))
    }
}

impl Drop for OfflineKernel {
    fn drop(&mut self) {
        self.0.dispose();
        KERNEL_ACTIVE.set(false);
    }
}
