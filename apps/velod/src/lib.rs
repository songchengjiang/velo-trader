pub mod engine_adapters;
pub mod live_host;
pub mod nuke_manager;
pub mod paper_sim;

pub use velo_engine_core::*;
pub use velo_live_core::{manual_desk, strategy_metrics};
pub mod bridge {
    pub use velo_engine_core::bridge::*;
    pub use velo_live_core::mailbox::{
        DEFAULT_MAILBOX_BAR_CAPACITY, DEFAULT_MAILBOX_TRADE_CAPACITY, MailboxDriver, MarketMailbox,
    };
}
pub mod risk_guard {
    pub use velo_live_core::LiveRiskSupervisor as VeloRiskGuard;
    pub use velo_live_core::risk_supervisor::*;
}

pub use velo_storage::{
    AuditEvent, AuditLog, AuditRecord, PersistedRiskConfig, RiskConfigStore, StrategyRiskLimit,
};

use nautilus_core::consts::NAUTILUS_VERSION;
use nautilus_model::types::fixed::{FIXED_PRECISION, FIXED_PRECISION_STANDARD};
use serde::Serialize;
use thiserror::Error;

pub use velo_command::protocol::Environment;

const HIGH_PRECISION: bool = FIXED_PRECISION > FIXED_PRECISION_STANDARD;
const _: () = assert!(HIGH_PRECISION);

/// Build identifier reported in `process_ready`.
#[must_use]
pub fn engine_build_id() -> &'static str {
    option_env!("VELO_ENGINE_BUILD_LABEL").unwrap_or("velo-engine-0.1.0")
}

#[derive(Debug, Error)]
#[error("could not initialize the Velo trading service: {0}")]
pub struct ServiceError(#[source] Box<dyn std::error::Error>);

#[derive(Debug, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum ServiceStatus {
    ProcessReady {
        engine_build_id: &'static str,
        engine_version: &'static str,
        high_precision: bool,
        service_version: &'static str,
        environment: Environment,
        kernel_initialized: bool,
    },
    ProcessStopped,
}

pub struct Service {
    status: ServiceStatus,
}

impl Service {
    pub fn start(environment: Environment) -> Result<Self, ServiceError> {
        let status = ServiceStatus::ProcessReady {
            engine_build_id: engine_build_id(),
            engine_version: NAUTILUS_VERSION,
            high_precision: HIGH_PRECISION,
            service_version: env!("CARGO_PKG_VERSION"),
            environment,
            kernel_initialized: true,
        };
        Ok(Self { status })
    }

    pub fn status(&self) -> &ServiceStatus {
        &self.status
    }
}
