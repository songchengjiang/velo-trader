pub mod backtest_host;
pub mod bridge;
pub mod intent_db;
pub mod live_host;
pub mod manual_desk;
pub mod order_planner;
pub mod paper_sim;
pub mod risk_gate;

use engine_dylib::OfflineKernel;
use serde::Serialize;
use thiserror::Error;

pub use velo_command::protocol::Environment;

#[derive(Debug, Error)]
#[error("could not initialize the offline engine: {0}")]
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
    _kernel: OfflineKernel,
    status: ServiceStatus,
}

impl Service {
    pub fn start(environment: Environment) -> Result<Self, ServiceError> {
        let kernel = OfflineKernel::initialize().map_err(ServiceError)?;
        let status = ServiceStatus::ProcessReady {
            engine_build_id: engine_dylib::build_id(),
            engine_version: engine_dylib::upstream_version(),
            high_precision: engine_dylib::high_precision(),
            service_version: env!("CARGO_PKG_VERSION"),
            environment,
            kernel_initialized: true,
        };
        Ok(Self {
            _kernel: kernel,
            status,
        })
    }

    pub fn status(&self) -> &ServiceStatus {
        &self.status
    }
}
