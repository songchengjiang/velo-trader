// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared strategy, order execution and risk logic for live, paper and historical runs.
//! Simulation hosts, venue adapters and language runtimes live outside this crate.

pub mod bridge;
pub mod execution;
pub mod order_planner;
pub mod params;
pub mod projections;
pub mod risk_guard;
pub mod role_gate;
pub mod strategy_staging;
pub mod strategy_status;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use execution::TsExecutionDriver;
pub use velo_command::{
    PERSISTED_RISK_SCHEMA_VERSION, PersistedRiskConfig, StrategyRiskLimit, StrategyRiskState,
};

/// An action or log is valid only for the input frame that produced it.
#[derive(Debug)]
pub struct StrategyStepOutcome {
    pub stamp: velo_strategy_step::StepStamp,
    pub actions: Vec<velo_strategy_step::StrategyTradeAction>,
    pub logs: Vec<String>,
}
