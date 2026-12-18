//! Pure Velo trading engine core shared by `velod` (Live/Paper/Replay) and `velo-backtest`
//! (headless Backtest).
//!
//! Strictly decoupled from `rusqlite`, `nautilus-live`, `nautilus-network`,
//! `nautilus-hyperliquid`, `deno_core`, and `v8`.

pub mod backtest_host;
pub mod backtest_strategy_core;
pub mod bridge;
pub mod execution;
pub mod manual_desk;
pub mod order_planner;
pub mod params;
pub mod projections;
pub mod risk_guard;
pub mod role_gate;
pub mod strategy_metrics;
pub mod strategy_staging;
pub mod strategy_status;

pub use execution::TsExecutionDriver;
pub use velo_storage::{
    AuditEvent, AuditLog, AuditRecord, PersistedRiskConfig, RiskConfigStore, StrategyRiskLimit,
};

/// An action or log is valid only for the input frame that produced it.
#[derive(Debug)]
pub struct StrategyStepOutcome {
    pub stamp: velo_command::strategy_step::StepStamp,
    pub actions: Vec<velo_command::strategy_step::StrategyTradeAction>,
    pub logs: Vec<String>,
}
