//! Pure Velo trading engine core shared by `velod` (Live/Paper/Replay) and `velo-backtest`
//! (headless Backtest).
//!
//! Strictly decoupled from `rusqlite`, `nautilus-live`, `nautilus-network`,
//! `nautilus-hyperliquid`, `deno_core`, and `v8`.

pub mod backtest_host;
pub mod backtest_strategy_core;
pub mod bridge;
pub mod manual_desk;
pub mod order_planner;
pub mod params;
pub mod risk_guard;
pub mod role_gate;
pub mod strategy_staging;

pub use velo_storage::{
    AuditEvent, AuditLog, AuditRecord, PersistedRiskConfig, RiskConfigStore, StrategyRiskLimit,
};
