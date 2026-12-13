//! Pure Velo trading engine core shared by `velod` (Live/Paper/Replay) and `velo-runner`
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
pub mod risk_gate;
pub mod risk_store;
pub mod smart_order_planner;
pub mod strategy_staging;

pub use risk_store::{
    AccountRiskSettings, NukeStartupStatus, OrderIntentStore, OrderListStageToken, RiskLimitUpdate,
    RiskStateStore,
};
