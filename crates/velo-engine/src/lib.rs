//! Shared Velo trading engine library used by both `velod` (Live/Paper/Replay)
//! and `velo-runner` (headless Backtest).
//!
//! Strictly decoupled from `nautilus-live`, `deno_core`, and `v8`.

pub mod backtest_host;
pub mod backtest_strategy_core;
pub mod bridge;
pub mod intent_db;
pub mod manual_desk;
pub mod order_planner;
pub mod risk_gate;
pub mod strategy_staging;

pub use intent_db::{
    CURRENT_SCHEMA_VERSION, DbBackupReceipt, DbHealthSummary, DbRestoreReceipt, IntentDbError,
    MIGRATIONS, MigrationStep, PersistedNukeTask, VeloIntentDatabase, migration_checksum,
};
