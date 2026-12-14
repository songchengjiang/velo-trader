//! SQLite WAL persistence, single clean schema precheck, exclusive database locking, online
//! backup/restore, and [`velo_engine_core::RiskStateStore`] / [`velo_engine_core::OrderIntentStore`]
//! implementations for `velo-trader`.

pub mod intent_db;

pub use intent_db::{
    AccountRiskSettings, CLEAN_CREATE_SCHEMA_SQL, CURRENT_FORMAT_VERSION, CURRENT_SCHEMA_VERSION,
    DbBackupReceipt, DbHealthSummary, DbRestoreReceipt, IntentDbError, LATEST_SCHEMA_VERSION,
    NativeOrderAttempt, NukeTaskState, OrderListStageGuard, PersistedNukeTask,
    PersistedOrderIntent, PersistedSmartOrderParent, RiskLimitUpdate, VeloIntentDatabase,
    VeloIntentDatabaseFactory, deterministic_cloid_hex, parent_to_persisted, persisted_to_parent,
};
