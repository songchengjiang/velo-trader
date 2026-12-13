//! SQLite WAL persistence, schema migrations, exclusive database locking, online backup/restore,
//! and [`velo_engine_core::RiskStateStore`] / [`velo_engine_core::OrderIntentStore`]
//! implementations for `velo-trader`.

pub mod intent_db;

pub use intent_db::{
    AccountRiskSettings, CURRENT_SCHEMA_VERSION, DbBackupReceipt, DbHealthSummary,
    DbRestoreReceipt, IntentDbError, LATEST_SCHEMA_VERSION, MIGRATIONS, MigrationStep,
    NativeOrderAttempt, NukeTaskState, OrderListStageGuard, PRE_MIGRATION_BACKUP_RETENTION,
    PersistedNukeTask, PersistedOrderIntent, PersistedSmartOrderParent, VeloIntentDatabase,
    VeloIntentDatabaseFactory, deterministic_cloid_hex, migration_checksum, parent_to_persisted,
};
