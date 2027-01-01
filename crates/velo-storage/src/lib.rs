//! Lean persistence layer for Velo Trader:
//! - [`risk_config`]: atomic JSON risk configuration (`<velo_data_dir>/config/risk-<env>.json`).
//! - [`audit_log`]: non-blocking bounded asynchronous JSONL audit log (`<velo_data_dir>/logs/audit-<env>-YYYYMMDD.jsonl`).
//! - [`run_history`]: diagnostic strategy metadata, never used to restore trading authority.

pub mod audit_log;
mod config_file;
pub mod risk_config;
pub mod run_history;
pub mod strategy_log;

pub use audit_log::{AuditEvent, AuditLog, AuditLogHealth, AuditRecord};
pub use risk_config::{
    PERSISTED_RISK_SCHEMA_VERSION, PersistedRiskConfig, RiskConfigStore, StrategyRiskLimit,
    StrategyRiskState,
};
