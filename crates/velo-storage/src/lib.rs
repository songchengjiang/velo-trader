//! Lean persistence layer for Velo Trader:
//! - [`risk_config`]: atomic JSON risk configuration (`<velo_data_dir>/config/risk-<env>.json`).
//! - [`audit_log`]: non-blocking bounded asynchronous JSONL audit log (`<velo_data_dir>/logs/audit-<env>-YYYYMMDD.jsonl`).

pub mod audit_log;
pub mod risk_config;

pub use audit_log::{AuditEvent, AuditLog, AuditRecord};
pub use risk_config::{PersistedRiskConfig, RiskConfigStore, StrategyRiskLimit};
