// SPDX-License-Identifier: MIT OR Apache-2.0
//! Velo's local command contract and transport adapters.

pub mod audit_log;
pub mod binding;
pub mod command;
pub mod coverage;
pub mod data_dir;
pub mod ipc;
pub mod job_exports;
pub mod jobs;
pub mod json_envelope;
pub mod manifest;
pub mod protocol;
pub mod risk_config;
pub use risk_config::{
    PERSISTED_RISK_SCHEMA_VERSION, PersistedRiskConfig, StrategyRiskLimit, StrategyRiskState,
};
pub mod sdk_assets;
pub mod strategy;
pub mod strategy_bundle;
pub mod strategy_log;
pub mod strategy_project;
#[cfg(feature = "test-support")]
pub mod test_project;

pub mod dex_scope;
