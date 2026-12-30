//! Velo's local command contract and transport adapters.

pub mod binding;
pub mod command;
pub mod data_dir;
pub mod ipc;
pub mod jobs;
pub mod json_envelope;
pub mod manifest;
pub mod protocol;
pub mod sdk_assets;
pub mod strategy;
pub mod strategy_bundle;
pub mod strategy_log;
pub mod strategy_project;
pub mod strategy_step;
#[cfg(feature = "test-support")]
pub mod test_project;

// The CLI does not link the execution adapter. Compile the same wire grammar.
#[path = "../../../vendor/nautilus-hyperliquid/src/dex_scope.rs"]
pub mod dex_scope;
