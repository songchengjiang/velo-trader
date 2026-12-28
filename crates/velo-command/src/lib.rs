//! Velo's local command contract and transport adapters.

pub mod binding;
pub mod command;
pub mod data_dir;
pub mod indicator_registry;
pub mod ipc;
pub mod jobs;
pub mod manifest;
pub mod protocol;
pub mod sdk_assets;
pub mod strategy;
pub mod strategy_project;
pub mod strategy_step;
pub mod strategy_workspace;

// The CLI does not link the execution adapter. Compile the same wire grammar.
#[path = "../../../vendor/nautilus-hyperliquid/src/dex_scope.rs"]
pub mod dex_scope;
