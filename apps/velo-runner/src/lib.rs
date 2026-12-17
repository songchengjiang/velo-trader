//! Velo runner library exports for integration testing of in-process V8 backtest execution.

pub mod in_process_ts;
pub mod replay_source;

mod backtest_cli;
mod opt;
pub use backtest_cli::execute;
