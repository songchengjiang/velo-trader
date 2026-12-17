//! Daemon-side backtest and optimization jobs.

pub mod in_process_ts;
pub mod replay_source;

mod backtest_cli;
mod opt;
mod window_cache;
pub use backtest_cli::{JobDiagnostics, execute};
pub use opt::WorkerBudget;
