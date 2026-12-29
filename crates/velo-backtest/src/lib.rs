//! Historical market data, streaming playback and native backtest execution.
//! The default `ts` feature adds TypeScript strategies and daemon jobs.

pub mod analytics;
pub mod data;
pub mod execution;
pub mod replay;

#[cfg(feature = "ts")]
mod backtest_cli;
#[cfg(feature = "ts")]
mod budget;
#[cfg(feature = "ts")]
pub mod in_process_ts;
#[cfg(feature = "ts")]
mod optimization;
#[cfg(feature = "ts")]
mod report_html;
#[cfg(feature = "ts")]
mod window_cache;

#[cfg(feature = "ts")]
pub use backtest_cli::{JobDiagnostics, execute, execute_prepared};
#[cfg(feature = "ts")]
pub use budget::MemoryLease;
#[cfg(feature = "ts")]
pub use optimization::WorkerBudget;
