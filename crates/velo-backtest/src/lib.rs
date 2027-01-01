// SPDX-License-Identifier: LGPL-3.0-or-later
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

/// A job can fail before producing a report. Preserve the cause across the
/// worker boundary so the daemon can use the existing Finished exit code.
#[derive(Debug)]
pub enum JobError {
    InvalidInput(String),
    Runtime(String),
}

impl JobError {
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::InvalidInput(_) => 2,
            Self::Runtime(_) => 1,
        }
    }
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInput(message) | Self::Runtime(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for JobError {}

// Only explicit validation failures are usage errors. In particular, memory
// leases, strategy staging and data decoding can all fail with plain strings.
impl From<String> for JobError {
    fn from(message: String) -> Self {
        Self::Runtime(message)
    }
}

impl From<anyhow::Error> for JobError {
    fn from(error: anyhow::Error) -> Self {
        // Dataset also serves native callers through anyhow::Result.
        error
            .downcast()
            .unwrap_or_else(|e| Self::Runtime(e.to_string()))
    }
}
