//! Unified Nautilus-native TS strategy supervisor (`VeloStrategySupervisor`).
//!
//! - **Live & Online Paper**: dynamically attaches/detaches [`VeloStrategyBridge`] with a `MailboxDriver`
//!   on LiveNode. A bounded, ordered mailbox feeds a dedicated V8 thread per strategy.
//! - **Offline Paper Fixture (`--environment paper --offline`)**: drives the deterministic 3-tick
//!   native Nautilus fixture trace (`paper_sim::offline_paper_fixture_ticks`).

mod account_snapshot;
mod async_host;
use velo_ts_runtime::driver;
mod execution;
mod live_loop;
mod registry;
mod supervisor;

#[cfg(test)]
mod tests;

use std::time::Duration;

pub use registry::SupervisorBackend;
pub use supervisor::VeloStrategySupervisor;

const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
const QUERY_BUDGET: Duration = Duration::from_secs(5);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(23);
const FIXTURE_INTERVAL: Duration = Duration::from_millis(500);
const MAX_FINISHED_RUNS: usize = 32;
