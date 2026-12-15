//! Unified Nautilus-native TS strategy supervisor (`VeloStrategySupervisor`).
//!
//! - **Live & Online Paper**: dynamically attaches/detaches [`VeloStrategyBridge`] (`BridgeMode::Live`)
//!   on `LiveNode` via Nautilus `Controller::create_strategy` / `remove_strategy`, using a lock-free
//!   [`MarketMailbox`] (`ConflatedMailbox`) + binary `strategy_wire` v3 `StepBatch`/`StepDone` +
//!   Fire-and-Forget trade dispatch.
//! - **Replay**: mounts [`MountedBacktestStrategy`] (`BridgeMode::Backtest`) with
//!   synchronous [`SubprocessBacktestStepHandler`] into [`ReplayJobManager`].
//! - **Offline Paper Fixture (`--environment paper --offline`)**: drives the deterministic 3-tick
//!   native Nautilus fixture trace (`paper_sim::offline_paper_fixture_ticks`).

mod async_host;
mod backtest_handler;
mod execution;
mod live_loop;
mod process;
mod registry;
mod replay_run;
mod supervisor;

#[cfg(test)]
mod tests;

use std::time::Duration;

#[allow(unused_imports)]
pub use backtest_handler::{SubprocessBacktestStepHandler, TsBacktestStepHandler};
pub use registry::SupervisorBackend;
pub use supervisor::VeloStrategySupervisor;

const HOST_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HOST_START_TIMEOUT: Duration = Duration::from_secs(4);
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
const QUERY_BUDGET: Duration = Duration::from_secs(5);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(23);
const FIXTURE_INTERVAL: Duration = Duration::from_millis(500);
const MAX_FINISHED_RUNS: usize = 32;
