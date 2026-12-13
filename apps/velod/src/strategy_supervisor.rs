//! Unified Nautilus-native TS strategy supervisor (`VeloStrategySupervisor`).
//!
//! Replaces legacy `apps/velod/src/strategy.rs`, `apps/velod/src/strategy/market_transport.rs`,
//! `apps/velod/src/live/strategy_execution.rs`, and `crates/engine-dylib/src/strategy_bridge.rs`.
//!
//! - **Live & Online Paper**: dynamically attaches/detaches [`VeloStrategyBridge`] (`BridgeMode::Live`)
//!   on `LiveNode` via Nautilus `Controller::create_strategy` / `remove_strategy`.
//! - **Replay**: mounts [`MountedBacktestStrategy`] (`BridgeMode::Backtest`) with
//!   synchronous [`SubprocessBacktestStepHandler`] into [`ReplayJobManager`] (supporting pre-mount
//!   before `start` for zero missed frames as well as mid-replay pause-mount).
//! - **Offline Paper Fixture (`--environment paper --offline`)**: drives the deterministic 3-tick
//!   native Nautilus fixture trace (`paper_sim::offline_paper_fixture_ticks`) without `OfflineKernel`
//!   or per-instrument OS relay threads.

mod async_host;
mod backtest_handler;
mod execution;
mod handover;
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
/// Default bounded capacity for high-frequency live market events (quotes, trades, L2 deltas)
/// per strategy. Non-blocking `try_send` keeps slow TS strategies from blocking `LiveNode`.
const LIVE_MARKET_CHANNEL_CAPACITY: usize = 4_096;
/// Default bounded capacity for closed candle (`Bar`) events per strategy. Isolated from the
/// high-frequency market queue so L2/quote storms cannot displace closed candles while still
/// bounding memory under a stalled consumer.
const LIVE_BAR_CHANNEL_CAPACITY: usize = 4_096;
