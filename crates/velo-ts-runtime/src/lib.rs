//! Velo TypeScript strategy runtime library (sole crate depending on `deno_core` / V8).

pub mod channel;
pub mod indicators;
pub mod runtime;

pub use channel::{SharedChannel, StrategyHostChannel};
pub use runtime::{MarketEvent, StrategyRuntime, read_source};
