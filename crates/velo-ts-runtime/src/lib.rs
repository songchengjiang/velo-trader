//! Velo TypeScript strategy runtime library (sole crate depending on `deno_core` / V8).

pub mod channel;
pub mod driver;
pub mod guard;
pub mod indicators;
pub mod runtime;

pub use channel::{SharedChannel, StrategyHostChannel};
pub use guard::{GuardFault, RuntimeGuardConfig};
pub use runtime::{MarketEvent, TsStrategyCore, read_source};

/// Initialize V8 before dispatching isolates on independent worker threads.
pub fn init_platform() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| deno_core::JsRuntime::init_platform(None, false));
}
