//! In-process V8 execution safety guards for headless backtest runs.
//!
//! Encapsulates:
//! 1. **Near-heap-limit OOM soft interrupt** (`OomGuard`): wraps `v8`'s `unsafe`
//!    `add_near_heap_limit_callback` / `remove_near_heap_limit_callback` FFI behind an RAII guard.
//!    When the V8 heap approaches its configured limit (default 64 MiB), the callback grants
//!    temporary headroom (default 8 MiB), requests `isolate.terminate_execution()`, and sets an
//!    atomic `oom_flag` so the outer runner marks the strategy `Faulted` and skips `on_stop`.
//!    `OomGuard::unregister` MUST run before `JsRuntime` drops (enforced by `GuardedJsRuntime`).
//! 2. **Generational timeout & cancellation watchdog** (`ExecutionWatchdog`): a single reusable
//!    background thread per runtime that polls every 50 ms without locking or syscalls on the JS
//!    hot path. Tracks `(active_generation, deadline_ms)` with a compare-and-swap termination bit
//!    so an expired check can never terminate a subsequent healthy callback, and polls an optional
//!    external `stop_flag` for prompt cancellation (`Ctrl-C` / `BacktestHostHandle::stop()`).

use std::{
    ffi::c_void,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use deno_core::v8;

/// Default V8 old-generation heap limit for strategy runtimes (64 MiB).
pub const DEFAULT_HEAP_LIMIT_BYTES: usize = 64 * 1024 * 1024;

/// Temporary heap headroom granted upon hitting the near-heap-limit callback (8 MiB).
pub const DEFAULT_OOM_HEADROOM_BYTES: usize = 8 * 1024 * 1024;

/// Default execution time budget for strategy initialization and `on_start` (5 seconds).
pub const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(5);

/// Default execution time budget for per-event strategy callbacks (1 second).
pub const DEFAULT_CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);

/// Default watchdog polling cadence (50 ms).
pub const DEFAULT_WATCHDOG_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Maximum number of temporary headroom grants during termination unwinding.
const MAX_OOM_HEADROOM_GRANTS: usize = 2;

/// Top 2 bits of `active_generation` encode termination and its exact reason atomically so the
/// JS thread never observes a torn read between termination claim and fault classification.
const TERMINATED_TIMEOUT_BIT: u64 = 1 << 62;
const TERMINATED_CANCELLED_BIT: u64 = 1 << 63;
const TERMINATED_MASK: u64 = TERMINATED_TIMEOUT_BIT | TERMINATED_CANCELLED_BIT;

/// Reason why the in-process execution guard interrupted V8 execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GuardFault {
    /// V8 approached the configured heap limit and triggered the soft-OOM interrupt.
    OutOfMemory,
    /// A strategy callback exceeded its wall-clock execution timeout.
    CallbackTimeout,
    /// External cancellation (`stop_flag`) interrupted strategy execution.
    Cancelled,
}

impl GuardFault {
    /// Human-readable fault diagnostic recorded into `StrategyStatus::last_error`.
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self {
            Self::OutOfMemory => "Strategy exceeded V8 heap limit (OOM)",
            Self::CallbackTimeout => "Strategy callback exceeded execution time limit",
            Self::Cancelled => "Strategy execution cancelled",
        }
    }
}

/// Configuration for [`ExecutionGuard`].
#[derive(Clone, Debug)]
pub struct RuntimeGuardConfig {
    pub historical_seed: Option<u64>,
    pub heap_limit_bytes: usize,
    pub oom_headroom_bytes: usize,
    pub start_timeout: Duration,
    pub callback_timeout: Duration,
    pub poll_interval: Duration,
    pub stop_flag: Option<Arc<AtomicBool>>,
}

impl Default for RuntimeGuardConfig {
    fn default() -> Self {
        Self {
            historical_seed: None,
            heap_limit_bytes: DEFAULT_HEAP_LIMIT_BYTES,
            oom_headroom_bytes: DEFAULT_OOM_HEADROOM_BYTES,
            start_timeout: DEFAULT_START_TIMEOUT,
            callback_timeout: DEFAULT_CALLBACK_TIMEOUT,
            poll_interval: DEFAULT_WATCHDOG_POLL_INTERVAL,
            stop_flag: None,
        }
    }
}

impl RuntimeGuardConfig {
    #[must_use]
    pub fn with_stop_flag(mut self, stop_flag: Arc<AtomicBool>) -> Self {
        self.stop_flag = Some(stop_flag);
        self
    }
}

/// Heap-pinned context passed as `data: *mut c_void` to V8's `NearHeapLimitCallback`.
///
/// Remains at a fixed heap address for the entire registration lifetime and is only freed
/// after `isolate.remove_near_heap_limit_callback(...)` returns.
struct NearHeapLimitContext {
    isolate_handle: v8::IsolateHandle,
    oom_triggered: Arc<AtomicBool>,
    headroom_bytes: usize,
    headroom_grants: AtomicUsize,
}

unsafe extern "C" fn near_heap_limit_callback(
    data: *mut c_void,
    current_heap_limit: usize,
    _initial_heap_limit: usize,
) -> usize {
    if data.is_null() {
        return current_heap_limit;
    }
    // SAFETY: `data` was created via `Box::into_raw` inside `OomGuard::install` and remains valid
    // and unmoved until `OomGuard::unregister` calls `remove_near_heap_limit_callback` before
    // reclaiming the box.
    let ctx = unsafe { &*(data.cast::<NearHeapLimitContext>()) };
    ctx.oom_triggered.store(true, Ordering::SeqCst);
    ctx.isolate_handle.terminate_execution();

    let prev = ctx.headroom_grants.fetch_add(1, Ordering::SeqCst);
    if prev < MAX_OOM_HEADROOM_GRANTS {
        current_heap_limit.saturating_add(ctx.headroom_bytes)
    } else {
        current_heap_limit
    }
}

/// RAII owner of a V8 near-heap-limit callback registration.
///
/// Must be explicitly unregistered via [`OomGuard::unregister`] before its associated V8
/// `Isolate` / `JsRuntime` is dropped.
pub(crate) struct OomGuard {
    ctx_ptr: *mut NearHeapLimitContext,
    oom_triggered: Arc<AtomicBool>,
    registered: bool,
}

impl OomGuard {
    pub(crate) fn install(isolate: &mut v8::OwnedIsolate, headroom_bytes: usize) -> Self {
        let oom_triggered = Arc::new(AtomicBool::new(false));
        let ctx = Box::new(NearHeapLimitContext {
            isolate_handle: isolate.thread_safe_handle(),
            oom_triggered: Arc::clone(&oom_triggered),
            headroom_bytes,
            headroom_grants: AtomicUsize::new(0),
        });
        let ctx_ptr = Box::into_raw(ctx);
        isolate.add_near_heap_limit_callback(near_heap_limit_callback, ctx_ptr.cast::<c_void>());
        Self {
            ctx_ptr,
            oom_triggered,
            registered: true,
        }
    }

    #[must_use]
    pub(crate) fn is_oom(&self) -> bool {
        self.oom_triggered.load(Ordering::Acquire)
    }

    /// Explicitly removes the near-heap-limit callback from V8 and frees the pinned context.
    ///
    /// MUST be called on the isolate thread before `JsRuntime` drops.
    pub(crate) fn unregister(mut self, isolate: &mut v8::OwnedIsolate) {
        if self.registered {
            isolate.remove_near_heap_limit_callback(near_heap_limit_callback, 0);
            self.registered = false;
        }
        if !self.ctx_ptr.is_null() {
            // SAFETY: Callback has just been removed from `isolate`, so V8 can no longer
            // dereference `self.ctx_ptr`. Reclaiming the unique `Box::into_raw` allocation.
            let _ = unsafe { Box::from_raw(self.ctx_ptr) };
            self.ctx_ptr = std::ptr::null_mut();
        }
    }
}

impl Drop for OomGuard {
    fn drop(&mut self) {
        debug_assert!(
            !self.registered,
            "OomGuard dropped while still registered on a V8 Isolate"
        );
        if !self.registered && !self.ctx_ptr.is_null() {
            // SAFETY: Only entered when already unregistered (e.g. if a helper cleared `registered`
            // separately). If `registered` were ever still true in release builds, leaking avoids UAF.
            let _ = unsafe { Box::from_raw(self.ctx_ptr) };
            self.ctx_ptr = std::ptr::null_mut();
        }
    }
}

struct WatchdogShared {
    epoch: Instant,
    /// Even => idle; Odd => active callback generation; `TERMINATED_MASK` => watchdog terminated it
    /// with the exact reason packed into the top 2 bits (`TERMINATED_TIMEOUT_BIT` /
    /// `TERMINATED_CANCELLED_BIT`).
    active_generation: AtomicU64,
    /// Callback deadline in milliseconds since `epoch`.
    deadline_ms: AtomicU64,
    /// Optional external cancellation flag (e.g. `BacktestHostHandle::stop_flag`).
    stop_flag: Option<Arc<AtomicBool>>,
    /// Shutdown signal for the watchdog thread.
    shutdown: AtomicBool,
}

impl WatchdogShared {
    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis().min(u64::MAX as u128) as u64
    }
}

/// Single reusable background watchdog thread guarding a V8 `Isolate` against infinite loops
/// and external stop requests.
pub(crate) struct ExecutionWatchdog {
    shared: Arc<WatchdogShared>,
    next_generation: u64,
    handle: Option<JoinHandle<()>>,
}

impl ExecutionWatchdog {
    pub(crate) fn spawn(
        isolate_handle: v8::IsolateHandle,
        poll_interval: Duration,
        stop_flag: Option<Arc<AtomicBool>>,
    ) -> Result<Self, String> {
        let shared = Arc::new(WatchdogShared {
            epoch: Instant::now(),
            active_generation: AtomicU64::new(0),
            deadline_ms: AtomicU64::new(u64::MAX),
            stop_flag,
            shutdown: AtomicBool::new(false),
        });
        let poll = poll_interval.max(Duration::from_millis(5));
        let worker_shared = Arc::clone(&shared);
        let handle = thread::Builder::new()
            .name("velo-v8-watchdog".into())
            .spawn(move || watchdog_loop(worker_shared, isolate_handle, poll))
            .map_err(|err| format!("Failed to spawn V8 watchdog thread: {err}"))?;
        Ok(Self {
            shared,
            next_generation: 1,
            handle: Some(handle),
        })
    }

    #[must_use]
    pub(crate) fn is_stop_requested(&self) -> bool {
        self.shared
            .stop_flag
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    }

    /// Marks the start of a guarded V8 call on the hot path (only atomic stores; zero locks/syscalls).
    /// Returns the odd active generation token to pass to [`Self::leave`].
    #[inline]
    pub(crate) fn enter(&mut self, timeout: Duration) -> u64 {
        let generation = self.next_generation;
        self.next_generation = generation.wrapping_add(2);
        if (self.next_generation & TERMINATED_MASK) != 0 || self.next_generation == 0 {
            self.next_generation = 1;
        }
        let timeout_ms = timeout.as_millis().min(u64::MAX as u128) as u64;
        let deadline = self.shared.now_ms().saturating_add(timeout_ms).max(1);
        self.shared.deadline_ms.store(deadline, Ordering::Relaxed);
        self.shared
            .active_generation
            .store(generation, Ordering::Release);
        generation
    }

    /// Marks the end of a guarded V8 call on the hot path (single atomic swap; zero locks/syscalls).
    /// Returns `Some(GuardFault)` if the watchdog terminated this exact generation.
    #[inline]
    pub(crate) fn leave(&self, active_gen: u64) -> Option<GuardFault> {
        let idle_gen = active_gen.wrapping_add(1) & !TERMINATED_MASK;
        let prev = self
            .shared
            .active_generation
            .swap(idle_gen, Ordering::AcqRel);
        if (prev & TERMINATED_CANCELLED_BIT) != 0 {
            Some(GuardFault::Cancelled)
        } else if (prev & TERMINATED_TIMEOUT_BIT) != 0 {
            Some(GuardFault::CallbackTimeout)
        } else {
            None
        }
    }

    pub(crate) fn shutdown(mut self) {
        self.shutdown_inner();
    }

    fn shutdown_inner(&mut self) {
        self.shared.shutdown.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }
}

impl Drop for ExecutionWatchdog {
    fn drop(&mut self) {
        self.shutdown_inner();
    }
}

fn watchdog_loop(
    shared: Arc<WatchdogShared>,
    isolate_handle: v8::IsolateHandle,
    poll_interval: Duration,
) {
    while !shared.shutdown.load(Ordering::Acquire) {
        let generation = shared.active_generation.load(Ordering::Acquire);
        let is_active = (generation & 1) == 1 && (generation & TERMINATED_MASK) == 0;
        if is_active {
            let reason_bit = if shared
                .stop_flag
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            {
                Some(TERMINATED_CANCELLED_BIT)
            } else {
                let deadline = shared.deadline_ms.load(Ordering::Relaxed);
                (shared.now_ms() >= deadline).then_some(TERMINATED_TIMEOUT_BIT)
            };

            if let Some(reason_bit) = reason_bit {
                // Claim termination and publish its exact reason atomically for this generation.
                // If the callback already finished (or advanced to the next generation), CAS fails
                // and we never terminate the next healthy callback.
                if shared
                    .active_generation
                    .compare_exchange(
                        generation,
                        generation | reason_bit,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    isolate_handle.terminate_execution();
                }
            }
        }
        thread::park_timeout(poll_interval);
    }
}

/// Combined per-runtime execution guard managing both [`OomGuard`] and [`ExecutionWatchdog`].
pub(crate) struct RuntimeGuard {
    oom: OomGuard,
    watchdog: ExecutionWatchdog,
    start_timeout: Duration,
    callback_timeout: Duration,
    fault: Option<GuardFault>,
}

impl RuntimeGuard {
    pub(crate) fn install(
        isolate: &mut v8::OwnedIsolate,
        config: &RuntimeGuardConfig,
    ) -> Result<Self, String> {
        let isolate_handle = isolate.thread_safe_handle();
        let oom = OomGuard::install(isolate, config.oom_headroom_bytes);
        let watchdog = match ExecutionWatchdog::spawn(
            isolate_handle,
            config.poll_interval,
            config.stop_flag.clone(),
        ) {
            Ok(w) => w,
            Err(err) => {
                oom.unregister(isolate);
                return Err(err);
            }
        };
        Ok(Self {
            oom,
            watchdog,
            start_timeout: config.start_timeout,
            callback_timeout: config.callback_timeout,
            fault: None,
        })
    }

    #[must_use]
    pub(crate) fn fault(&self) -> Option<GuardFault> {
        if self.oom.is_oom() {
            Some(GuardFault::OutOfMemory)
        } else {
            self.fault
        }
    }

    #[must_use]
    pub(crate) const fn start_timeout(&self) -> Duration {
        self.start_timeout
    }

    #[must_use]
    pub(crate) const fn callback_timeout(&self) -> Duration {
        self.callback_timeout
    }

    pub(crate) fn check_preconditions(&mut self) -> Result<(), GuardFault> {
        if self.oom.is_oom() {
            self.fault = Some(GuardFault::OutOfMemory);
            return Err(GuardFault::OutOfMemory);
        }
        if let Some(fault) = self.fault {
            return Err(fault);
        }
        if self.watchdog.is_stop_requested() {
            self.fault = Some(GuardFault::Cancelled);
            return Err(GuardFault::Cancelled);
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn enter(&mut self, timeout: Duration) -> u64 {
        self.watchdog.enter(timeout)
    }

    #[inline]
    pub(crate) fn leave(&mut self, active_gen: u64) -> Option<GuardFault> {
        let watchdog_fault = self.watchdog.leave(active_gen);
        let fault = if self.oom.is_oom() {
            Some(GuardFault::OutOfMemory)
        } else {
            watchdog_fault
        };
        if let Some(f) = fault {
            self.fault = Some(f);
        }
        fault
    }

    /// Shuts down the watchdog thread and explicitly unregisters the V8 near-heap-limit callback
    /// BEFORE `JsRuntime` drops.
    pub(crate) fn teardown(self, isolate: &mut v8::OwnedIsolate) {
        self.watchdog.shutdown();
        self.oom.unregister(isolate);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use nautilus_model::{
        data::QuoteTick,
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };

    use super::*;
    use crate::{MarketEvent, StrategyRuntime};

    fn sample_quote() -> QuoteTick {
        QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("50000.0"),
            Price::from("50001.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            1_000_000_000.into(),
            1_000_000_000.into(),
        )
    }

    #[tokio::test]
    async fn oom_near_heap_limit_triggers_soft_interrupt_and_blocks_further_js() {
        let source = r#"
            const sink: any[] = [];
            export default {
                on_quote(ctx) {
                    while (true) {
                        sink.push(new Array(262144).fill("velo-oom-payload"));
                    }
                },
                on_stop(ctx) {
                    ctx.log("on_stop should never run after OOM");
                },
            };
        "#;
        let cfg = RuntimeGuardConfig {
            callback_timeout: Duration::from_secs(10),
            ..RuntimeGuardConfig::default()
        };
        let (mut rt, _, _) =
            StrategyRuntime::new_with_guard(Path::new("oom.ts"), source, None, None, Some(cfg))
                .await
                .unwrap();

        let quote = sample_quote();
        let err = rt
            .invoke_market(MarketEvent::Quote(&quote))
            .await
            .expect_err("OOM allocation must fail cleanly without aborting the process");
        assert!(
            rt.is_oom(),
            "expected GuardFault::OutOfMemory, got {:?} (err: {err})",
            rt.guard_fault()
        );
        assert!(err.contains("OOM") || err.contains("heap"), "err={err}");

        // Subsequent calls on the damaged OOM runtime must fail immediately before touching V8.
        let stop_err = rt
            .invoke("on_stop", None)
            .await
            .expect_err("on_stop must be rejected after OOM");
        assert!(stop_err.contains("OOM") || stop_err.contains("heap"));
        drop(rt);
    }

    #[tokio::test]
    async fn watchdog_terminates_infinite_loop_and_cleans_up() {
        let source = r#"
            export default {
                on_quote() {
                    while (true) {}
                },
            };
        "#;
        let cfg = RuntimeGuardConfig {
            callback_timeout: Duration::from_millis(200),
            poll_interval: Duration::from_millis(25),
            ..RuntimeGuardConfig::default()
        };
        let (mut rt, _, _) =
            StrategyRuntime::new_with_guard(Path::new("loop.ts"), source, None, None, Some(cfg))
                .await
                .unwrap();

        let started = Instant::now();
        let quote = sample_quote();
        let err = rt
            .invoke_market(MarketEvent::Quote(&quote))
            .await
            .expect_err("infinite loop must be terminated by watchdog");
        let elapsed = started.elapsed();
        assert_eq!(rt.guard_fault(), Some(GuardFault::CallbackTimeout));
        assert!(err.contains("time limit"), "err={err}");
        assert!(
            elapsed < Duration::from_secs(2),
            "watchdog took too long: {elapsed:?}"
        );
        drop(rt);
    }

    #[tokio::test]
    async fn watchdog_interrupts_loop_promptly_on_external_stop_flag() {
        let source = r#"
            export default {
                on_quote() {
                    while (true) {}
                },
            };
        "#;
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop_trigger = Arc::clone(&stop_flag);
        let cfg = RuntimeGuardConfig {
            callback_timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(25),
            stop_flag: Some(stop_flag),
            ..RuntimeGuardConfig::default()
        };
        let (mut rt, _, _) =
            StrategyRuntime::new_with_guard(Path::new("cancel.ts"), source, None, None, Some(cfg))
                .await
                .unwrap();

        let stopper = thread::spawn(move || {
            thread::sleep(Duration::from_millis(80));
            stop_trigger.store(true, Ordering::Release);
        });

        let started = Instant::now();
        let quote = sample_quote();
        let err = rt
            .invoke_market(MarketEvent::Quote(&quote))
            .await
            .expect_err("stop_flag must cancel running JS loop");
        let elapsed = started.elapsed();
        stopper.join().unwrap();

        assert_eq!(rt.guard_fault(), Some(GuardFault::Cancelled));
        assert!(err.contains("cancelled"), "err={err}");
        assert!(
            elapsed < Duration::from_millis(600),
            "cancellation took too long: {elapsed:?}"
        );
        drop(rt);
    }

    #[tokio::test]
    async fn guarded_healthy_callbacks_complete_repeatedly_without_false_positives() {
        let source = r#"
            let count = 0;
            export default {
                on_quote(ctx) {
                    count += 1;
                    if (count % 10 === 0) {
                        ctx.log(`n=${count}`);
                    }
                },
            };
        "#;
        let cfg = RuntimeGuardConfig {
            callback_timeout: Duration::from_secs(1),
            poll_interval: Duration::from_millis(25),
            ..RuntimeGuardConfig::default()
        };
        let (mut rt, _, _) =
            StrategyRuntime::new_with_guard(Path::new("healthy.ts"), source, None, None, Some(cfg))
                .await
                .unwrap();

        let quote = sample_quote();
        let mut logs = Vec::new();
        for _ in 0..50 {
            logs.extend(rt.invoke_market(MarketEvent::Quote(&quote)).await.unwrap());
        }
        assert_eq!(logs, ["n=10", "n=20", "n=30", "n=40", "n=50"]);
        assert_eq!(rt.guard_fault(), None);
        drop(rt);
    }
}
