//! In-process V8 execution safety guards: near-heap-limit OOM soft interrupt + generational watchdog.

use deno_core::v8;
use std::{
    ffi::c_void,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub use crate::allocator::DEFAULT_HOST_BUFFER_BYTES;

pub const DEFAULT_BUFFER_LIMIT_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_HEAP_LIMIT_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_OOM_HEADROOM_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
pub const DEFAULT_WATCHDOG_POLL_INTERVAL: Duration = Duration::from_millis(50);

const MAX_OOM_HEADROOM_GRANTS: usize = 2;
const TERMINATED_TIMEOUT_BIT: u64 = 1 << 62;
const TERMINATED_CANCELLED_BIT: u64 = 1 << 63;
const TERMINATED_MASK: u64 = TERMINATED_TIMEOUT_BIT | TERMINATED_CANCELLED_BIT;

/// Reason why the in-process execution guard interrupted V8 execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GuardFault {
    OutOfMemory,
    CallbackTimeout,
    Cancelled,
}

impl GuardFault {
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self {
            // velod classifies both heap and backing-store faults as fatal
            // by matching this existing wire message.
            Self::OutOfMemory => "Strategy exceeded V8 heap limit (OOM)",
            Self::CallbackTimeout => "Strategy callback exceeded execution time limit",
            Self::Cancelled => "Strategy execution cancelled",
        }
    }
}

/// Configuration for the in-process V8 execution guard.
#[derive(Clone, Debug)]
pub struct RuntimeGuardConfig {
    pub historical_seed: Option<u64>,
    /// Fixed ArrayBuffer backing stores, excluding preallocated host buffers.
    pub buffer_limit_bytes: usize,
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
            buffer_limit_bytes: DEFAULT_BUFFER_LIMIT_BYTES,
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
    pub fn with_bundle_tier(mut self, tier: velo_strategy_bundler::Tier) -> Self {
        let extended = tier == velo_strategy_bundler::Tier::Extended;
        let factor = if extended { 2 } else { 1 };
        self.heap_limit_bytes = DEFAULT_HEAP_LIMIT_BYTES * factor;
        self.buffer_limit_bytes = DEFAULT_BUFFER_LIMIT_BYTES * factor;
        self.start_timeout =
            Duration::from_secs(match (extended, self.historical_seed.is_some()) {
                (false, false) => 4,
                (false, true) => 5,
                (true, false) => 6,
                (true, true) => 8,
            });
        self
    }

    #[must_use]
    pub fn with_stop_flag(mut self, stop_flag: Arc<AtomicBool>) -> Self {
        self.stop_flag = Some(stop_flag);
        self
    }
}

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
    // SAFETY: `data` comes from `Box::into_raw` in `OomGuard::install` and lives until unregistered.
    let ctx = unsafe { &*(data.cast::<NearHeapLimitContext>()) };
    ctx.oom_triggered.store(true, Ordering::SeqCst);
    ctx.isolate_handle.terminate_execution();
    if ctx.headroom_grants.fetch_add(1, Ordering::SeqCst) < MAX_OOM_HEADROOM_GRANTS {
        current_heap_limit.saturating_add(ctx.headroom_bytes)
    } else {
        current_heap_limit
    }
}

struct OomGuard {
    ctx_ptr: *mut NearHeapLimitContext,
    oom_triggered: Arc<AtomicBool>,
    registered: bool,
}

impl OomGuard {
    fn install(isolate: &mut v8::OwnedIsolate, headroom_bytes: usize) -> Self {
        let oom_triggered = Arc::new(AtomicBool::new(false));
        let ctx_ptr = Box::into_raw(Box::new(NearHeapLimitContext {
            isolate_handle: isolate.thread_safe_handle(),
            oom_triggered: Arc::clone(&oom_triggered),
            headroom_bytes,
            headroom_grants: AtomicUsize::new(0),
        }));
        isolate.add_near_heap_limit_callback(near_heap_limit_callback, ctx_ptr.cast::<c_void>());
        Self {
            ctx_ptr,
            oom_triggered,
            registered: true,
        }
    }
    fn is_oom(&self) -> bool {
        self.oom_triggered.load(Ordering::Acquire)
    }
    fn unregister(mut self, isolate: &mut v8::OwnedIsolate) {
        if self.registered {
            isolate.remove_near_heap_limit_callback(near_heap_limit_callback, 0);
            self.registered = false;
        }
        if !self.ctx_ptr.is_null() {
            // SAFETY: Callback removed from `isolate`; reclaiming the unique `Box::into_raw`.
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
            // SAFETY: Already unregistered; reclaiming `Box::into_raw`.
            let _ = unsafe { Box::from_raw(self.ctx_ptr) };
            self.ctx_ptr = std::ptr::null_mut();
        }
    }
}

struct WatchdogShared {
    epoch: Instant,
    active_generation: AtomicU64,
    deadline_ms: AtomicU64,
    stop_flag: Option<Arc<AtomicBool>>,
    shutdown: AtomicBool,
}

impl WatchdogShared {
    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis().min(u64::MAX as u128) as u64
    }
}

struct ExecutionWatchdog {
    shared: Arc<WatchdogShared>,
    next_generation: u64,
    handle: Option<JoinHandle<()>>,
}

impl ExecutionWatchdog {
    fn spawn(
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
        let worker = Arc::clone(&shared);
        let handle = thread::Builder::new()
            .name("velo-v8-watchdog".into())
            .spawn(move || watchdog_loop(worker, isolate_handle, poll))
            .map_err(|err| format!("Failed to spawn V8 watchdog thread: {err}"))?;
        Ok(Self {
            shared,
            next_generation: 1,
            handle: Some(handle),
        })
    }
    fn is_stop_requested(&self) -> bool {
        self.shared
            .stop_flag
            .as_ref()
            .is_some_and(|f| f.load(Ordering::Acquire))
    }
    #[inline]
    fn enter(&mut self, timeout: Duration) -> u64 {
        let generation = self.next_generation;
        self.next_generation = generation.wrapping_add(2);
        if (self.next_generation & TERMINATED_MASK) != 0 || self.next_generation == 0 {
            self.next_generation = 1;
        }
        let timeout_ms = timeout.as_millis().min(u64::MAX as u128) as u64;
        self.shared.deadline_ms.store(
            self.shared.now_ms().saturating_add(timeout_ms).max(1),
            Ordering::Relaxed,
        );
        self.shared
            .active_generation
            .store(generation, Ordering::Release);
        generation
    }
    #[inline]
    fn leave(&self, active_gen: u64) -> Option<GuardFault> {
        let prev = self.shared.active_generation.swap(
            active_gen.wrapping_add(1) & !TERMINATED_MASK,
            Ordering::AcqRel,
        );
        if (prev & TERMINATED_CANCELLED_BIT) != 0 {
            Some(GuardFault::Cancelled)
        } else if (prev & TERMINATED_TIMEOUT_BIT) != 0 {
            Some(GuardFault::CallbackTimeout)
        } else {
            None
        }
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
        if (generation & 1) == 1 && (generation & TERMINATED_MASK) == 0 {
            let reason_bit = if shared
                .stop_flag
                .as_ref()
                .is_some_and(|f| f.load(Ordering::Acquire))
            {
                Some(TERMINATED_CANCELLED_BIT)
            } else {
                (shared.now_ms() >= shared.deadline_ms.load(Ordering::Relaxed))
                    .then_some(TERMINATED_TIMEOUT_BIT)
            };
            if let Some(bit) = reason_bit
                && shared
                    .active_generation
                    .compare_exchange(
                        generation,
                        generation | bit,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
            {
                isolate_handle.terminate_execution();
            }
        }
        thread::park_timeout(poll_interval);
    }
}

/// Combined per-runtime execution guard managing both OOM soft-interrupt and CPU watchdog.
pub(crate) struct RuntimeGuard {
    oom: OomGuard,
    watchdog: ExecutionWatchdog,
    start_timeout: Duration,
    callback_timeout: Duration,
    fault: Option<GuardFault>,
}

#[must_use = "dropping the scope disarms the watchdog"]
pub(crate) struct WatchdogScope<'a> {
    guard: &'a mut RuntimeGuard,
    generation: u64,
}

impl Drop for WatchdogScope<'_> {
    fn drop(&mut self) {
        self.guard.leave(self.generation);
    }
}

impl RuntimeGuard {
    pub(crate) fn install(
        isolate: &mut v8::OwnedIsolate,
        config: &RuntimeGuardConfig,
    ) -> Result<Self, String> {
        let handle = isolate.thread_safe_handle();
        let oom = OomGuard::install(isolate, config.oom_headroom_bytes);
        let watchdog = match ExecutionWatchdog::spawn(
            handle,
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
        let fault = if self.oom.is_oom() {
            Some(GuardFault::OutOfMemory)
        } else if let Some(f) = self.fault {
            Some(f)
        } else if self.watchdog.is_stop_requested() {
            Some(GuardFault::Cancelled)
        } else {
            None
        };
        if let Some(f) = fault {
            self.fault = Some(f);
            return Err(f);
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn enter(&mut self, timeout: Duration) -> WatchdogScope<'_> {
        WatchdogScope {
            generation: self.watchdog.enter(timeout),
            guard: self,
        }
    }

    #[cfg(test)]
    pub(crate) fn watchdog_generation(&self) -> u64 {
        self.watchdog
            .shared
            .active_generation
            .load(Ordering::Acquire)
    }

    #[inline]
    fn leave(&mut self, active_gen: u64) {
        let watchdog_fault = self.watchdog.leave(active_gen);
        let fault = if self.oom.is_oom() {
            Some(GuardFault::OutOfMemory)
        } else {
            watchdog_fault
        };
        if let Some(f) = fault {
            self.fault = Some(f);
        }
    }

    /// Shuts down watchdog thread and unregisters V8 near-heap-limit callback before `JsRuntime` drops.
    pub(crate) fn teardown(mut self, isolate: &mut v8::OwnedIsolate) {
        self.watchdog.shutdown_inner();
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
    use crate::{MarketEvent, TsStrategyCore};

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
            TsStrategyCore::new_with_guard(Path::new("oom.ts"), source, None, None, Some(cfg))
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
            TsStrategyCore::new_with_guard(Path::new("loop.ts"), source, None, None, Some(cfg))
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
            TsStrategyCore::new_with_guard(Path::new("cancel.ts"), source, None, None, Some(cfg))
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
            TsStrategyCore::new_with_guard(Path::new("healthy.ts"), source, None, None, Some(cfg))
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

    async fn small_runtime(source: &str) -> Result<TsStrategyCore, String> {
        let cfg = RuntimeGuardConfig {
            buffer_limit_bytes: 4096,
            ..Default::default()
        };
        TsStrategyCore::new_with_guard(Path::new("buffers.ts"), source, None, None, Some(cfg))
            .await
            .map(|(rt, _, _)| rt)
    }

    #[tokio::test]
    async fn direct_and_caught_buffer_failures_are_sticky_during_load_and_callbacks() {
        for expr in ["new Uint8Array(4097)", "new ArrayBuffer(4097)"] {
            for stmt in [format!("{expr};"), format!("try {{ {expr}; }} catch {{}}")] {
                let src = format!("{stmt} export default {{ on_quote() {{}} }};");
                let err = small_runtime(&src).await.err().expect("module OOM");
                assert!(err.contains("OOM"), "{err}");
                let src = format!("export default {{ on_quote() {{ {stmt} }} }};");
                let mut rt = small_runtime(&src).await.unwrap();
                let err = rt
                    .invoke_market(MarketEvent::Quote(&sample_quote()))
                    .await
                    .unwrap_err();
                assert!(err.contains("exceeded V8 heap limit (OOM)"), "{err}");
                assert!(rt.is_oom());
                assert!(
                    rt.invoke("on_stop", None)
                        .await
                        .unwrap_err()
                        .contains("OOM")
                );
            }
        }
        let mut rt = small_runtime(
            r#"
            export default {
                on_start() {
                    globalThis.a = new ArrayBuffer(4096);
                    try { new Uint8Array(1); } catch {}
                }
            };
        "#,
        )
        .await
        .unwrap();
        assert!(
            rt.start(sample_quote().instrument_id, None, Default::default())
                .await
                .unwrap_err()
                .contains("OOM")
        );
    }

    #[tokio::test]
    async fn default_budget_also_applies_without_watchdog() {
        let source = r#"
            globalThis.held = new ArrayBuffer(16 * 1024 * 1024);
            export default { on_quote() { try { new Uint8Array(1); } catch {} } };
        "#;
        let (mut rt, _, _) = TsStrategyCore::new(Path::new("default.ts"), source, None, None)
            .await
            .unwrap();
        assert!(
            rt.invoke_market(MarketEvent::Quote(&sample_quote()))
                .await
                .is_err()
        );
        assert!(rt.is_oom());
    }

    #[tokio::test]
    async fn page_backed_buffers_are_unavailable_before_strategy_evaluation() {
        small_runtime(r#"
            if (typeof WebAssembly !== "undefined" || typeof SharedArrayBuffer !== "undefined" ||
                typeof ShadowRealm !== "undefined") throw Error("page constructors exposed");
            const a = new Uint8Array(1);
            if (!ArrayBuffer.isView(a) || !(a.buffer instanceof ArrayBuffer) ||
                a.buffer.resizable || a.buffer.resize || a.buffer.grow) throw Error("invalid fixed view");
            for (const factory of [
                () => new WebAssembly.Memory({ initial: 1 }),
                () => new SharedArrayBuffer(1, { maxByteLength: 8192 }).grow(8192),
                () => new ArrayBuffer(1, { maxByteLength: 8192 }),
                () => new ArrayBuffer(1, Object.create({ maxByteLength: 8192 })),
                () => new a.buffer.constructor(1, { maxByteLength: 8192 }),
                () => Reflect.construct(ArrayBuffer.prototype.constructor, [1, { maxByteLength: 8192 }]),
                () => new (class extends ArrayBuffer {})(1, { maxByteLength: 8192 }),
            ]) {
                try { factory(); } catch { continue; }
                throw Error("page allocation succeeded");
            }
            const fixed = a.buffer.slice(0).transfer(4);
            if (fixed.resizable || fixed.byteLength !== 4) throw Error("bad transfer");
            export default { on_quote() {} };
        "#).await.unwrap();
    }

    #[test]
    fn concurrent_isolates_have_independent_budgets_and_survive_peer_oom() {
        crate::init_platform();
        let barrier = std::sync::Barrier::new(4);
        thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let local = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    barrier.wait();
                    local.block_on(async {
                        let mut healthy = small_runtime(
                            r#"
                            globalThis.held = new Uint8Array(4096);
                            export default { on_quote(ctx) { ctx.log(String(held.length)); } };
                        "#,
                        )
                        .await
                        .unwrap();
                        let mut bad = small_runtime(
                            r#"
                            globalThis.held = new ArrayBuffer(4096);
                            export default { on_quote() { held.slice(0); } };
                        "#,
                        )
                        .await
                        .unwrap();
                        let q = sample_quote();
                        assert_eq!(
                            healthy.invoke_market(MarketEvent::Quote(&q)).await.unwrap(),
                            ["4096"]
                        );
                        assert!(bad.invoke_market(MarketEvent::Quote(&q)).await.is_err());
                        assert!(bad.is_oom());
                        drop(bad);
                        assert_eq!(
                            healthy.invoke_market(MarketEvent::Quote(&q)).await.unwrap(),
                            ["4096"]
                        );
                    });
                });
            }
        });
    }
}
