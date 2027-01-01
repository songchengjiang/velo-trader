// SPDX-License-Identifier: LGPL-3.0-or-later
//! JsRuntime creates an entered OwnedIsolate and needs it current at drop.
//! Park it between calls, including when the local executor switches tasks.
use crate::{
    allocator::MemoryBudget,
    guard::{
        DEFAULT_OOM_HEADROOM_BYTES, GuardFault, OomGuard, RuntimeGuard, RuntimeGuardConfig,
        WatchdogScope,
    },
};
use deno_core::{JsRuntime, OpState, v8};
use std::{
    cell::RefCell,
    future::poll_fn,
    pin::{Pin, pin},
    rc::Rc,
    sync::Arc,
    task::Poll,
};

pub(super) struct GuardedJsRuntime {
    runtime: JsRuntime,
    guard: Option<RuntimeGuard>,
    // Rust drops fields in declaration order. JsRuntime teardown can itself
    // allocate and collect, so keep both callbacks alive until it is disposed.
    _oom: OomGuard,
    budget: Arc<MemoryBudget>,
    pub(super) sourcemap: Option<Arc<super::sourcemap::LazyMap>>,
}

struct EnterGuard<'a>(&'a mut v8::Isolate);

impl<'a> EnterGuard<'a> {
    fn new(isolate: &'a mut v8::Isolate) -> Self {
        // SAFETY: All entries are local to this thread and nested strictly
        // within a synchronous call, poll or destructor. Never yield this guard.
        unsafe { isolate.enter() };
        Self(isolate)
    }
}

impl Drop for EnterGuard<'_> {
    fn drop(&mut self) {
        // SAFETY: Nested calls have unwound first, so this is the top entry.
        unsafe { self.0.exit() };
    }
}

// Local async state (including V8 Globals) must also be destroyed while
// entered on cancellation. Pin::set drops in place, even for !Unpin futures.
struct ScopedCall<'a, F> {
    isolate: &'a mut v8::Isolate,
    inner: Pin<&'a mut Option<F>>,
    // Rust drops fields after ScopedCall::drop and its local EnterGuard,
    // even when dropping a cancelled future unwinds through Pin::set.
    _watchdog: Option<WatchdogScope<'a>>,
}

impl<F> Drop for ScopedCall<'_, F> {
    fn drop(&mut self) {
        if self.inner.is_some() {
            let _entry = EnterGuard::new(self.isolate);
            self.inner.set(None);
        }
    }
}

// No context or message access, allocation or reentry from this V8 callback.
extern "C" fn deny_wasm(_: v8::Local<v8::Context>, _: v8::Local<v8::String>) -> bool {
    false
}

impl GuardedJsRuntime {
    pub(super) fn new(
        mut runtime: JsRuntime,
        config: Option<&RuntimeGuardConfig>,
        budget: Arc<MemoryBudget>,
    ) -> Result<Self, String> {
        runtime
            .v8_isolate()
            .set_allow_wasm_code_generation_callback(deny_wasm);
        let guard = config
            .map(|cfg| RuntimeGuard::install(runtime.v8_isolate(), cfg))
            .transpose()?;
        // Install even when the caller opted out of the watchdog.
        let oom = OomGuard::install(
            runtime.v8_isolate(),
            budget.clone(),
            config.map_or(DEFAULT_OOM_HEADROOM_BYTES, |cfg| cfg.oom_headroom_bytes),
        );
        // SAFETY: Balance rusty_v8's implicit initial entry only on success.
        // Earlier errors drop the still-current runtime normally.
        unsafe { runtime.v8_isolate().exit() };
        Ok(Self {
            runtime,
            guard,
            _oom: oom,
            budget,
            sourcemap: None,
        })
    }

    // deno_core 0.371 only clones an Rc here. No V8 access while parked.
    pub(super) fn op_state(&self) -> Rc<RefCell<OpState>> {
        self.runtime.op_state()
    }

    pub(super) fn drop_handles(&mut self, handles: impl Sized) {
        let _entry = EnterGuard::new(self.runtime.v8_isolate());
        drop(handles);
    }

    pub(super) fn guard_fault(&self) -> Option<GuardFault> {
        if self.budget.exceeded() {
            Some(GuardFault::OutOfMemory)
        } else {
            self.guard.as_ref().and_then(RuntimeGuard::fault)
        }
    }

    pub(super) fn check_preconditions(&mut self) -> Result<(), String> {
        if self.budget.exceeded() {
            return Err(GuardFault::OutOfMemory.message().to_owned());
        }
        if let Some(g) = &mut self.guard {
            g.check_preconditions()
                .map_err(|f| f.message().to_owned())?;
        }
        Ok(())
    }

    pub(super) async fn run<T>(
        &mut self,
        start: bool,
        action: impl AsyncFnOnce(&mut JsRuntime) -> Result<T, String>,
    ) -> Result<T, String> {
        self.check_preconditions()?;
        // SAFETY: This is a non-owning handle to the C++ isolate, not a
        // pointer into the mutably borrowed JsRuntime. The exclusive borrow
        // of self keeps its owner alive and on this thread until call drops.
        let mut isolate = unsafe {
            v8::Isolate::from_raw_isolate_ptr(self.runtime.v8_isolate().as_raw_isolate_ptr())
        };
        let result = {
            let inner = pin!(Some(action(&mut self.runtime)));
            let mut call = ScopedCall {
                isolate: &mut isolate,
                inner,
                _watchdog: self.guard.as_mut().map(|g| {
                    let timeout = if start {
                        g.start_timeout()
                    } else {
                        g.callback_timeout()
                    };
                    g.enter(timeout)
                }),
            };
            poll_fn(|cx| {
                let entry = EnterGuard::new(call.isolate);
                let poll = call
                    .inner
                    .as_mut()
                    .as_pin_mut()
                    .expect("polled after completion")
                    .poll(cx);
                // Even a caught RangeError, or a promise that never settles after
                // one, must not let an exhausted strategy finish successfully.
                if self.budget.check_heap(entry.0) {
                    call.inner.set(None);
                    return Poll::Ready(Err(GuardFault::OutOfMemory.message().to_owned()));
                }
                if poll.is_ready() {
                    call.inner.set(None);
                }
                poll
            })
            .await
        };
        if let Some(fault) = self.guard_fault() {
            // A late watchdog fault can discard a successful initialization
            // result containing live Globals. Release those while entered.
            self.drop_handles(result);
            return Err(fault.message().to_owned());
        }
        result.map_err(|err| super::format_v8_exception(err, self.sourcemap.as_deref()))
    }
}

impl Drop for GuardedJsRuntime {
    fn drop(&mut self) {
        // SAFETY: Restore the initial entry for teardown and transfer it to
        // OwnedIsolate::drop, which checks GetCurrent, exits and disposes.
        unsafe { self.runtime.v8_isolate().enter() };
        if let Some(guard) = self.guard.take() {
            guard.teardown();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deno_core::RuntimeOptions;
    use std::{
        future::pending,
        panic::{AssertUnwindSafe, catch_unwind},
        task::{Context, Waker},
    };

    fn runtime() -> GuardedJsRuntime {
        crate::init_platform();
        let budget = MemoryBudget::new(4096, crate::guard::DEFAULT_HEAP_LIMIT_BYTES);
        let js = JsRuntime::new(RuntimeOptions {
            create_params: Some(
                v8::CreateParams::default().array_buffer_allocator(budget.allocator()),
            ),
            ..Default::default()
        });
        GuardedJsRuntime::new(js, Some(&RuntimeGuardConfig::default()), budget).unwrap()
    }

    #[tokio::test]
    async fn cancelling_with_a_panicking_destructor_disarms_the_watchdog() {
        struct PanicOnDrop;
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("synthetic cancellation panic");
            }
        }

        let mut rt = runtime();
        let sentinel = v8::Isolate::new(Default::default());
        let mut call = Box::pin(rt.run(false, async |_| {
            let _local = PanicOnDrop;
            pending::<()>().await;
            Ok(())
        }));
        assert!(
            call.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let panic = catch_unwind(AssertUnwindSafe(|| drop(call))).unwrap_err();
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"synthetic cancellation panic")
        );
        drop(sentinel); // OwnedIsolate checks that the previous isolate is current again.
        assert_eq!(rt.guard.as_ref().unwrap().watchdog_generation(), 2);
        rt.run(false, async |js| {
            js.execute_script("test", "42").unwrap();
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(rt.guard.as_ref().unwrap().watchdog_generation(), 4);
    }

    #[tokio::test]
    async fn pending_cancel_panic_and_error_restore_the_previous_isolate() {
        let mut a = runtime();
        let mut b = runtime();
        // OwnedIsolate::drop asserts that it is current. Use sentinels to
        // check this while a call is suspended, then after each exit path.
        let sentinel = v8::Isolate::new(Default::default());
        {
            let mut wait = pin!(a.run(false, async |js| {
                let handle = js.execute_script("test", "new Uint8Array(128)").unwrap();
                pending::<()>().await;
                drop(handle);
                Ok(())
            }));
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            b.run(false, async |js| {
                js.execute_script("test", "1+1").unwrap();
                Ok(())
            })
            .await
            .unwrap();
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            drop(sentinel);
        }
        assert_eq!(a.guard.as_ref().unwrap().watchdog_generation(), 2);
        let sentinel = v8::Isolate::new(Default::default());
        let panic = catch_unwind(AssertUnwindSafe(|| {
            let mut call = pin!(a.run::<()>(false, async |_js| panic!("test unwind")));
            let _ = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        }));
        assert!(panic.is_err());
        assert_eq!(a.guard.as_ref().unwrap().watchdog_generation(), 4);
        assert!(
            a.run::<()>(false, async |_| Err("test error".into()))
                .await
                .is_err()
        );
        a.run(false, async |js| {
            js.execute_script("test", "42").unwrap();
            Ok(())
        })
        .await
        .unwrap();
        drop(a);
        drop(b);
        drop(sentinel);
    }

    #[tokio::test]
    async fn caught_oom_wins_even_if_the_future_returns_pending() {
        let mut rt = runtime();
        let mut call = pin!(rt.run(false, async |js| {
            js.execute_script("test", "try { new ArrayBuffer(100000); } catch {}")
                .unwrap();
            pending::<()>().await;
            Ok(())
        }));
        let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        assert!(matches!(poll, Poll::Ready(Err(msg)) if msg.contains("OOM")));
    }

    #[tokio::test]
    async fn backing_store_keeps_allocator_alive_after_dispose() {
        let mut rt = runtime();
        let weak = Arc::downgrade(&rt.budget);
        let store = rt
            .run(false, async |js| {
                let value = js.execute_script("test", "new ArrayBuffer(4096)").unwrap();
                deno_core::scope!(scope, js);
                Ok(
                    v8::Local::<v8::ArrayBuffer>::try_from(v8::Local::new(scope, value))
                        .unwrap()
                        .get_backing_store(),
                )
            })
            .await
            .unwrap();
        drop(rt);
        assert_eq!(weak.upgrade().unwrap().used(), 4096);
        drop(store);
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn repeated_v8_collection_reuses_the_budget() {
        let mut rt = runtime();
        let baseline = rt.budget.used();
        for _ in 0..16 {
            rt.run(false, async |js| {
                js.execute_script("test", "new Uint8Array(4096); void 0")
                    .unwrap();
                js.v8_isolate().low_memory_notification();
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(rt.budget.used(), baseline);
        }
        assert!(!rt.budget.exceeded());
    }
}
