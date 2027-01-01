// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fixed backing stores only. Resizable, shared and Wasm memory use V8's
//! separate page allocator and are disabled before module evaluation.
use deno_core::v8;
use std::{
    alloc::{Layout, alloc, alloc_zeroed, dealloc},
    ffi::c_void,
    ptr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

// bootstrap.js retains this store before any strategy can run. After startup
// the trade op only borrows views of it. Other ops exchange records/scalars,
// never serde bytes or v8::ArrayBuffer::new (fatal on allocation failure).
const TRADE_BUFFER_BYTES: usize = 64 * 1024;
// deno_core 0.371.0, 01_core.js:446, callSiteRetBuf = new Uint32Array(2).
const CALL_SITE_BYTES: usize = 2 * size_of::<u32>();
/// Fixed backing stores allocated in addition to the strategy's buffer limit.
pub const DEFAULT_HOST_BUFFER_BYTES: usize = TRADE_BUFFER_BYTES + CALL_SITE_BYTES;
// JSTypedArray::GetBuffer may fatally materialize an on-heap array. The
// pinned rusty_v8 build already puts every nonempty array off heap.
const _: () = assert!(v8::TYPED_ARRAY_MAX_SIZE_IN_HEAP == 0);

pub(crate) struct MemoryBudget {
    buffer_limit: usize,
    heap_limit: usize,
    used: AtomicUsize,
    oom: AtomicBool,
}

impl MemoryBudget {
    pub(crate) fn new(strategy_bytes: usize, heap_limit: usize) -> Arc<Self> {
        Arc::new(Self {
            heap_limit,
            buffer_limit: strategy_bytes.saturating_add(DEFAULT_HOST_BUFFER_BYTES),
            used: AtomicUsize::new(0),
            oom: AtomicBool::new(false),
        })
    }

    pub(crate) fn allocator(self: &Arc<Self>) -> v8::UniqueRef<v8::Allocator> {
        // SAFETY: Transfer exactly one strong reference to the C++ allocator.
        // CreateParams stores a shared_ptr, copied by BackingStore::SetAllocatorFromIsolate.
        // Even a store outliving the isolate keeps this handle and static table valid.
        unsafe { v8::new_rust_allocator(Arc::into_raw(self.clone()), &VTABLE) }
    }

    pub(crate) fn exceeded(&self) -> bool {
        self.oom.load(Ordering::Acquire)
    }

    pub(crate) fn mark_oom(&self) {
        self.oom.store(true, Ordering::Release);
    }

    // A single allocation in new large-object space can cross the configured
    // limit without any GC or near-limit callback. Check before returning to
    // the host, including pending futures. Both budgets share a sticky fault.
    pub(crate) fn check_heap(&self, isolate: &mut v8::Isolate) -> bool {
        if !self.exceeded() && isolate.get_heap_statistics().used_heap_size() > self.heap_limit {
            self.mark_oom();
        }
        self.exceeded()
    }

    fn reject(&self) -> *mut c_void {
        self.mark_oom();
        ptr::null_mut()
    }

    fn allocate(&self, len: usize, allocate: unsafe fn(Layout) -> *mut u8) -> *mut c_void {
        let Some(layout) = layout(len) else {
            return self.reject();
        };
        if self
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(len).filter(|&n| n <= self.buffer_limit)
            })
            .is_err()
        {
            return self.reject();
        }
        // SAFETY: The only callers supply std alloc/alloc_zeroed (or a null
        // test stub), with a validated, nonzero layout. No infallible allocation.
        let data = unsafe { allocate(layout) };
        if data.is_null() {
            self.used.fetch_sub(len, Ordering::Relaxed);
            return self.reject();
        }
        data.cast()
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
}

fn layout(len: usize) -> Option<Layout> {
    // At least malloc alignment for typed views. V8 skips zero-length stores.
    Layout::from_size_align(len.max(1), 16).ok()
}

// These callbacks can run on V8 worker threads. Only non-panicking operations
// on atomics, checked layouts and the global allocator are permitted here.
// In particular, no logging, locks, V8 reentry or unwinding across the ABI.
static VTABLE: v8::RustAllocatorVtable<MemoryBudget> = v8::RustAllocatorVtable {
    allocate: zeroed,
    allocate_uninitialized: uninitialized,
    free,
    drop: release,
};

// SAFETY: The allocator owns a live Arc for every call. V8 requires zeroed bytes.
unsafe extern "C" fn zeroed(budget: &MemoryBudget, len: usize) -> *mut c_void {
    budget.allocate(len, alloc_zeroed)
}

// SAFETY: Same lifetime as zeroed. V8 initializes this memory before JS can read it.
unsafe extern "C" fn uninitialized(budget: &MemoryBudget, len: usize) -> *mut c_void {
    budget.allocate(len, alloc)
}

unsafe extern "C" fn free(budget: &MemoryBudget, data: *mut c_void, len: usize) {
    if !data.is_null()
        && let Some(layout) = layout(len)
    {
        // SAFETY: V8 returns the original pointer and byte length exactly once
        // after the last store reference. Both allocation paths use this layout.
        unsafe { dealloc(data.cast(), layout) };
        budget.used.fetch_sub(len, Ordering::Relaxed);
    }
}

unsafe extern "C" fn release(handle: *const MemoryBudget) {
    // SAFETY: RustAllocator's destructor runs once after all callbacks, consuming
    // the one Arc::into_raw reference. MemoryBudget has no user-defined Drop.
    unsafe { drop(Arc::from_raw(handle)) };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_rolls_back_and_overflow_never_wraps() {
        let b = MemoryBudget::new(usize::MAX, usize::MAX);
        assert!(b.allocate(77, |_| ptr::null_mut()).is_null());
        assert!(b.exceeded());
        assert_eq!(b.used(), 0);
        assert!(b.allocate(usize::MAX, alloc).is_null());
        b.used.store(usize::MAX - 1, Ordering::Relaxed);
        assert!(b.allocate(2, alloc).is_null());
        assert_eq!(b.used(), usize::MAX - 1);
    }

    #[test]
    fn concurrent_allocations_return_every_byte() {
        let b = MemoryBudget::new(0, usize::MAX);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..1000 {
                        // SAFETY: Each thread frees its own successful allocations
                        // with their original sizes before the budget is dropped.
                        unsafe {
                            let a = zeroed(&b, 4096);
                            let c = uninitialized(&b, 4096);
                            assert!(!a.is_null() && !c.is_null());
                            assert_eq!(*a.cast::<u8>(), 0);
                            free(&b, c, 4096);
                            free(&b, a, 4096);
                        }
                    }
                });
            }
        });
        assert_eq!(b.used(), 0);
        assert!(!b.exceeded());
    }
}
