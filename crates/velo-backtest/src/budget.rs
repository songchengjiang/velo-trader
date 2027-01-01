// SPDX-License-Identifier: LGPL-3.0-or-later
//! One reservation pool for the daemon's queued and running jobs and window cache.
//! Reservations bound admitted work. They do not intercept native allocator calls.
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use velo_command::{
    ipc::MAX_FRAME_BYTES,
    jobs::{CHUNK_BYTES, JobRequest},
};
use velo_ts_runtime::guard::{
    DEFAULT_BUFFER_LIMIT_BYTES, DEFAULT_HEAP_LIMIT_BYTES, DEFAULT_HOST_BUFFER_BYTES,
    DEFAULT_OOM_HEADROOM_BYTES,
};

use crate::WorkerBudget;

pub(crate) const MIB: usize = 1024 * 1024;
const MEMORY_ERROR: &str = "Backtest host memory budget exceeded";

pub(crate) struct HostMemory {
    limit: usize,
    used: AtomicUsize,
}

pub struct MemoryLease {
    pool: Arc<HostMemory>,
    pub(crate) bytes: usize,
}

impl Drop for MemoryLease {
    fn drop(&mut self) {
        self.pool.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

impl HostMemory {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
        })
    }
    pub(crate) fn for_host() -> Arc<Self> {
        let available = sysinfo::System::new().ok().and_then(|mut system| {
            system.refresh_memory();
            if system.total_memory() == 0 {
                return None;
            }
            let available = system.available_memory();
            Some(
                system
                    .cgroup_limits()
                    .map_or(available, |cg| available.min(cg.free_memory)),
            )
        });
        // Preserve half the available RAM for realtime velod and other programs.
        // Fall back to a small, finite pool on unsupported platforms.
        let limit = available.map_or(512 * MIB, |n| usize::try_from(n / 2).unwrap_or(usize::MAX));
        Self::new(
            limit
                .min(8192usize.saturating_mul(MIB))
                .min(isize::MAX as usize),
        )
    }
    pub(crate) fn free(&self) -> usize {
        self.limit - self.used.load(Ordering::Acquire)
    }
    pub(crate) fn cache_limit(&self) -> usize {
        (self.limit / 4).min(512 * MIB)
    }
    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<MemoryLease, String> {
        let mut lease = MemoryLease {
            pool: self.clone(),
            bytes: 0,
        };
        lease.grow(bytes)?;
        Ok(lease)
    }
    pub(crate) fn decoder(
        self: &Arc<Self>,
        chunk: usize,
        sources: usize,
    ) -> Result<MemoryLease, String> {
        if chunk == 0 {
            return Err("chunk-frames must be positive".into());
        }
        let scratch = sources
            .saturating_mul(8 * MIB)
            .saturating_add(2usize.saturating_mul(batch_bytes(chunk)));
        self.reserve(scratch)
    }
}

pub(crate) fn batch_bytes(chunk: usize) -> usize {
    // Permit both removals and insertions on a full 20-level-per-side book.
    // Include slack for the last timestamp group when a chunk boundary falls inside it.
    (4 * MIB).saturating_add(chunk.saturating_mul(16 * 1024))
}

// Each isolate has its own heap, two OOM grants and external backing stores.
// Engine/cache overhead and a copy of one batch are charged once per lane.
pub(crate) fn lane_bytes(instances: usize, chunk: usize, extended: bool) -> usize {
    let isolate = DEFAULT_HEAP_LIMIT_BYTES
        + 2 * DEFAULT_OOM_HEADROOM_BYTES
        + DEFAULT_BUFFER_LIMIT_BYTES
        + DEFAULT_HOST_BUFFER_BYTES
        + if extended {
            DEFAULT_HEAP_LIMIT_BYTES + DEFAULT_BUFFER_LIMIT_BYTES
        } else {
            0
        };
    instances
        .saturating_mul(isolate)
        .saturating_add(32 * MIB)
        .saturating_add(batch_bytes(chunk))
}

impl MemoryLease {
    pub(crate) fn resize(&mut self, bytes: usize) -> Result<(), String> {
        if bytes > self.bytes {
            return self.grow(bytes - self.bytes);
        }
        self.pool
            .used
            .fetch_sub(self.bytes - bytes, Ordering::AcqRel);
        self.bytes = bytes;
        Ok(())
    }

    pub(crate) fn grow(&mut self, bytes: usize) -> Result<(), String> {
        if bytes == 0 {
            return Ok(());
        }
        self.pool
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_add(bytes).filter(|next| *next <= self.pool.limit)
            })
            .map_err(|_| {
                format!(
                    "{MEMORY_ERROR} (requested {bytes} bytes, {} available)",
                    self.pool.free()
                )
            })?;
        self.bytes += bytes;
        Ok(())
    }
}

/// Per-job report ownership outlives the scoped trial workers. An overrun in
/// any lane fails the entire optimization instead of ranking a partial grid.
pub(crate) struct JobHistory {
    ledger: Mutex<MemoryLease>,
    failure: OnceLock<String>,
}
impl JobHistory {
    pub(crate) fn new(lease: MemoryLease) -> Arc<Self> {
        Arc::new(Self {
            ledger: Mutex::new(lease),
            failure: OnceLock::new(),
        })
    }
    pub(crate) fn check(&self) -> Result<(), String> {
        self.failure.get().map_or(Ok(()), |e| Err(e.clone()))
    }
    pub(crate) fn retain(&self, bytes: usize) -> Result<(), String> {
        self.check()?;
        self.ledger
            .lock()
            .unwrap()
            .grow(bytes)
            .inspect_err(|error| {
                let _ = self.failure.set(error.clone());
            })
    }
    /// The curve is moved from the engine to the exporters. Keep it
    /// charged across the handoff, including spare Vec capacity.
    pub(crate) fn reserve_exports(&self, curve: bool, html: bool) -> Result<(), String> {
        let samples = if curve {
            crate::analytics::LIMIT * size_of::<crate::analytics::Point>()
        } else {
            0
        };
        // Compressed tables, chart points and escaped JSON scratch space.
        self.retain(samples + if html { 16 * MIB } else { 0 })
    }
    pub(crate) fn decode_control(
        self: &Arc<Self>,
        stop: Arc<AtomicBool>,
        chunk: usize,
    ) -> crate::data::DecodeControl {
        let history = self.clone();
        crate::data::DecodeControl::new(stop, batch_bytes(chunk)).with_metadata_budget(move |len| {
            // Raw JSON, deserialized strings, path and funding indices.
            history
                .retain(len.saturating_mul(4))
                .map_err(std::io::Error::other)
        })
    }
    pub(crate) fn meter(self: &Arc<Self>) -> crate::execution::host::HistoryMeter {
        let history = self.clone();
        let mut previous = 0;
        let mut orders = MemoryLease {
            pool: self.ledger.lock().unwrap().pool.clone(),
            bytes: 0,
        };
        Box::new(move |events, entries| {
            history.check().map_err(anyhow::Error::msg)?;
            // Native cache/event structures die with this engine. JSON ledger
            // rows live through export. Use separate per-event estimates.
            let result = orders.grow(events.saturating_mul(2048)).and_then(|()| {
                if entries == previous {
                    return Ok(());
                }
                let bytes = entries.saturating_sub(previous).saturating_mul(2048);
                previous = entries;
                history.retain(bytes)
            });
            result.map_err(|error| {
                let _ = history.failure.set(error.clone());
                anyhow::Error::msg(error)
            })
        })
    }
}

impl WorkerBudget {
    /// Includes both writers, one in-flight chunk, the output queue, serialized
    /// messages, and the owned command including argument vector capacity.
    pub fn reserve_session(
        &self,
        request: &JobRequest,
        queue: usize,
    ) -> Result<MemoryLease, String> {
        let input = request.args.capacity() * size_of::<String>()
            + request.args.iter().map(String::capacity).sum::<usize>()
            + request.cwd.capacity()
            + request.session_id.capacity()
            + request.server_instance_id.capacity();
        let bytes = queue
            .saturating_add(3)
            .saturating_mul(CHUNK_BYTES)
            .saturating_add(2 * MAX_FRAME_BYTES)
            .saturating_add(input);
        self.memory.reserve(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn curve_lease_is_per_job_and_remains_until_export_finishes() {
        let bytes = crate::analytics::LIMIT * size_of::<crate::analytics::Point>();
        let pool = HostMemory::new(bytes + 16 * MIB);
        let export = JobHistory::new(pool.reserve(0).unwrap());
        let other = JobHistory::new(pool.reserve(0).unwrap());
        other.reserve_exports(false, false).unwrap();
        export.reserve_exports(true, true).unwrap();
        assert_eq!(pool.free(), 0);
        assert!(other.reserve_exports(true, false).is_err());
        assert!(export.check().is_ok());
        drop(export);
        assert_eq!(pool.free(), bytes + 16 * MIB);
    }

    #[test]
    fn every_isolate_includes_strategy_and_host_backing_stores() {
        assert_eq!(DEFAULT_BUFFER_LIMIT_BYTES, 16 * MIB);
        assert_eq!(DEFAULT_HOST_BUFFER_BYTES, 65_544);
        let heap = DEFAULT_HEAP_LIMIT_BYTES + 2 * DEFAULT_OOM_HEADROOM_BYTES;
        assert_eq!(
            lane_bytes(3, 2048, false),
            3 * (heap + 16 * MIB + 65_544) + 32 * MIB + batch_bytes(2048)
        );
        assert_eq!(
            lane_bytes(3, 2048, true) - lane_bytes(3, 2048, false),
            3 * 80 * MIB
        );
        assert_eq!(lane_bytes(usize::MAX, 1, false), usize::MAX);
    }

    #[test]
    fn overlapping_jobs_release_only_their_own_allocations() {
        let single = lane_bytes(1, 2048, false);
        let pool = HostMemory::new(single * 3);
        let run = pool.reserve(single).unwrap();
        let mut opt = pool.reserve(2 * single).unwrap();
        assert!(opt.grow(1).is_err());
        assert!(opt.grow(usize::MAX).is_err());
        assert_eq!(pool.free(), 0);
        drop(run);
        assert_eq!(pool.free(), single);
        assert!(pool.decoder(usize::MAX, 1).is_err());
        let _decoder = pool.decoder(2048, 1).unwrap();
        drop(opt);
        assert_eq!(pool.free(), single * 3 - _decoder.bytes);
    }

    #[test]
    fn one_lane_exhausting_history_fails_only_its_job_and_keeps_the_ledger_pinned() {
        let pool = HostMemory::new(10 * 1024);
        let a = JobHistory::new(pool.reserve(0).unwrap());
        let b = JobHistory::new(pool.reserve(0).unwrap());
        let (mut one, mut two) = (a.meter(), a.meter());
        one(2, 1).unwrap();
        assert_eq!(pool.free(), 4096);
        one(0, 1).unwrap();
        assert_eq!(pool.free(), 4096);
        assert!(two(2, 1).is_err());
        assert!(one(0, 1).is_err());
        assert!(a.check().is_err());
        assert!(b.check().is_ok());
        drop((one, two));
        assert_eq!(pool.free(), 8192);
        drop(a);
        assert_eq!(pool.free(), 10 * 1024);
    }

    #[test]
    fn resizing_a_finished_engine_charges_only_export_until_drop() {
        let pool = HostMemory::new(100);
        let mut lease = pool.reserve(80).unwrap();
        assert!(lease.resize(101).is_err());
        assert_eq!(pool.free(), 20);
        lease.resize(40).unwrap();
        assert_eq!(pool.free(), 60);
        lease.resize(90).unwrap();
        assert_eq!(pool.free(), 10);
        drop(lease);
        assert_eq!(pool.free(), 100);
    }

    #[test]
    fn concurrent_admission_never_oversubscribes() {
        let pool = HostMemory::new(8);
        let start = std::sync::Barrier::new(16);
        let end = std::sync::Barrier::new(16);
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| {
                    let _lease = pool.reserve(1).ok();
                    start.wait();
                    assert_eq!(pool.free(), 0);
                    end.wait();
                });
            }
        });
        assert_eq!(pool.free(), 8);
    }
}
