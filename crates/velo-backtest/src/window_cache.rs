//! Read-only, content-addressed incremental Parquet batches for optimization.
//! Funding, strategy state, and catalog verification stay local to each job.
use crate::{
    budget::{HostMemory, MemoryLease},
    opt::TimeWindow,
};
use nautilus_model::{data::Data, identifiers::InstrumentId};
use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, Mutex},
};
use velo_engine_core::backtest_host::BacktestDataBatch;
use velo_replay::{
    ReplayReader,
    reader::{DecodeControl, ReplaySnapshot},
};

type Batches = Arc<Vec<BacktestDataBatch>>;
const MAX_ENTRIES: usize = 64;
#[derive(Default)]
pub(crate) struct WindowCache(Mutex<VecDeque<Entry>>);

#[derive(PartialEq, Eq)]
struct Key {
    digest: [u8; 32],
    instrument: InstrumentId,
    window: TimeWindow,
    chunk: usize,
}
struct Entry {
    key: Key,
    batches: Batches,
    // DecodedWindow also owns this lease until every scoped worker has joined.
    // Removing a pinned cache entry cannot return live data's bytes to the pool.
    charge: Arc<MemoryLease>,
}

pub(crate) fn retain_batch(
    lease: &mut MemoryLease,
    batch: &BacktestDataBatch,
) -> Result<(), String> {
    // Vec grows initially to four slots, then geometrically.
    let mut bytes = 4 * size_of::<BacktestDataBatch>()
        + batch.data.capacity() * size_of::<Data>()
        + batch.quote_frames.capacity() * size_of::<(InstrumentId, u64)>();
    for item in &batch.data {
        match item {
            Data::BookDeltas(book) => {
                bytes += size_of_val(book.as_ref())
                    + book.deltas.capacity() * size_of::<nautilus_model::data::OrderBookDelta>();
            }
            Data::Quote(_) | Data::Trade(_) | Data::Bar(_) => {}
            _ => return Err("Cannot budget unsupported historical event".into()),
        }
    }
    lease.grow(bytes)
}

impl WindowCache {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn read(
        &self,
        memory: &Arc<HostMemory>,
        control: DecodeControl,
        path: &Path,
        window: TimeWindow,
        instrument: InstrumentId,
        chunk: usize,
        decode: impl FnOnce(ReplayReader, &mut MemoryLease) -> Result<Vec<BacktestDataBatch>, String>,
    ) -> Result<(Batches, Arc<MemoryLease>), String> {
        let _decoder = memory.decoder(chunk, 1)?;
        let mut charge = memory.reserve(size_of::<Entry>())?;
        // If a snapshot will not fit, never borrow unbudgeted bytes or reuse a
        // metadata-only identity. Stream directly without retaining a cache entry.
        let snapshot_memory = memory.reserve(ReplaySnapshot::MAX_BYTES).ok();
        let snapshot = snapshot_memory
            .as_ref()
            .map(|_| ReplaySnapshot::read_with_control(path, &control))
            .transpose()
            .map_err(|e| format!("{}: {e}", path.display()))?
            .flatten();
        let Some(snapshot) = snapshot else {
            drop(snapshot_memory);
            let reader = ReplayReader::open(path, window.from_ms, window.to_ms)
                .map_err(|e| format!("{}: {e}", path.display()))?;
            let batches = decode(reader.with_control(control), &mut charge)?;
            return Ok((Arc::new(batches), Arc::new(charge)));
        };
        let key = Key {
            digest: snapshot
                .digest_with_control(&control)
                .map_err(|e| e.to_string())?,
            window,
            instrument,
            chunk,
        };
        {
            let mut cache = self.0.lock().unwrap();
            if let Some(idx) = cache.iter().position(|e| e.key == key) {
                let entry = cache.remove(idx).unwrap();
                let pinned = (entry.batches.clone(), entry.charge.clone());
                cache.push_back(entry);
                return Ok(pinned);
            }
        }
        let reader = snapshot
            .reader(window.from_ms, window.to_ms)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let batches = Arc::new(decode(reader.with_control(control), &mut charge)?);
        let charge = Arc::new(charge);
        let limit = memory.cache_limit();
        if charge.bytes <= limit && !batches.is_empty() {
            let mut evicted = Vec::new();
            let mut cache = self.0.lock().unwrap();
            if !cache.iter().any(|e| e.key == key) {
                let mut used = cache.iter().map(|e| e.charge.bytes).sum::<usize>();
                while used + charge.bytes > limit || cache.len() >= MAX_ENTRIES {
                    let entry = cache.pop_front().unwrap();
                    used -= entry.charge.bytes;
                    evicted.push(entry);
                }
                cache.push_back(Entry {
                    key,
                    batches: batches.clone(),
                    charge: charge.clone(),
                });
            }
            drop(cache);
            drop(evicted);
        }
        Ok((batches, charge))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn eviction_keeps_pinned_window_charged_until_job_releases_it() {
        let pool = HostMemory::new(1024);
        let pinned = Arc::new(pool.reserve(1024).unwrap());
        let cache = WindowCache::default();
        cache.0.lock().unwrap().push_back(Entry {
            key: Key {
                digest: [1; 32],
                instrument: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                window: TimeWindow {
                    from_ms: 1,
                    to_ms: 2,
                },
                chunk: 1,
            },
            batches: Arc::new(vec![]),
            charge: pinned.clone(),
        });
        cache.0.lock().unwrap().clear();
        assert!(pool.reserve(1).is_err());
        drop(pinned);
        assert_eq!(pool.free(), 1024);
    }
    #[test]
    fn replacing_same_length_file_with_same_mtime_changes_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sample.parquet");
        std::fs::write(&path, b"before").unwrap();
        let time = path.metadata().unwrap().modified().unwrap();
        let first = ReplaySnapshot::read(&path).unwrap().unwrap();
        std::fs::write(&path, b"second").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(time)
            .unwrap();
        assert_eq!(path.metadata().unwrap().modified().unwrap(), time);
        let second = ReplaySnapshot::read(&path).unwrap().unwrap();
        assert_ne!(first.digest(), second.digest());
    }
}
