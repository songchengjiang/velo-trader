//! Read-only, content-addressed incremental Parquet batches for optimization.
//! Funding, strategy state, and catalog verification stay local to each job.
use crate::opt::TimeWindow;
use nautilus_model::{data::Data, identifiers::InstrumentId};
use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, LazyLock, Mutex},
};
use velo_engine_core::backtest_host::BacktestDataBatch;
use velo_replay::{ReplayReader, reader::ReplaySnapshot};

type Batches = Arc<Vec<BacktestDataBatch>>;
const LIMIT: usize = 512 * 1024 * 1024;
const MAX_ENTRIES: usize = 64;
static CACHE: LazyLock<Mutex<VecDeque<Entry>>> = LazyLock::new(Mutex::default);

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
    charge: usize,
}

fn charge(batches: &Vec<BacktestDataBatch>) -> usize {
    let mut bytes = size_of::<Entry>() + batches.capacity() * size_of::<BacktestDataBatch>();
    for batch in batches {
        bytes += batch.data.capacity() * size_of::<Data>()
            + batch.quote_frames.capacity() * size_of::<(InstrumentId, u64)>();
        for item in &batch.data {
            match item {
                Data::BookDeltas(book) => {
                    bytes += size_of_val(book.as_ref())
                        + book.deltas.capacity()
                            * size_of::<nautilus_model::data::OrderBookDelta>();
                }
                Data::Quote(_) => {}
                // Do not cache any future variants with unaccounted heap allocations.
                _ => return usize::MAX,
            }
        }
    }
    bytes
}

pub(crate) fn read(
    path: &Path,
    window: TimeWindow,
    instrument: InstrumentId,
    chunk: usize,
    decode: impl FnOnce(ReplayReader) -> Result<Vec<BacktestDataBatch>, String>,
) -> Result<Batches, String> {
    let snapshot = ReplaySnapshot::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let Some(snapshot) = snapshot else {
        let reader = ReplayReader::open(path, window.from_ms, window.to_ms)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        return decode(reader).map(Arc::new);
    };
    let key = Key {
        digest: snapshot.digest(),
        window,
        instrument,
        chunk,
    };
    {
        let mut cache = CACHE.lock().unwrap();
        if let Some(idx) = cache.iter().position(|e| e.key == key) {
            let entry = cache.remove(idx).unwrap();
            let batches = entry.batches.clone();
            cache.push_back(entry);
            return Ok(batches);
        }
    }
    let reader = snapshot
        .reader(window.from_ms, window.to_ms)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    let batches = Arc::new(decode(reader)?);
    let charge = charge(&batches);
    if charge <= LIMIT && !batches.is_empty() {
        let mut evicted = Vec::new();
        let mut cache = CACHE.lock().unwrap();
        if !cache.iter().any(|e| e.key == key) {
            let mut used = cache.iter().map(|e| e.charge).sum::<usize>();
            while used + charge > LIMIT || cache.len() >= MAX_ENTRIES {
                let entry = cache.pop_front().unwrap();
                used -= entry.charge;
                evicted.push(entry);
            }
            cache.push_back(Entry {
                key,
                batches: batches.clone(),
                charge,
            });
        }
        drop(cache);
        drop(evicted);
    }
    Ok(batches)
}

#[cfg(test)]
mod tests {
    use super::*;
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
