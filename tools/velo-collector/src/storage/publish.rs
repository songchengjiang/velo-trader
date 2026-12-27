//! 6-step atomic publisher for Nautilus-native Parquet shards, funding JSON, and 2-layer indexes.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};

use anyhow::{Context, Result, ensure};

use crate::{
    index::{
        DailyIndex, GapEntry, Manifest, ManifestDay, ManifestInstrument, ShardEntry, ShardSource,
        rename_with_retry, sha256_bytes_hex, validate_relative_posix_path, write_bytes_atomic,
    },
    metrics::Metrics,
    storage::recovery::RecoveryState,
    validate::{DAY_MS, HOUR_MS, now_utc_ms, timestamps_to_filename, utc_day_string},
};

#[derive(Debug)]
pub struct StagedShardFile {
    pub source: ShardSource,
    pub temp_path: PathBuf,
    pub first_ts_ms: u64,
    pub last_ts_ms: u64,
    pub sha256: String,
}

#[derive(Debug)]
pub struct MarketBucketCommit {
    pub instrument_id: String,
    pub sz_decimals: u8,
    pub from_ms: u64,
    pub to_ms: u64,
    pub depth: StagedShardFile,
    pub trades: Option<StagedShardFile>,
    pub gap_before: Option<GapEntry>,
}

struct PublisherState {
    manifest: Manifest,
    daily_indexes: BTreeMap<(String, String), DailyIndex>,
    day_hashes: BTreeMap<(String, String), String>,
    latest_sz_decimals: BTreeMap<String, u8>,
}

pub struct Publisher {
    out_dir: PathBuf,
    metrics: Arc<Metrics>,
    state: Mutex<PublisherState>,
}

impl Publisher {
    pub fn from_recovery(
        out_dir: PathBuf,
        recovery: &RecoveryState,
        metrics: Arc<Metrics>,
    ) -> Self {
        let mut day_hashes = BTreeMap::new();
        let mut latest_sz_decimals = BTreeMap::new();
        for inst in &recovery.manifest.instruments {
            latest_sz_decimals.insert(inst.instrument_id.clone(), inst.sz_decimals);
            for day in &inst.days {
                day_hashes.insert(
                    (inst.instrument_id.clone(), day.day.clone()),
                    day.sha256.clone(),
                );
            }
        }
        Self {
            out_dir,
            metrics,
            state: Mutex::new(PublisherState {
                manifest: recovery.manifest.clone(),
                daily_indexes: recovery.daily_indexes.clone(),
                day_hashes,
                latest_sz_decimals,
            }),
        }
    }

    pub fn out_dir(&self) -> &Path {
        &self.out_dir
    }

    /// Commits a sealed market bucket (`OrderBookDepth` + optional `TradeTick`) atomically.
    pub fn commit_market_bucket(&self, commit: MarketBucketCommit) -> Result<()> {
        ensure!(
            commit.from_ms < commit.to_ms,
            "invalid bucket interval [{}, {})",
            commit.from_ms,
            commit.to_ms
        );
        let day = utc_day_string(commit.from_ms)?;
        let last_day = utc_day_string(commit.to_ms - 1)?;
        ensure!(
            day == last_day,
            "market bucket crosses UTC day boundary ({day} != {last_day})"
        );

        let depth_entry = self.move_staged_parquet(
            &commit.instrument_id,
            commit.from_ms,
            commit.to_ms,
            commit.depth,
        )?;
        let trades_entry = match commit.trades {
            Some(staged) => Some(self.move_staged_parquet(
                &commit.instrument_id,
                commit.from_ms,
                commit.to_ms,
                staged,
            )?),
            None => None,
        };

        let mut st = self.state.lock().expect("publisher mutex poisoned");
        st.latest_sz_decimals
            .insert(commit.instrument_id.clone(), commit.sz_decimals);
        let key = (commit.instrument_id.clone(), day.clone());
        let daily = st
            .daily_indexes
            .entry(key.clone())
            .or_insert_with(|| DailyIndex::new(commit.instrument_id.clone(), day.clone()));

        daily.upsert_spec(commit.from_ms, commit.to_ms, commit.sz_decimals);
        daily.shards.push(depth_entry);
        let mut published_count = 1u64;
        if let Some(t) = trades_entry {
            daily.shards.push(t);
            published_count += 1;
        }
        if let Some(gap) = commit.gap_before {
            self.metrics.record_gap(&gap.reason);
            daily.gaps.push(gap);
        }
        daily.normalize();

        let daily_snapshot = daily.clone();
        self.write_daily_and_manifest_locked(&mut st, &key, &daily_snapshot)?;
        self.metrics
            .shards_published
            .fetch_add(published_count, Ordering::Relaxed);
        self.metrics
            .last_publish_ms
            .store(now_utc_ms(), Ordering::Relaxed);
        Ok(())
    }

    /// Commits a validated raw `fundingHistory` JSON payload for one UTC hour.
    pub fn commit_funding_shard(
        &self,
        instrument_id: &str,
        sz_decimals: u8,
        period_ms: u64,
        raw_bytes: &[u8],
    ) -> Result<()> {
        let day = utc_day_string(period_ms)?;
        let rel_path = format!(
            "{}/{instrument_id}/{period_ms}.json",
            ShardSource::Funding.nautilus_dir_prefix()
        );
        validate_relative_posix_path(&rel_path)?;
        let abs_path = self.out_dir.join(&rel_path);
        let sha256 = write_bytes_atomic(&abs_path, raw_bytes)?;

        let mut st = self.state.lock().expect("publisher mutex poisoned");
        st.latest_sz_decimals
            .entry(instrument_id.to_owned())
            .or_insert(sz_decimals);
        let key = (instrument_id.to_owned(), day.clone());
        let daily = st
            .daily_indexes
            .entry(key.clone())
            .or_insert_with(|| DailyIndex::new(instrument_id.to_owned(), day.clone()));

        let to_ms = period_ms.checked_add(HOUR_MS).context("period overflow")?;
        daily.upsert_spec(period_ms, to_ms, sz_decimals);
        daily.shards.push(ShardEntry {
            source: ShardSource::Funding,
            from: period_ms,
            to: to_ms,
            path: rel_path,
            sha256,
        });
        daily.normalize();

        let daily_snapshot = daily.clone();
        self.write_daily_and_manifest_locked(&mut st, &key, &daily_snapshot)?;
        self.metrics
            .shards_published
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .last_publish_ms
            .store(now_utc_ms(), Ordering::Relaxed);
        Ok(())
    }

    /// Records a standalone gap (for example an empty L2 window) in the corresponding day index.
    pub fn record_gap(&self, instrument_id: &str, gap: GapEntry) -> Result<()> {
        let day = utc_day_string(gap.from)?;
        let mut st = self.state.lock().expect("publisher mutex poisoned");
        let key = (instrument_id.to_owned(), day.clone());
        let Some(daily) = st.daily_indexes.get_mut(&key) else {
            return Ok(());
        };
        self.metrics.record_gap(&gap.reason);
        daily.gaps.push(gap);
        daily.normalize();
        let daily_snapshot = daily.clone();
        self.write_daily_and_manifest_locked(&mut st, &key, &daily_snapshot)?;
        Ok(())
    }

    /// Marks strictly past UTC days as `sealed = true` once their final funding poll finishes.
    pub fn seal_completed_days(
        &self,
        current_utc_day: &str,
        pending_days: &BTreeSet<(String, String)>,
    ) -> Result<usize> {
        let mut st = self.state.lock().expect("publisher mutex poisoned");
        let to_seal: Vec<(String, String)> = st
            .daily_indexes
            .iter()
            .filter(|(k, d)| {
                !d.sealed && k.1.as_str() < current_utc_day && !pending_days.contains(*k)
            })
            .map(|(k, _)| k.clone())
            .collect();

        for key in &to_seal {
            if let Some(daily) = st.daily_indexes.get_mut(key) {
                daily.sealed = true;
                let snapshot = daily.clone();
                self.write_daily_and_manifest_locked(&mut st, key, &snapshot)?;
            }
        }
        Ok(to_seal.len())
    }

    /// Removes days older than `retention_days` safely:
    /// 1) remove from `manifest.json` and publish;
    /// 2) wait `grace` for in-flight HTTP downloads;
    /// 3) delete old index & shard files from disk.
    pub async fn prune_expired_days(
        &self,
        retention_days: u64,
        now_ms: u64,
        grace: Duration,
    ) -> Result<usize> {
        let cutoff_ms = now_ms.saturating_sub(retention_days.saturating_mul(DAY_MS));
        let cutoff_day = utc_day_string(cutoff_ms)?;

        let doomed: Vec<(String, String, Vec<String>)> = {
            let mut st = self.state.lock().expect("publisher mutex poisoned");
            let expired_keys: Vec<(String, String)> = st
                .daily_indexes
                .keys()
                .filter(|(_, day)| day.as_str() < cutoff_day.as_str())
                .cloned()
                .collect();
            if expired_keys.is_empty() {
                return Ok(0);
            }
            let mut doomed = Vec::with_capacity(expired_keys.len());
            for key in expired_keys {
                if let Some(daily) = st.daily_indexes.remove(&key) {
                    st.day_hashes.remove(&key);
                    let paths = daily.shards.into_iter().map(|s| s.path).collect();
                    doomed.push((key.0, key.1, paths));
                }
            }
            self.rebuild_and_write_manifest_locked(&mut st)?;
            doomed
        };

        if !grace.is_zero() {
            tokio::time::sleep(grace).await;
        }

        for (instrument_id, day, shard_paths) in &doomed {
            let idx_path = self
                .out_dir
                .join(format!("index/{instrument_id}/{day}.json"));
            let _ = fs::remove_file(idx_path);
            for rel in shard_paths {
                let _ = fs::remove_file(self.out_dir.join(rel));
            }
        }
        Ok(doomed.len())
    }

    /// Returns a snapshot of all current daily indexes (used by tests and `check`).
    pub fn snapshot_daily_indexes(&self) -> Vec<DailyIndex> {
        let st = self.state.lock().expect("publisher mutex poisoned");
        st.daily_indexes.values().cloned().collect()
    }

    fn move_staged_parquet(
        &self,
        instrument_id: &str,
        from_ms: u64,
        to_ms: u64,
        staged: StagedShardFile,
    ) -> Result<ShardEntry> {
        let filename = timestamps_to_filename(staged.first_ts_ms, staged.last_ts_ms)?;
        let rel_path = format!(
            "{}/{instrument_id}/{filename}",
            staged.source.nautilus_dir_prefix()
        );
        validate_relative_posix_path(&rel_path)?;
        let abs_path = self.out_dir.join(&rel_path);
        if let Some(parent) = abs_path.parent() {
            fs::create_dir_all(parent)?;
        }
        rename_with_retry(&staged.temp_path, &abs_path)?;
        #[cfg(unix)]
        if let Some(parent) = abs_path.parent()
            && let Ok(dir) = fs::File::open(parent)
        {
            let _ = dir.sync_all();
        }
        Ok(ShardEntry {
            source: staged.source,
            from: from_ms,
            to: to_ms,
            path: rel_path,
            sha256: staged.sha256,
        })
    }

    fn write_daily_and_manifest_locked(
        &self,
        st: &mut PublisherState,
        key: &(String, String),
        daily: &DailyIndex,
    ) -> Result<()> {
        let idx_rel = format!("index/{}/{}.json", key.0, key.1);
        validate_relative_posix_path(&idx_rel)?;
        let idx_bytes = serde_json::to_vec_pretty(daily)?;
        let idx_sha = write_bytes_atomic(&self.out_dir.join(&idx_rel), &idx_bytes)?;
        st.day_hashes.insert(key.clone(), idx_sha);
        self.rebuild_and_write_manifest_locked(st)
    }

    fn rebuild_and_write_manifest_locked(&self, st: &mut PublisherState) -> Result<()> {
        let mut by_inst: BTreeMap<&str, Vec<&DailyIndex>> = BTreeMap::new();
        for daily in st.daily_indexes.values() {
            by_inst
                .entry(daily.instrument_id.as_str())
                .or_default()
                .push(daily);
        }
        let mut instruments = Vec::with_capacity(by_inst.len());
        for (instrument_id, mut days) in by_inst {
            days.sort_by(|a, b| a.day.cmp(&b.day));
            let mut min_from = u64::MAX;
            let mut max_to = 0u64;
            let mut manifest_days = Vec::with_capacity(days.len());
            for d in days {
                if let Some((f, t)) = d.coverage_bounds() {
                    min_from = min_from.min(f);
                    max_to = max_to.max(t);
                }
                let sha256 = st
                    .day_hashes
                    .get(&(d.instrument_id.clone(), d.day.clone()))
                    .cloned()
                    .unwrap_or_else(|| {
                        let b = serde_json::to_vec_pretty(d).unwrap_or_default();
                        sha256_bytes_hex(&b)
                    });
                manifest_days.push(ManifestDay {
                    day: d.day.clone(),
                    sealed: d.sealed,
                    sha256,
                });
            }
            if min_from == u64::MAX {
                min_from = 0;
            }
            let sz_decimals = st
                .latest_sz_decimals
                .get(instrument_id)
                .copied()
                .unwrap_or(0);
            instruments.push(ManifestInstrument {
                instrument_id: instrument_id.to_owned(),
                sz_decimals,
                from: min_from,
                to: max_to,
                days: manifest_days,
            });
        }
        st.manifest = Manifest {
            version: 1,
            instruments,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&st.manifest)?;
        write_bytes_atomic(&self.out_dir.join("manifest.json"), &manifest_bytes)?;
        Ok(())
    }
}
