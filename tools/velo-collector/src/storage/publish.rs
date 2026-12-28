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
        DailyIndex, GapEntry, GapStatus, Manifest, ManifestDay, ManifestInstrument, RevisionNote,
        ShardEntry, ShardOrigin, ShardSource, rename_with_retry, sha256_bytes_hex, sha256_file_hex,
        validate_relative_posix_path, write_bytes_atomic,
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

#[derive(Debug, PartialEq, Eq)]
pub enum BackfillCommitStatus {
    Committed { revision: u64 },
    AlreadyExists,
}

pub enum MarketRows {
    Books(Vec<crate::validate::RawBook>),
    Trades(Vec<crate::validate::RawTrade>),
}

pub struct MarketBackfillCommit {
    pub instrument_id: String,
    pub sz_decimals: u8,
    pub from_ms: u64,
    pub to_ms: u64,
    pub provider: String,
    pub rows: MarketRows,
}

type DayUpdates = BTreeMap<(String, String), DailyIndex>;

struct PublisherState {
    // A quiet instrument may still have a previous-day writer open at UTC midnight.
    open_days: BTreeMap<(String, String), usize>,
    manifest: Manifest,
    daily_indexes: BTreeMap<(String, String), DailyIndex>,
    day_hashes: BTreeMap<(String, String), String>,
    latest_sz_decimals: BTreeMap<String, u8>,
}

pub(super) struct LiveDay {
    key: (String, String),
    publisher: Arc<Publisher>,
}
impl Drop for LiveDay {
    fn drop(&mut self) {
        let mut st = self
            .publisher
            .state
            .lock()
            .expect("publisher mutex poisoned");
        if let Some(n) = st.open_days.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                st.open_days.remove(&self.key);
            }
        }
    }
}

pub struct Publisher {
    out_dir: PathBuf,
    metrics: Arc<Metrics>,
    state: Mutex<PublisherState>,
}

impl PublisherState {
    // Only install a candidate after its index has been atomically replaced.
    fn next_day(&self, key: &(String, String)) -> Result<DailyIndex> {
        let Some(mut d) = self.daily_indexes.get(key).cloned() else {
            return Ok(DailyIndex::new(key.0.clone(), key.1.clone()));
        };
        d.revision = d.revision.checked_add(1).context("revision overflow")?;
        Ok(d)
    }

    // One candidate (and one revision increment) per touched day, even when
    // the same publication also adds a shard or moves an old gap.
    fn edit_day<'a>(
        &self,
        updates: &'a mut DayUpdates,
        key: (String, String),
    ) -> Result<&'a mut DailyIndex> {
        use std::collections::btree_map::Entry;
        Ok(match updates.entry(key) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => {
                let day = self.next_day(e.key())?;
                e.insert(day)
            }
        })
    }

    fn split_gap(&self, updates: &mut DayUpdates, id: &str, gap: &GapEntry) -> Result<()> {
        ensure!(gap.from < gap.to, "empty or backwards gap");
        let mut from = gap.from;
        while from < gap.to {
            let to = gap.to.min(from - from % DAY_MS + DAY_MS);
            let key = (id.to_owned(), utc_day_string(from)?);
            self.edit_day(updates, key)?.gaps.push(GapEntry {
                from,
                to,
                ..gap.clone()
            });
            from = to;
        }
        Ok(())
    }

    // v3 stored the whole outage on the day of recovery. Localize affected
    // open gaps on the first repair, without rewriting unrelated indexes.
    fn localize_legacy_gaps(
        &self,
        updates: &mut DayUpdates,
        id: &str,
        from: u64,
        to: u64,
    ) -> Result<()> {
        for (key, day) in self.daily_indexes.range((id.to_owned(), String::new())..) {
            if key.0 != id {
                break;
            }
            for gap in &day.gaps {
                if gap.status != GapStatus::Open || gap.from >= to || gap.to <= from {
                    continue;
                }
                if gap.from / DAY_MS == (gap.to - 1) / DAY_MS
                    && utc_day_string(gap.from)? == day.day
                {
                    continue;
                }
                self.edit_day(updates, key.clone())?
                    .gaps
                    .retain(|g| g != gap);
                self.split_gap(updates, id, gap)?;
            }
        }
        Ok(())
    }
}

fn require_empty(d: &DailyIndex, source: ShardSource, from: u64, to: u64) -> Result<()> {
    ensure!(
        !d.shards
            .iter()
            .any(|s| s.source == source && s.from < to && from < s.to),
        "overlapping {source:?} shard"
    );
    Ok(())
}

fn note(d: &mut DailyIndex, stream: ShardSource, provider: &str) {
    d.revisions.push(RevisionNote {
        revision: d.revision,
        at_ms: now_utc_ms(),
        kind: "backfill".into(),
        stream,
        provider: provider.into(),
        shards_added: 1,
    });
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
                open_days: Default::default(),
                manifest: recovery.manifest.clone(),
                daily_indexes: recovery.daily_indexes.clone(),
                day_hashes,
                latest_sz_decimals,
            }),
        }
    }

    pub(super) fn pin_live_day(self: &Arc<Self>, id: &str, from: u64) -> Result<LiveDay> {
        let key = (id.to_owned(), utc_day_string(from)?);
        let mut st = self.state.lock().expect("publisher mutex poisoned");
        *st.open_days.entry(key.clone()).or_default() += 1;
        Ok(LiveDay {
            key,
            publisher: self.clone(),
        })
    }

    pub fn out_dir(&self) -> &Path {
        &self.out_dir
    }

    /// Recompute legacy manifests before serving HTTP, even when no new bucket is due.
    pub fn refresh_manifest(&self) -> Result<()> {
        let mut st = self.state.lock().expect("publisher mutex poisoned");
        if st.daily_indexes.is_empty() {
            return Ok(());
        }
        self.rebuild_and_write_manifest_locked(&mut st)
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

        let mut st = self.state.lock().expect("publisher mutex poisoned");
        let key = (commit.instrument_id.clone(), day);
        let mut updates = DayUpdates::new();
        if let Some(gap) = &commit.gap_before {
            st.split_gap(&mut updates, &commit.instrument_id, gap)?;
        }
        let daily = st.edit_day(&mut updates, key)?;
        ensure!(
            !daily.sealed,
            "cannot append live market data to sealed day"
        );
        require_empty(daily, ShardSource::L2Book, commit.from_ms, commit.to_ms)?;
        if commit.trades.is_some() {
            require_empty(daily, ShardSource::Trades, commit.from_ms, commit.to_ms)?;
        }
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

        st.latest_sz_decimals
            .insert(commit.instrument_id.clone(), commit.sz_decimals);
        daily.upsert_spec(commit.from_ms, commit.to_ms, commit.sz_decimals);
        daily.shards.push(depth_entry);
        let mut published_count = 1u64;
        if let Some(t) = trades_entry {
            daily.shards.push(t);
            published_count += 1;
        }
        self.write_days_locked(&mut st, updates)?;
        if let Some(gap) = commit.gap_before {
            self.metrics.record_gap(&gap.reason);
        }
        self.metrics
            .shards_published
            .fetch_add(published_count, Ordering::Relaxed);
        self.metrics
            .last_publish_ms
            .store(now_utc_ms(), Ordering::Relaxed);
        Ok(())
    }

    pub fn commit_market_backfill_shard(
        &self,
        c: MarketBackfillCommit,
    ) -> Result<BackfillCommitStatus> {
        ensure!(
            c.from_ms < c.to_ms && utc_day_string(c.from_ms)? == utc_day_string(c.to_ms - 1)?,
            "invalid or cross-day backfill"
        );
        ensure!(!c.provider.trim().is_empty(), "missing origin provider");
        let source = match &c.rows {
            MarketRows::Books(_) => ShardSource::L2Book,
            MarketRows::Trades(_) => ShardSource::Trades,
        };
        let key = (c.instrument_id.clone(), utc_day_string(c.from_ms)?);
        let mut st = self.state.lock().expect("publisher mutex poisoned");
        let mut updates = DayUpdates::new();
        st.localize_legacy_gaps(&mut updates, &c.instrument_id, c.from_ms, c.to_ms)?;
        let daily = st.edit_day(&mut updates, key)?;
        require_empty(daily, source, c.from_ms, c.to_ms)?;
        for s in &daily.shards {
            if s.source != ShardSource::Funding && s.from < c.to_ms && c.from_ms < s.to {
                ensure!(
                    daily
                        .specs
                        .iter()
                        .filter(|p| p.from < c.to_ms.min(s.to) && p.to > c.from_ms.max(s.from))
                        .all(|p| p.sz_decimals == c.sz_decimals),
                    "market precision conflict"
                );
            }
        }
        let staged = super::writer::stage_archive(&self.out_dir, &c)?;
        let mut entry = self.move_staged_parquet(&c.instrument_id, c.from_ms, c.to_ms, staged)?;
        entry.origin = ShardOrigin::Backfill;
        entry.origin_provider = Some(c.provider.clone());
        daily.shards.push(entry);
        daily.upsert_spec(c.from_ms, c.to_ms, c.sz_decimals);
        daily.heal_gaps(c.from_ms, c.to_ms, daily.revision);
        note(daily, source, &c.provider);
        let revision = daily.revision;
        st.latest_sz_decimals
            .entry(c.instrument_id)
            .or_insert(c.sz_decimals);
        self.write_days_locked(&mut st, updates)?;
        self.published();
        Ok(BackfillCommitStatus::Committed { revision })
    }

    fn published(&self) {
        self.metrics
            .shards_published
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .last_publish_ms
            .store(now_utc_ms(), Ordering::Relaxed);
    }

    pub fn commit_funding_shard(&self, id: &str, sz: u8, h: u64, raw: &[u8]) -> Result<()> {
        self.commit_funding(id, sz, h, raw, None).map(|_| ())
    }

    pub fn commit_funding_backfill_shard(
        &self,
        id: &str,
        sz: u8,
        h: u64,
        raw: &[u8],
        provider: &str,
    ) -> Result<BackfillCommitStatus> {
        ensure!(!provider.trim().is_empty(), "missing origin provider");
        self.commit_funding(id, sz, h, raw, Some(provider))
    }

    fn commit_funding(
        &self,
        id: &str,
        sz: u8,
        h: u64,
        raw: &[u8],
        provider: Option<&str>,
    ) -> Result<BackfillCommitStatus> {
        let coin = crate::validate::coin_from_instrument_id(id)?;
        ensure!(
            sz <= 6
                && h.is_multiple_of(HOUR_MS)
                && crate::validate::validate_funding_history_bytes(raw, coin, h)?,
            "invalid funding shard"
        );
        let key = (id.to_owned(), utc_day_string(h)?);
        let path = format!("data/funding/{id}/{h}.json");
        validate_relative_posix_path(&path)?;
        let file = self.out_dir.join(&path);
        let mut st = self.state.lock().expect("publisher mutex poisoned");
        let mut d = st.next_day(&key)?;
        let to = h.checked_add(HOUR_MS).context("period overflow")?;
        if let Some(existing) = d
            .shards
            .iter()
            .find(|s| s.source == ShardSource::Funding && s.from == h && s.to == to)
        {
            ensure!(
                sha256_file_hex(&self.out_dir.join(&existing.path))? == existing.sha256,
                "existing funding shard hash mismatch"
            );
            return Ok(BackfillCommitStatus::AlreadyExists);
        }
        require_empty(&d, ShardSource::Funding, h, to)?;
        ensure!(
            !d.sealed || provider.is_some(),
            "sealed day requires audited backfill"
        );
        let sha256 = if file.exists() {
            let hash = sha256_file_hex(&file)?;
            ensure!(
                hash == sha256_bytes_hex(raw),
                "conflicting orphan funding file"
            );
            hash
        } else {
            write_bytes_atomic(&file, raw)
                .inspect_err(|_| self.metrics.disk_healthy.store(false, Ordering::Release))?
        };
        d.ensure_spec_covered(h, to, sz);
        d.shards.push(ShardEntry {
            source: ShardSource::Funding,
            from: h,
            to,
            path,
            sha256,
            origin: if provider.is_some() {
                ShardOrigin::Backfill
            } else {
                ShardOrigin::Live
            },
            origin_provider: provider.map(str::to_owned),
        });
        if let Some(provider) = provider {
            note(&mut d, ShardSource::Funding, provider);
        }
        let revision = d.revision;
        st.latest_sz_decimals.entry(id.to_owned()).or_insert(sz);
        self.write_days_locked(&mut st, [(key, d)])?;
        self.published();
        Ok(BackfillCommitStatus::Committed { revision })
    }

    /// Records a standalone gap (for example an empty L2 window) in the corresponding day index.
    pub fn record_gap(&self, instrument_id: &str, gap: GapEntry) -> Result<()> {
        let mut st = self.state.lock().expect("publisher mutex poisoned");
        let mut updates = DayUpdates::new();
        st.split_gap(&mut updates, instrument_id, &gap)?;
        self.write_days_locked(&mut st, updates)?;
        self.metrics.record_gap(&gap.reason);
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
                !d.sealed
                    && k.1.as_str() < current_utc_day
                    && !pending_days.contains(*k)
                    && !st.open_days.contains_key(*k)
            })
            .map(|(k, _)| k.clone())
            .collect();

        for key in &to_seal {
            let mut daily = st.next_day(key)?;
            daily.sealed = true;
            self.write_days_locked(&mut st, [(key.clone(), daily)])?;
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
                .filter(|key| {
                    key.1.as_str() < cutoff_day.as_str() && !st.open_days.contains_key(*key)
                })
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

    /// Inspect only this instrument, without cloning Parquet descriptors on every poll.
    pub fn funding_inventory(
        &self,
        id: &str,
        verify: bool,
    ) -> Result<(Option<u64>, BTreeSet<u64>)> {
        let st = self.state.lock().expect("publisher mutex poisoned");
        let mut first = None;
        let mut existing = BTreeSet::new();
        for ((instrument, _), day) in st.daily_indexes.range((id.to_string(), String::new())..) {
            if instrument != id {
                break;
            }
            for s in &day.shards {
                first = Some(first.map_or(s.from, |v: u64| v.min(s.from)));
                if s.source == ShardSource::Funding && s.to.checked_sub(s.from) == Some(HOUR_MS) {
                    if verify {
                        ensure!(
                            sha256_file_hex(&self.out_dir.join(&s.path))? == s.sha256,
                            "funding hash mismatch: {}",
                            s.path
                        );
                    }
                    existing.insert(s.from);
                }
            }
        }
        Ok((first, existing))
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
        ensure!(
            !abs_path.exists(),
            "refusing to overwrite immutable parquet"
        );
        rename_with_retry(&staged.temp_path, &abs_path)?;
        #[cfg(unix)]
        if let Some(parent) = abs_path.parent()
            && let Ok(dir) = fs::File::open(parent)
        {
            let _ = dir.sync_all();
        }
        Ok(ShardEntry {
            source: staged.source,
            origin: Default::default(),
            origin_provider: None,
            from: from_ms,
            to: to_ms,
            path: rel_path,
            sha256: staged.sha256,
        })
    }

    fn write_days_locked(
        &self,
        st: &mut PublisherState,
        updates: impl IntoIterator<Item = ((String, String), DailyIndex)>,
    ) -> Result<()> {
        for (key, mut daily) in updates {
            daily.normalize();
            let idx_rel = format!("index/{}/{}.json", key.0, key.1);
            validate_relative_posix_path(&idx_rel)?;
            let idx_bytes = serde_json::to_vec_pretty(&daily)?;
            let idx_sha = write_bytes_atomic(&self.out_dir.join(&idx_rel), &idx_bytes)
                .inspect_err(|_| self.metrics.disk_healthy.store(false, Ordering::Release))?;
            st.daily_indexes.insert(key.clone(), daily);
            st.day_hashes.insert(key, idx_sha);
        }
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
            let market = days.iter().any(|d| d.market_coverage_bounds().is_some());
            for d in days {
                if let Some((f, t)) = if market {
                    d.market_coverage_bounds()
                } else {
                    d.coverage_bounds()
                } {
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
                    revision: d.revision,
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
        write_bytes_atomic(&self.out_dir.join("manifest.json"), &manifest_bytes)
            .inspect_err(|_| self.metrics.disk_healthy.store(false, Ordering::Release))?;
        Ok(())
    }
}
