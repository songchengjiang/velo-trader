//! Minimal 2-layer JSON index (`manifest.json` + `index/<INSTRUMENT_ID>/<DAY>.json`)
//! and local `catalog.json` v1 projection helpers.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::validate::coin_from_instrument_id;

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardSource {
    L2Book,
    Trades,
    Funding,
}

impl ShardSource {
    pub const fn nautilus_dir_prefix(self) -> &'static str {
        match self {
            Self::L2Book => "data/order_book_depths",
            Self::Trades => "data/trades",
            Self::Funding => "data/funding",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u32,
    pub instruments: Vec<ManifestInstrument>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            version: 1,
            instruments: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestInstrument {
    pub instrument_id: String,
    pub sz_decimals: u8,
    pub from: u64,
    pub to: u64,
    pub days: Vec<ManifestDay>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestDay {
    pub day: String,
    pub sealed: bool,
    #[serde(default = "default_revision_one")]
    pub revision: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyIndex {
    pub instrument_id: String,
    pub day: String,
    pub sealed: bool,
    #[serde(default = "default_revision_one")]
    pub revision: u64,
    pub specs: Vec<SpecSpan>,
    pub shards: Vec<ShardEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gaps: Vec<GapEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revisions: Vec<RevisionNote>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecSpan {
    pub from: u64,
    pub to: u64,
    #[serde(rename = "szDecimals")]
    pub sz_decimals: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardEntry {
    #[serde(default, skip_serializing_if = "ShardOrigin::is_live")]
    pub origin: ShardOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_provider: Option<String>,
    pub source: ShardSource,
    pub from: u64,
    pub to: u64,
    pub path: String,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GapEntry {
    pub from: u64,
    pub to: u64,
    pub reason: String,
    #[serde(default, skip_serializing_if = "GapStatus::is_open")]
    pub status: GapStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healed_revision: Option<u64>,
}

fn default_revision_one() -> u64 {
    1
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardOrigin {
    #[default]
    Live,
    Backfill,
}
impl ShardOrigin {
    fn is_live(&self) -> bool {
        *self == Self::Live
    }
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GapStatus {
    #[default]
    Open,
    HealedByBackfill,
}
impl GapStatus {
    fn is_open(&self) -> bool {
        *self == Self::Open
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevisionNote {
    pub revision: u64,
    pub at_ms: u64,
    pub kind: String,
    pub stream: ShardSource,
    pub provider: String,
    pub shards_added: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ContinuousSegment {
    pub from: u64,
    pub to: u64,
}

impl DailyIndex {
    pub fn new(instrument_id: String, day: String) -> Self {
        Self {
            instrument_id,
            day,
            sealed: false,
            revision: 1,
            revisions: Vec::new(),
            specs: Vec::new(),
            shards: Vec::new(),
            gaps: Vec::new(),
        }
    }

    pub fn normalize(&mut self) {
        self.specs.sort_by_key(|s| s.from);
        self.specs = coalesce_specs(&self.specs);
        self.shards.sort_by(|a, b| {
            (a.source, a.from, a.to, a.path.as_str()).cmp(&(
                b.source,
                b.from,
                b.to,
                b.path.as_str(),
            ))
        });
        self.shards.dedup();
        self.gaps.sort_by_key(|g| (g.from, g.to));
        self.gaps.dedup();
    }

    pub fn upsert_spec(&mut self, from: u64, to: u64, sz_decimals: u8) {
        if from >= to {
            return;
        }
        // Actual market precision supersedes a funding-only fallback, even when
        // the funding hour was published before the precision changed.
        self.specs = self
            .specs
            .drain(..)
            .flat_map(|s| {
                let left = SpecSpan {
                    to: s.to.min(from),
                    ..s.clone()
                };
                let right = SpecSpan {
                    from: s.from.max(to),
                    ..s
                };
                [left, right]
            })
            .collect();
        self.specs.push(SpecSpan {
            from,
            to,
            sz_decimals,
        });
        self.specs.sort_by_key(|s| s.from);
        self.specs = coalesce_specs(&self.specs);
    }

    pub fn ensure_spec_covered(&mut self, mut from: u64, to: u64, sz_decimals: u8) {
        let mut fill = Vec::new();
        self.specs.sort_by_key(|s| s.from);
        for s in &self.specs {
            if from >= to {
                break;
            }
            if from < s.from {
                fill.push(SpecSpan {
                    from,
                    to: to.min(s.from),
                    sz_decimals,
                });
            }
            from = from.max(s.to);
        }
        if from < to {
            fill.push(SpecSpan {
                from,
                to,
                sz_decimals,
            });
        }
        self.specs.extend(fill);
        self.specs = coalesce_specs(&self.specs);
    }

    pub fn heal_gaps(&mut self, from: u64, to: u64, revision: u64) {
        let mut result = Vec::new();
        for gap in self.gaps.drain(..) {
            if !gap.status.is_open() || gap.to <= from || gap.from >= to {
                result.push(gap);
                continue;
            }
            if gap.from < from {
                result.push(GapEntry {
                    to: from,
                    ..gap.clone()
                });
            }
            result.push(GapEntry {
                from: gap.from.max(from),
                to: gap.to.min(to),
                status: GapStatus::HealedByBackfill,
                healed_revision: Some(revision),
                ..gap.clone()
            });
            if to < gap.to {
                result.push(GapEntry { from: to, ..gap });
            }
        }
        self.gaps = result;
    }

    pub fn market_coverage_bounds(&self) -> Option<(u64, u64)> {
        self.shards
            .iter()
            .filter(|s| matches!(s.source, ShardSource::L2Book | ShardSource::Trades))
            .map(|s| (s.from, s.to))
            .reduce(|(f, t), (a, b)| (f.min(a), t.max(b)))
    }

    pub fn coverage_bounds(&self) -> Option<(u64, u64)> {
        let mut min_from = u64::MAX;
        let mut max_to = 0u64;
        for shard in &self.shards {
            min_from = min_from.min(shard.from);
            max_to = max_to.max(shard.to);
        }
        (min_from < max_to).then_some((min_from, max_to))
    }
}

/// Coalesces adjacent/overlapping specs with identical `szDecimals`.
/// Preserves hard boundaries when `szDecimals` changes.
pub fn coalesce_specs(sorted_or_raw: &[SpecSpan]) -> Vec<SpecSpan> {
    let mut specs = sorted_or_raw.to_vec();
    specs.sort_by_key(|s| (s.from, s.to));
    let mut out: Vec<SpecSpan> = Vec::with_capacity(specs.len());
    for s in specs {
        if s.from >= s.to {
            continue;
        }
        if let Some(last) = out.last_mut()
            && last.sz_decimals == s.sz_decimals
            && s.from <= last.to
        {
            last.to = last.to.max(s.to);
            continue;
        }
        out.push(s);
    }
    out
}

/// Derives contiguous playable `[from, to)` segments from `l2_book` shards.
pub fn derive_continuous_segments(shards: &[ShardEntry]) -> Vec<ContinuousSegment> {
    let mut l2: Vec<(u64, u64)> = shards
        .iter()
        .filter(|s| s.source == ShardSource::L2Book)
        .map(|s| (s.from, s.to))
        .collect();
    l2.sort_unstable();
    let mut out: Vec<ContinuousSegment> = Vec::new();
    for (from, to) in l2 {
        if let Some(last) = out.last_mut()
            && from == last.to
        {
            last.to = to;
            continue;
        }
        out.push(ContinuousSegment { from, to });
    }
    out
}

/// Pure `velo-backtest` v1 `catalog.json` serialization structs (strictly no extra keys).
#[derive(Debug, Serialize)]
pub struct CatalogV1 {
    pub version: u32,
    pub instruments: Vec<CatalogV1Entry>,
}

#[derive(Debug, Serialize)]
pub struct CatalogV1Entry {
    pub instrument_id: String,
    pub aliases: Vec<String>,
    pub specs: Vec<CatalogV1Spec>,
    pub shards: Vec<CatalogV1Shard>,
}

#[derive(Debug, Serialize)]
pub struct CatalogV1Spec {
    pub version: u32,
    pub from: u64,
    pub to: u64,
    #[serde(rename = "szDecimals")]
    pub sz_decimals: u8,
}

#[derive(Debug, Serialize)]
pub struct CatalogV1Shard {
    pub source: ShardSource,
    pub time_unit: &'static str,
    pub from: u64,
    pub to: u64,
    pub path: String,
    pub sha256: String,
}

/// Synthesizes a canonical `velo-backtest` v1 `catalog.json` from daily indexes.
pub fn build_catalog_v1(daily_indexes: &[DailyIndex]) -> Result<CatalogV1> {
    let mut grouped: BTreeMap<String, (Vec<SpecSpan>, Vec<ShardEntry>)> = BTreeMap::new();
    for idx in daily_indexes {
        let entry = grouped.entry(idx.instrument_id.clone()).or_default();
        entry.0.extend(idx.specs.iter().cloned());
        entry.1.extend(idx.shards.iter().cloned());
    }

    let mut instruments = Vec::with_capacity(grouped.len());
    for (instrument_id, (raw_specs, mut shards)) in grouped {
        if shards.is_empty() {
            continue;
        }
        let coin = coin_from_instrument_id(&instrument_id)?.to_owned();
        let merged_specs = coalesce_specs(&raw_specs);
        ensure!(
            !merged_specs.is_empty(),
            "missing specs for {instrument_id}"
        );
        let specs = merged_specs
            .into_iter()
            .enumerate()
            .map(|(i, s)| CatalogV1Spec {
                version: (i + 1) as u32,
                from: s.from,
                to: s.to,
                sz_decimals: s.sz_decimals,
            })
            .collect();
        shards.sort_by_key(|a| (a.source, a.from, a.to));
        shards.dedup();
        let v1_shards = shards
            .into_iter()
            .map(|s| CatalogV1Shard {
                source: s.source,
                time_unit: "ms",
                from: s.from,
                to: s.to,
                path: s.path,
                sha256: s.sha256,
            })
            .collect();
        instruments.push(CatalogV1Entry {
            instrument_id,
            aliases: vec![coin],
            specs,
            shards: v1_shards,
        });
    }
    ensure!(!instruments.is_empty(), "cannot build empty catalog v1");
    Ok(CatalogV1 {
        version: 1,
        instruments,
    })
}

pub fn sha256_bytes_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn sha256_file_hex(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut file = File::open(path)
        .with_context(|| format!("failed to open {} for hashing", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Validates a relative POSIX path inside the dataset directory.
pub fn validate_relative_posix_path(path: &str) -> Result<()> {
    ensure!(!path.is_empty(), "empty shard path");
    ensure!(
        !path.contains([':', '\\']) && !path.starts_with('/') && !path.contains("//"),
        "invalid non-POSIX path `{path}`"
    );
    for seg in path.split('/') {
        ensure!(
            !seg.is_empty() && seg != "." && seg != "..",
            "unsafe path segment in `{path}`"
        );
    }
    Ok(())
}

/// Crash-safe atomic file write (`write -> sync_all -> rename`, with Windows sharing retry
/// and Unix parent-directory fsync). Returns the exact bytes written and their SHA-256 hex.
pub fn write_bytes_atomic(path: &Path, bytes: &[u8]) -> Result<String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .with_context(|| format!("failed to create directory {}", parent.display()))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file.json");
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> Result<()> {
        let mut f = File::create(&tmp)
            .with_context(|| format!("failed to create temp file {}", tmp.display()))?;
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);
        rename_with_retry(&tmp, path)?;
        #[cfg(unix)]
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    write_res?;
    Ok(sha256_bytes_hex(bytes))
}

pub fn rename_with_retry(from: &Path, to: &Path) -> Result<()> {
    let mut last_err = None;
    for attempt in 0..5u64 {
        match fs::rename(from, to) {
            Ok(()) => return Ok(()),
            Err(err) if cfg!(windows) && attempt < 4 => {
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(10 * (attempt + 1)));
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to rename {} -> {}", from.display(), to.display())
                });
            }
        }
    }
    Err(last_err
        .map(anyhow::Error::from)
        .unwrap_or_else(|| anyhow::anyhow!("rename retry exhausted")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesce_specs_merges_same_precision_and_splits_changes() {
        let specs = vec![
            SpecSpan {
                from: 100,
                to: 200,
                sz_decimals: 5,
            },
            SpecSpan {
                from: 200,
                to: 300,
                sz_decimals: 5,
            },
            SpecSpan {
                from: 300,
                to: 400,
                sz_decimals: 4,
            },
            SpecSpan {
                from: 400,
                to: 500,
                sz_decimals: 4,
            },
        ];
        let merged = coalesce_specs(&specs);
        assert_eq!(
            merged,
            vec![
                SpecSpan {
                    from: 100,
                    to: 300,
                    sz_decimals: 5
                },
                SpecSpan {
                    from: 300,
                    to: 500,
                    sz_decimals: 4
                },
            ]
        );
    }

    #[test]
    fn continuous_segments_detect_gaps() {
        let mk = |from, to| ShardEntry {
            origin: Default::default(),
            origin_provider: None,
            source: ShardSource::L2Book,
            from,
            to,
            path: format!("data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/{from}_{to}.parquet"),
            sha256: "0".repeat(64),
        };
        let segs = derive_continuous_segments(&[mk(0, 100), mk(100, 200), mk(250, 350)]);
        assert_eq!(
            segs,
            vec![
                ContinuousSegment { from: 0, to: 200 },
                ContinuousSegment { from: 250, to: 350 },
            ]
        );
    }
}
