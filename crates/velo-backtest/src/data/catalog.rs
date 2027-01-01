// SPDX-License-Identifier: LGPL-3.0-or-later
//! Catalog v1. Coverage is in UTC milliseconds, including warm-up.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    path::{Component, Path, PathBuf},
    str::FromStr,
};

use nautilus_model::identifiers::InstrumentId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    MarketMerge, ReplayError,
    decode::{Key, SourceStream},
};

mod funding;

pub(crate) fn invalid(reason: impl ToString) -> ReplayError {
    ReplayError::Batch(reason.to_string())
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    L2Book,
    /// Independent top-of-book feed. L2-derived quotes stay in the L2 frame.
    Quotes,
    Trades,
    Bars,
    Funding,
    SettlementOracle,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogFile {
    version: u32,
    instruments: Vec<Entry>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    instrument_id: String,
    aliases: Vec<String>,
    specs: Vec<Spec>,
    shards: Vec<Shard>,
}

impl Entry {
    // Catalog loading sorts by source, interval and start time. Keep planning
    // and decoding on the same exact stream, including the bar interval.
    fn stream_shards(&self, req: &RequiredSource) -> &[Shard] {
        let key = (req.source, req.interval_ms);
        let start = self
            .shards
            .partition_point(|s| (s.source, s.interval_ms) < key);
        let rest = &self.shards[start..];
        &rest[..rest.partition_point(|s| (s.source, s.interval_ms) == key)]
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Spec {
    version: u32,
    pub from: i64,
    pub to: i64,
    #[serde(rename = "szDecimals")]
    pub sz: u8,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Shard {
    pub source: Source,
    pub interval_ms: Option<i64>,
    time_unit: String,
    pub from: i64,
    pub to: i64,
    pub path: PathBuf,
    sha256: String,
    #[serde(skip)]
    pub boundary: bool,
}

#[derive(Debug, Clone)]
pub struct RequiredSource {
    pub instrument: String,
    pub source: Source,
    pub interval_ms: Option<i64>,
    pub points_ms: Vec<i64>,
}

#[derive(Debug)]
pub struct Catalog {
    pub(crate) control: super::reader::DecodeControl,
    root: PathBuf,
    aliases: BTreeMap<String, InstrumentId>,
    entries: BTreeMap<InstrumentId, Entry>,
}

pub(crate) fn interval_name(ms: i64) -> Result<&'static str, ReplayError> {
    Ok(match ms {
        60_000 => "1-MINUTE",
        180_000 => "3-MINUTE",
        300_000 => "5-MINUTE",
        900_000 => "15-MINUTE",
        1_800_000 => "30-MINUTE",
        3_600_000 => "1-HOUR",
        7_200_000 => "2-HOUR",
        14_400_000 => "4-HOUR",
        28_800_000 => "8-HOUR",
        43_200_000 => "12-HOUR",
        86_400_000 => "1-DAY",
        259_200_000 => "3-DAY",
        604_800_000 => "1-WEEK",
        _ => return Err(invalid("unsupported fixed bar interval")),
    })
}

fn range(from: i64, to: i64) -> Result<(), ReplayError> {
    if from < 0 || from >= to || nautilus_core::UnixNanos::from_millis_checked(to).is_none() {
        return Err(ReplayError::Window);
    }
    Ok(())
}

impl Catalog {
    pub fn canonical_id(name: &str) -> Option<InstrumentId> {
        velo_command::binding::is_canonical_instrument_id(name)
            .then(|| InstrumentId::from_str(name).ok())
            .flatten()
    }

    pub fn load(path: &Path) -> Result<Self, ReplayError> {
        Self::load_controlled(path, Default::default())
    }

    pub fn load_controlled(
        path: &Path,
        control: super::reader::DecodeControl,
    ) -> Result<Self, ReplayError> {
        control.check()?;
        let path = path.canonicalize()?;
        let root = path
            .parent()
            .ok_or_else(|| invalid("catalog directory"))?
            .to_path_buf();
        let raw: CatalogFile =
            serde_json::from_slice(&control.read_metadata(&path)?).map_err(invalid)?;
        if raw.version != 1 || raw.instruments.is_empty() {
            return Err(invalid("expected catalog v1 instruments"));
        }
        let (mut aliases, mut entries, mut paths) =
            (BTreeMap::new(), BTreeMap::new(), BTreeSet::new());
        for mut e in raw.instruments {
            control.check()?;
            let id = Self::canonical_id(&e.instrument_id)
                .ok_or_else(|| invalid("noncanonical perpetual"))?;
            if entries.contains_key(&id) {
                return Err(invalid("duplicate instrument"));
            }
            for name in &e.aliases {
                if name.is_empty()
                    || name.trim() != name
                    || name.contains('*')
                    || aliases.insert(name.clone(), id).is_some()
                {
                    return Err(invalid("ambiguous instrument or alias"));
                }
            }
            let mut versions = BTreeSet::new();
            e.specs.sort_by_key(|s| s.from);
            if e.specs.is_empty() || e.specs.windows(2).any(|p| p[0].to > p[1].from) {
                return Err(invalid("missing or overlapping specs"));
            }
            for s in &e.specs {
                range(s.from, s.to)?;
                if s.sz > 6 || s.version == 0 || !versions.insert(s.version) {
                    return Err(invalid("invalid spec"));
                }
            }
            for s in &e.shards {
                control.check()?;
                range(s.from, s.to)?;
                if s.time_unit != "ms"
                    || s.sha256.len() != 64
                    || !s.sha256.bytes().all(|c| c.is_ascii_hexdigit())
                    || s.path.as_os_str().is_empty()
                    || s.path.to_string_lossy().contains([':', '\\'])
                    || s.path
                        .components()
                        .any(|c| !matches!(c, Component::Normal(_)))
                    || !paths.insert(s.path.clone())
                {
                    return Err(invalid("invalid shard metadata"));
                }
                match (s.source, s.interval_ms) {
                    (Source::Bars, Some(ms)) => {
                        interval_name(ms)?;
                    }
                    (Source::Bars, None) | (_, Some(_)) => return Err(invalid("invalid interval")),
                    _ => {}
                }
            }
            e.aliases.sort();
            e.shards.sort_by_key(|s| (s.source, s.interval_ms, s.from));
            entries.insert(id, e);
        }
        if entries
            .keys()
            .any(|id| aliases.contains_key(&id.to_string()))
        {
            return Err(invalid("ambiguous instrument or alias"));
        }
        Ok(Self {
            control,
            root,
            aliases,
            entries,
        })
    }

    pub(crate) fn ids(&self) -> impl Iterator<Item = InstrumentId> + '_ {
        self.entries.keys().copied()
    }

    pub(crate) fn fingerprint(&self) -> Result<String, ReplayError> {
        self.control.check()?;
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, &(1, self.entries.values().collect::<Vec<_>>()))
            .map_err(invalid)?;
        self.control.check()?;
        Ok(format!("{:x}", hash.finalize()))
    }

    fn entry(&self, id: InstrumentId) -> Result<&Entry, ReplayError> {
        self.entries
            .get(&id)
            .ok_or_else(|| invalid(format!("unknown instrument {id}")))
    }

    fn market_key(
        &self,
        req: &RequiredSource,
        seen: &mut BTreeSet<Key>,
    ) -> Result<Key, ReplayError> {
        self.control.check()?;
        let key = (req.source, self.resolve(&req.instrument)?, req.interval_ms);
        if matches!(req.source, Source::Funding | Source::SettlementOracle) || !seen.insert(key) {
            return Err(invalid("invalid source requirement"));
        }
        Ok(key)
    }

    /// Intersect the outer metadata bounds of exactly the requested market
    /// streams. Validate the chosen window (including warm-up) separately with
    /// [`Self::validate_coverage`] or [`Self::open`] to check interior gaps.
    pub fn common_bounds<'a>(
        &self,
        required: impl IntoIterator<Item = &'a RequiredSource>,
    ) -> Result<(i64, i64), ReplayError> {
        let mut seen = BTreeSet::new();
        let (mut from, mut to) = (0, i64::MAX);
        for req in required {
            let (_, id, _) = self.market_key(req, &mut seen)?;
            let shards = self.entry(id)?.stream_shards(req);
            let Some(first) = shards.first() else {
                return Err(invalid(format!(
                    "missing required source for {id}: {:?}, interval_ms={:?}",
                    req.source, req.interval_ms
                )));
            };
            from = from.max(first.from);
            to = to.min(shards.iter().fold(first.to, |end, s| end.max(s.to)));
        }
        if seen.is_empty() {
            return Err(invalid("no sources"));
        }
        if from >= to {
            return Err(invalid("empty trading window"));
        }
        Ok((from, to))
    }

    pub(crate) fn streams(
        &self,
        id: InstrumentId,
    ) -> Result<BTreeSet<(Source, Option<i64>)>, ReplayError> {
        Ok(self
            .entry(id)?
            .shards
            .iter()
            .filter(|s| !matches!(s.source, Source::Funding | Source::SettlementOracle))
            .map(|s| (s.source, s.interval_ms))
            .collect())
    }

    pub(crate) fn precision(
        &self,
        id: InstrumentId,
        from: i64,
        to: i64,
    ) -> Result<u8, ReplayError> {
        let sizes: BTreeSet<_> = self
            .entry(id)?
            .specs
            .iter()
            .filter(|s| s.to > from && s.from < to)
            .map(|s| s.sz)
            .collect();
        if sizes.len() != 1 {
            return Err(invalid(
                "execution requires one effective size precision per instrument",
            ));
        }
        Ok(*sizes.first().unwrap())
    }

    pub fn lookup(&self, name: &str) -> Option<InstrumentId> {
        match Self::canonical_id(name) {
            Some(id) => self.entries.contains_key(&id).then_some(id),
            None => self.aliases.get(name).copied(),
        }
    }

    pub fn resolve(&self, name: &str) -> Result<InstrumentId, ReplayError> {
        self.lookup(name)
            .ok_or_else(|| invalid(format!("unknown instrument {name}")))
    }

    pub fn validate_coverage(
        &self,
        from: i64,
        to: i64,
        required: &[RequiredSource],
        verify_hash: bool,
    ) -> Result<(), ReplayError> {
        let _ = self.prepare_streams(from, to, required, verify_hash)?;
        Ok(())
    }

    fn prepare_streams(
        &self,
        from: i64,
        to: i64,
        required: &[RequiredSource],
        verify_hash: bool,
    ) -> Result<Vec<SourceStream>, ReplayError> {
        range(from, to)?;
        if required.is_empty() {
            return Err(invalid("no sources"));
        }
        let (mut seen, mut files, mut streams) = (
            BTreeSet::new(),
            BTreeSet::new(),
            Vec::with_capacity(required.len()),
        );
        for req in required {
            let key = self.market_key(req, &mut seen)?;
            if req.points_ms.iter().any(|p| !(from..to).contains(p)) {
                return Err(invalid("invalid source requirement"));
            }
            let e = self.entry(key.1)?;
            let stream = e.stream_shards(req);
            let coverage_error = |reason: &str, start: i64, end: i64| {
                let (source, id, interval) = key;
                let period = interval.map_or_else(String::new, |ms| format!(" ({ms} ms)"));
                invalid(format!(
                    "{reason} for {id} {source:?}{period} in [{start}, {end}) ms"
                ))
            };
            let mut shards: Vec<_> = stream
                .iter()
                .filter(|s| s.from < to && (s.source == Source::Bars || s.to >= from))
                .cloned()
                .collect();
            let (mut edge, mut prior_end) = (from, None);
            for s in &mut shards {
                s.boundary = s.source != Source::Bars
                    && stream
                        .binary_search_by_key(&s.to, |shard| shard.from)
                        .is_ok();
                if let Some(end) = prior_end.filter(|&t| t > s.from) {
                    return Err(coverage_error("overlapping shards", s.from, s.to.min(end)));
                }
                if s.from > edge {
                    return Err(coverage_error("gap in coverage", edge, s.from));
                }
                prior_end = Some(s.to);
                edge = edge.max(s.to);
                let mut pos = s.from.max(from);
                for spec in &e.specs {
                    if spec.from <= pos && pos < spec.to {
                        pos = spec.to;
                    }
                }
                if pos < s.to.min(to) {
                    return Err(coverage_error("missing effective spec", pos, s.to.min(to)));
                }
                s.path = self.root.join(&s.path).canonicalize()?;
                if !s.path.starts_with(&self.root) || !files.insert(s.path.clone()) {
                    return Err(invalid("ambiguous shard path"));
                }
                if verify_hash {
                    let mut hash = Sha256::new();
                    self.control.copy(File::open(&s.path)?, &mut hash)?;
                    if !format!("{:x}", hash.finalize()).eq_ignore_ascii_case(&s.sha256) {
                        return Err(invalid("shard hash mismatch"));
                    }
                }
            }
            if edge < to {
                return Err(coverage_error("missing required source", edge, to));
            }
            streams.push(SourceStream::new(
                key,
                from,
                to,
                e.specs.clone(),
                shards,
                &req.points_ms,
                self.control.clone(),
            )?);
        }
        Ok(streams)
    }

    pub fn open_with_options(
        &self,
        from: i64,
        to: i64,
        required: &[RequiredSource],
        verify_hash: bool,
    ) -> Result<MarketMerge, ReplayError> {
        MarketMerge::new(self.prepare_streams(from, to, required, verify_hash)?)
    }

    pub fn open(
        &self,
        from: i64,
        to: i64,
        required: &[RequiredSource],
    ) -> Result<MarketMerge, ReplayError> {
        self.open_with_options(from, to, required, false)
    }
}
