//! Catalog v1. Coverage is in UTC milliseconds, including warm-up.
//! A physical split may leave rows stamped exactly at the next shard's
//! start in the preceding file. Logical coverage remains half-open.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io,
    path::{Component, Path, PathBuf},
    str::FromStr,
};

use crate::{ReplayError, batch::MarketMerge, decode::SourceStream};
use nautilus_model::identifiers::InstrumentId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod funding;

pub(crate) fn invalid(reason: impl ToString) -> ReplayError {
    ReplayError::Batch(reason.to_string())
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    L2Book,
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
    /// Additional required event times (e.g. a known snapshot).
    pub points_ms: Vec<i64>,
}

#[derive(Debug)]
pub struct Catalog {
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
    /// Recognize a v1 canonical ID independently of membership in this catalog.
    /// This namespace stays reserved even when the market has been removed.
    pub fn canonical_id(name: &str) -> Option<InstrumentId> {
        let base = name.strip_suffix("-USD-PERP.HYPERLIQUID")?;
        if base.is_empty()
            || !base
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b':' || b == b'_')
        {
            return None;
        }
        let id = InstrumentId::from_str(name).ok()?;
        (id.to_string() == name).then_some(id)
    }

    pub fn load(path: &Path) -> Result<Self, ReplayError> {
        let path = path.canonicalize()?;
        let root = path
            .parent()
            .ok_or_else(|| invalid("catalog directory"))?
            .to_path_buf();
        let raw: CatalogFile = serde_json::from_reader(File::open(path)?).map_err(invalid)?;
        if raw.version != 1 || raw.instruments.is_empty() {
            return Err(invalid("expected catalog v1 instruments"));
        }
        let mut aliases = BTreeMap::new();
        let mut entries = BTreeMap::new();
        let mut paths = BTreeSet::new();
        for mut e in raw.instruments {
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
        // Older catalogs may list an absent market's full ID as an alias.
        // Such names are inert in resolve(). Collisions with entries in this
        // catalog remain invalid regardless of declaration order.
        if entries
            .keys()
            .any(|id| aliases.contains_key(&id.to_string()))
        {
            return Err(invalid("ambiguous instrument or alias"));
        }
        Ok(Self {
            root,
            aliases,
            entries,
        })
    }

    pub(crate) fn ids(&self) -> impl Iterator<Item = InstrumentId> + '_ {
        self.entries.keys().copied()
    }

    /// Hash the parsed v1 entries in canonical order, including shard digests.
    pub(crate) fn fingerprint(&self) -> Result<String, ReplayError> {
        let bytes =
            serde_json::to_vec(&(1, self.entries.values().collect::<Vec<_>>())).map_err(invalid)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    fn entry(&self, id: InstrumentId) -> Result<&Entry, ReplayError> {
        self.entries
            .get(&id)
            .ok_or_else(|| invalid(format!("unknown instrument {id}")))
    }

    pub(crate) fn bounds(&self, id: InstrumentId) -> Result<(i64, i64), ReplayError> {
        let entry = self.entry(id)?;
        let books = || entry.shards.iter().filter(|s| s.source == Source::L2Book);
        Ok((
            books()
                .map(|s| s.from)
                .min()
                .ok_or_else(|| invalid("missing L2 source"))?,
            books().map(|s| s.to).max().unwrap(),
        ))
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
        let sizes = self
            .entry(id)?
            .specs
            .iter()
            .filter(|s| s.to > from && s.from < to)
            .map(|s| s.sz)
            .collect::<BTreeSet<_>>();
        if sizes.len() != 1 {
            return Err(invalid(
                "execution requires one effective size precision per instrument",
            ));
        }
        Ok(*sizes.first().unwrap())
    }

    /// Resolve fresh input. A full ID can only name its own entry.
    pub fn resolve(&self, name: &str) -> Result<InstrumentId, ReplayError> {
        match Self::canonical_id(name) {
            Some(id) => self.entries.contains_key(&id).then_some(id),
            None => self.aliases.get(name).copied(),
        }
        .ok_or_else(|| invalid(format!("unknown instrument {name}")))
    }

    /// Preflight streams to EOF before exposing any event. Reopen for bounded
    /// memory playback. Bar streams also scan earlier close shards for delayed publication.
    pub fn open(
        &self,
        from: i64,
        to: i64,
        required: &[RequiredSource],
    ) -> Result<MarketMerge, ReplayError> {
        range(from, to)?;
        if required.is_empty() {
            return Err(invalid("no sources"));
        }
        let mut seen = BTreeSet::new();
        let mut files = BTreeSet::new();
        let mut streams = Vec::new();
        for req in required {
            let id = self.resolve(&req.instrument)?;
            let key = (req.source, id, req.interval_ms);
            if matches!(req.source, Source::Funding | Source::SettlementOracle)
                || !seen.insert(key)
                || req.points_ms.iter().any(|p| !(from..to).contains(p))
            {
                return Err(invalid("invalid source requirement"));
            }
            let e = self.entry(id)?;
            let mut shards = e
                .shards
                .iter()
                .filter(|s| {
                    s.source == req.source
                        && s.interval_ms == req.interval_ms
                        && s.from < to
                        // A bar's publication lag is unbounded in v1. A prior
                        // close shard may still contain a visible event.
                        && (s.source == Source::Bars || s.to >= from)
                })
                .cloned()
                .collect::<Vec<_>>();
            shards.sort_by_key(|s| s.from);
            let mut edge = from;
            let starts: BTreeSet<_> = e
                .shards
                .iter()
                .filter(|next| next.source == req.source && next.interval_ms == req.interval_ms)
                .map(|s| s.from)
                .collect();
            let mut prior_end = None;
            for s in &mut shards {
                s.boundary = starts.contains(&s.to) && s.source != Source::Bars;
                if prior_end.is_some_and(|t| t > s.from) || s.from > edge {
                    return Err(invalid("gap or overlap in coverage"));
                }
                prior_end = Some(s.to);
                edge = edge.max(s.to);
                let mut pos = s.from.max(from);
                for spec in &e.specs {
                    if spec.from <= pos && pos < spec.to {
                        pos = spec.to
                    }
                }
                if pos < s.to.min(to) {
                    return Err(invalid("missing effective spec"));
                }
                s.path = self.root.join(&s.path).canonicalize()?;
                if !s.path.starts_with(&self.root) || !files.insert(s.path.clone()) {
                    return Err(invalid("ambiguous shard path"));
                }
                let mut hash = Sha256::new();
                io::copy(&mut File::open(&s.path)?, &mut hash)?;
                if !format!("{:x}", hash.finalize()).eq_ignore_ascii_case(&s.sha256) {
                    return Err(invalid("shard hash mismatch"));
                }
            }
            if edge < to {
                return Err(invalid("missing required source"));
            }
            let create = || {
                SourceStream::new(
                    key,
                    from,
                    to,
                    e.specs.clone(),
                    shards.clone(),
                    &req.points_ms,
                )
            };
            let mut check = create()?;
            while check.advance()?.is_some() {}
            streams.push(create()?);
        }
        MarketMerge::new(streams)
    }
}
