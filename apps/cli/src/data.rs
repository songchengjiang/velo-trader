//! Thin HTTP v1 client for `velo data ls` and `velo data pull`.
//!
//! Downloads opaque immutable Parquet/JSON shards, verifies SHA-256, and synthesizes a
//! local `catalog.json` v1 ready for `velo strat bt run --data-dir`. Zero Parquet or engine deps.

use std::{
    collections::{BTreeMap, BTreeSet, hash_map::DefaultHasher},
    ffi::OsString,
    fs::{self, File},
    hash::{Hash, Hasher},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Once,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use chrono::{DateTime, Datelike, Utc};
use clap::{Parser, Subcommand};
use flate2::read::GzDecoder;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, StatusCode, Uri, header};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{fs::OpenOptions, io::AsyncWriteExt, sync::Semaphore};
use velo_command::binding::is_canonical_instrument_id;

// Share the interval audit without linking the collector's Parquet/WS stack.
#[path = "../../../tools/velo-collector/src/coverage.rs"]
mod coverage;

const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_DAILY_INDEX_BYTES: usize = 16 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RETRIES: u32 = 5;
const MAX_REDIRECTS: usize = 5;
const HOUR_MS: u64 = 3_600_000;
const DAY_MS: u64 = 86_400_000;

static CRYPTO_INIT: Once = Once::new();
static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn ensure_rustls_provider() {
    CRYPTO_INIT.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

#[derive(Parser)]
#[command(
    name = "velo data",
    about = "Query and pull Hyperliquid market data from a velo-collector HTTP v1 endpoint"
)]
struct DataCli {
    #[command(subcommand)]
    command: DataCommand,
}

#[derive(Subcommand)]
enum DataCommand {
    /// List available markets, coverage windows, and (with --symbol) segments/gaps.
    Ls {
        #[arg(long, value_name = "URL")]
        source: Option<String>,
        #[arg(long, value_name = "COIN")]
        symbol: Option<String>,
        #[arg(long)]
        allow_insecure_http: bool,
        #[arg(long)]
        json: bool,
    },
    /// Pull shards incrementally, verify SHA-256, and generate a local catalog.json v1.
    Pull {
        #[arg(long, value_name = "URL")]
        source: Option<String>,
        #[arg(long, value_name = "BTC,ETH")]
        symbols: String,
        #[arg(long, value_name = "MS|RFC3339", conflicts_with = "last")]
        from: Option<String>,
        #[arg(long, value_name = "MS|RFC3339", conflicts_with = "last")]
        to: Option<String>,
        #[arg(long, value_name = "1h|6h|24h|7d")]
        last: Option<String>,
        #[arg(long, value_name = "DIR")]
        out: PathBuf,
        #[arg(long, default_value = "l2,trades,funding", value_name = "STREAMS")]
        streams: String,
        #[arg(long)]
        live_only: bool,
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u8).range(1..=8))]
        concurrency: u8,
        #[arg(long)]
        allow_insecure_http: bool,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RemoteManifest {
    version: u32,
    instruments: Vec<RemoteManifestInstrument>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RemoteManifestInstrument {
    instrument_id: String,
    sz_decimals: u8,
    from: u64,
    to: u64,
    days: Vec<RemoteManifestDay>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RemoteManifestDay {
    day: String,
    sealed: bool,
    #[serde(default = "revision_one")]
    revision: u64,
    sha256: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RemoteDailyIndex {
    #[serde(default)]
    revisions: Vec<serde_json::Value>,
    instrument_id: String,
    day: String,
    sealed: bool,
    #[serde(default = "revision_one")]
    revision: u64,
    specs: Vec<RemoteSpecSpan>,
    shards: Vec<RemoteShard>,
    #[serde(default)]
    gaps: Vec<RemoteGap>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RemoteSpecSpan {
    from: u64,
    to: u64,
    #[serde(rename = "szDecimals")]
    sz_decimals: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum RemoteSource {
    L2Book,
    Trades,
    Funding,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RemoteShard {
    #[serde(default)]
    origin: Origin,
    #[serde(default)]
    origin_provider: Option<String>,
    source: RemoteSource,
    from: u64,
    to: u64,
    path: String,
    sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RemoteGap {
    #[serde(default = "open_gap")]
    status: String,
    #[serde(default)]
    healed_revision: Option<u64>,
    from: u64,
    to: u64,
    reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CatalogV1 {
    version: u32,
    instruments: Vec<CatalogV1Entry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CatalogV1Entry {
    instrument_id: String,
    aliases: Vec<String>,
    specs: Vec<CatalogV1Spec>,
    shards: Vec<CatalogV1Shard>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CatalogV1Spec {
    version: u32,
    from: u64,
    to: u64,
    #[serde(rename = "szDecimals")]
    sz_decimals: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CatalogV1Shard {
    source: RemoteSource,
    time_unit: String,
    from: u64,
    to: u64,
    path: String,
    sha256: String,
}

#[derive(Debug, Serialize)]
struct SegmentOut {
    from: u64,
    to: u64,
}

#[derive(Debug, Serialize)]
struct PullReport {
    revised_days: usize,
    backfilled_shards: usize,
    source: String,
    out: String,
    from: u64,
    to: u64,
    downloaded_shards: usize,
    cached_shards: usize,
    downloaded_bytes: u64,
    instruments: Vec<PulledInstrumentReport>,
}

#[derive(Debug, Serialize)]
struct PulledInstrumentReport {
    instrument_id: String,
    shards: usize,
    continuous_segments: Vec<SegmentOut>,
    gaps: Vec<RemoteGap>,
}

fn revision_one() -> u64 {
    1
}
fn open_gap() -> String {
    "open".to_owned()
}

#[derive(Default, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Origin {
    #[default]
    Live,
    Backfill,
}

#[derive(Clone, Serialize, Deserialize)]
struct DayState {
    revision: u64,
    sha256: String,
    sealed: bool,
}
#[derive(Serialize, Deserialize)]
struct PullState {
    version: u32,
    sources: BTreeMap<String, BTreeMap<String, DayState>>,
}

type HttpClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;
type PulledDailyMap = BTreeMap<String, (Vec<RemoteSpecSpan>, Vec<RemoteShard>, Vec<RemoteGap>)>;

pub fn run(args: impl Iterator<Item = OsString>) -> io::Result<i32> {
    let mut argv = vec![OsString::from("velo data")];
    argv.extend(args);
    let cli = match DataCli::try_parse_from(argv) {
        Ok(c) => c,
        Err(err) => {
            if matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                print!("{err}");
                let _ = io::stdout().flush();
                return Ok(0);
            }
            eprint!("{err}");
            return Ok(2);
        }
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    match rt.block_on(execute(cli.command)) {
        Ok(()) => Ok(0),
        Err(err) => {
            eprintln!("velo data: {err}");
            Ok(1)
        }
    }
}

async fn execute(cmd: DataCommand) -> io::Result<()> {
    match cmd {
        DataCommand::Ls {
            source,
            symbol,
            allow_insecure_http,
            json,
        } => {
            let base = resolve_source_url(source, allow_insecure_http)?;
            let token = std::env::var("VELO_DATA_TOKEN")
                .ok()
                .filter(|s| !s.is_empty());
            let client = build_client()?;
            let manifest: RemoteManifest = fetch_json(
                &client,
                &format!("{base}/manifest.json"),
                &base,
                token.as_deref(),
                MAX_MANIFEST_BYTES,
                false,
            )
            .await?;
            if manifest.version != 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported remote manifest version {}", manifest.version),
                ));
            }

            if let Some(sym) = symbol {
                let target_id = resolve_instrument_id(&manifest, &sym)?;
                let inst = manifest
                    .instruments
                    .iter()
                    .find(|i| i.instrument_id == target_id)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::NotFound, format!("unknown symbol {sym}"))
                    })?;
                let mut shards = Vec::new();
                let mut gaps = Vec::new();
                let mut revisions = Vec::new();
                for d in &inst.days {
                    let (daily, _) = fetch_day(
                        &client,
                        &base,
                        token.as_deref(),
                        &inst.instrument_id,
                        d,
                        false,
                    )
                    .await?;
                    let count = daily
                        .shards
                        .iter()
                        .filter(|s| s.origin == Origin::Backfill)
                        .count();
                    revisions.push(serde_json::json!({"day":d.day,"revision":daily.revision,"backfilled_shards":count}));
                    if !json {
                        println!(
                            "  {} revision={} backfilled_shards={count}",
                            d.day, daily.revision
                        );
                    }
                    shards.extend(daily.shards);
                    gaps.extend(daily.gaps);
                }
                let segments = derive_segments(&shards);
                let unreported = coverage::unreported_gaps(
                    shards
                        .iter()
                        .filter(|s| s.source != RemoteSource::Funding)
                        .map(|s| (s.source, s.from, s.to)),
                    gaps.iter()
                        .filter(|g| g.status == "open")
                        .map(|g| (g.from, g.to)),
                );
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "instrument_id": inst.instrument_id,
                            "sz_decimals": inst.sz_decimals,
                            "from": inst.from,
                            "to": inst.to,
                            "days": inst.days.len(), "day_revisions":revisions,
                            "shards": shards.len(),
                            "continuous_segments": segments,
                            "gaps": gaps,
                            "unreported_gaps": unreported,
                        }))
                        .map_err(io::Error::other)?
                    );
                } else {
                    println!(
                        "{} (szDecimals={}) [{}, {}) days={} shards={}",
                        inst.instrument_id,
                        inst.sz_decimals,
                        inst.from,
                        inst.to,
                        inst.days.len(),
                        shards.len()
                    );
                    for seg in &segments {
                        println!("  segment: [{}, {})", seg.from, seg.to);
                    }
                    for g in &gaps {
                        println!(
                            "  gap:     [{}, {}) reason={} status={}",
                            g.from, g.to, g.reason, g.status
                        );
                    }
                    for g in &unreported {
                        println!(
                            "  unreported_gap: [{}, {}) source={:?}",
                            g.from, g.to, g.source
                        );
                    }
                }
                return Ok(());
            }

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&manifest).map_err(io::Error::other)?
                );
            } else if manifest.instruments.is_empty() {
                println!("No instruments published yet at {base}");
            } else {
                for inst in &manifest.instruments {
                    println!(
                        "{:<28} szDecimals={} days={} window=[{}, {})",
                        inst.instrument_id,
                        inst.sz_decimals,
                        inst.days.len(),
                        inst.from,
                        inst.to
                    );
                }
            }
            Ok(())
        }
        DataCommand::Pull {
            source,
            symbols,
            from,
            to,
            last,
            out,
            streams,
            live_only,
            concurrency,
            allow_insecure_http,
            json,
        } => {
            let base = resolve_source_url(source, allow_insecure_http)?;
            let token = std::env::var("VELO_DATA_TOKEN")
                .ok()
                .filter(|s| !s.is_empty());
            let selected_streams = parse_streams(&streams)?;
            let requested_symbols: Vec<String> = symbols
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            if requested_symbols.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "--symbols must contain at least one symbol",
                ));
            }

            let client = build_client()?;
            fs::create_dir_all(&out)?;
            let state_path = out.join(".velo-pull-state.json");
            let mut state: PullState = if state_path.try_exists()? {
                serde_json::from_slice(&fs::read(&state_path)?).map_err(io::Error::other)?
            } else {
                PullState {
                    version: 1,
                    sources: BTreeMap::new(),
                }
            };
            if state.version != 1 {
                return Err(io::Error::other("unsupported pull state"));
            }
            let local = state.sources.entry(base.clone()).or_default();
            let mut refresh = false;
            let (
                window_from,
                window_to,
                pulled_daily,
                download_queue,
                revised_days,
                backfilled_shards,
                excluded,
                updates,
            ) = 'snapshot: loop {
                let manifest: RemoteManifest = fetch_json(
                    &client,
                    &format!("{base}/manifest.json"),
                    &base,
                    token.as_deref(),
                    MAX_MANIFEST_BYTES,
                    refresh,
                )
                .await?;
                if manifest.version != 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unsupported remote manifest version {}", manifest.version),
                    ));
                }

                let mut target_insts = Vec::with_capacity(requested_symbols.len());
                let mut seen_ids = BTreeSet::new();
                for sym in &requested_symbols {
                    let id = resolve_instrument_id(&manifest, sym)?;
                    if seen_ids.insert(id.clone()) {
                        let inst = manifest
                            .instruments
                            .iter()
                            .find(|i| i.instrument_id == id)
                            .ok_or_else(|| {
                                io::Error::new(
                                    io::ErrorKind::NotFound,
                                    format!("unknown symbol {sym}"),
                                )
                            })?;
                        target_insts.push(inst.clone());
                    }
                }

                let (window_from, window_to) = resolve_pull_window(
                    &target_insts,
                    from.as_deref(),
                    to.as_deref(),
                    last.as_deref(),
                )?;
                if window_from >= window_to {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid window [{window_from}, {window_to})"),
                    ));
                }

                let funding_from = (window_from / HOUR_MS) * HOUR_MS;
                let funding_to = window_to.div_ceil(HOUR_MS) * HOUR_MS;
                let day_min = utc_day_string(funding_from)?;
                let day_max = utc_day_string(funding_to.saturating_sub(1))?;

                let mut updates = BTreeMap::new();
                let mut revised_days = 0;
                let mut backfilled_shards = 0;
                let mut excluded = BTreeSet::new();
                let mut pulled_daily: PulledDailyMap = BTreeMap::new();
                let mut download_queue: Vec<RemoteShard> = Vec::new();
                let mut queued_paths = BTreeSet::new();

                for inst in &target_insts {
                    let entry = pulled_daily.entry(inst.instrument_id.clone()).or_default();
                    for d in &inst.days {
                        if d.day.as_str() < day_min.as_str() || d.day.as_str() > day_max.as_str() {
                            continue;
                        }
                        let key = day_key(&inst.instrument_id, &d.day)?;
                        let path = out.join(".pull_cache/index").join(format!("{key}.json"));
                        let old = local.get(&key);
                        if old.is_some_and(|v| v.revision > d.revision) {
                            if !refresh {
                                refresh = true;
                                continue 'snapshot;
                            }
                            return Err(io::Error::other(format!(
                                "index revision rollback for {key}"
                            )));
                        }
                        if old.is_some_and(|v| v.revision < d.revision) {
                            revised_days += 1;
                        }
                        let cached = old
                            .filter(|v| {
                                v.revision == d.revision
                                    && v.sha256 == d.sha256
                                    && v.sealed == d.sealed
                            })
                            .and_then(|_| fs::read(&path).ok())
                            .and_then(|raw| verify_day(&raw, &inst.instrument_id, d).ok());
                        let daily = if let Some(daily) = cached {
                            daily
                        } else {
                            let (daily, raw) = match fetch_day(
                                &client,
                                &base,
                                token.as_deref(),
                                &inst.instrument_id,
                                d,
                                refresh,
                            )
                            .await
                            {
                                Ok(v) => v,
                                Err(e) if !refresh && e.kind() == io::ErrorKind::InvalidData => {
                                    refresh = true;
                                    continue 'snapshot;
                                }
                                Err(e) => return Err(e),
                            };
                            let new = DayState {
                                revision: d.revision,
                                sha256: d.sha256.clone(),
                                sealed: d.sealed,
                            };
                            if updates.insert(key, (path, new, raw)).is_some() {
                                return Err(io::Error::other("duplicate manifest day"));
                            }
                            daily
                        };
                        for shard in daily.shards {
                            validate_remote_shard(&inst.instrument_id, &shard)?;
                            if live_only
                                && shard.source != RemoteSource::Funding
                                && shard.origin == Origin::Backfill
                            {
                                excluded.insert(shard.path);
                                continue;
                            }
                            if !selected_streams.contains(&shard.source) {
                                continue;
                            }
                            let in_range = match shard.source {
                                RemoteSource::Funding => {
                                    shard.from < funding_to && shard.to > funding_from
                                }
                                RemoteSource::L2Book | RemoteSource::Trades => {
                                    shard.from < window_to && shard.to > window_from
                                }
                            };
                            if !in_range {
                                continue;
                            }
                            if queued_paths.insert(shard.path.clone()) {
                                if shard.origin == Origin::Backfill {
                                    backfilled_shards += 1;
                                }
                                download_queue.push(shard.clone());
                            }
                            entry.1.push(shard);
                        }
                        entry.0.extend(daily.specs);
                        for g in daily.gaps {
                            if g.from < window_to && g.to > window_from {
                                entry.2.push(g);
                            }
                        }
                    }
                }

                break (
                    window_from,
                    window_to,
                    pulled_daily,
                    download_queue,
                    revised_days,
                    backfilled_shards,
                    excluded,
                    updates,
                );
            };

            if download_queue.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no matching shards found in [{window_from}, {window_to})"),
                ));
            }

            // Reject conflicting intervals and immutable-path substitutions before any downloads.
            let catalog = merge_catalog_v1(&out, &pulled_daily, &excluded)?;
            let sem = Arc::new(Semaphore::new(usize::from(concurrency).clamp(1, 8)));
            let downloaded_shards = Arc::new(AtomicU64::new(0));
            let cached_shards = Arc::new(AtomicU64::new(0));
            let downloaded_bytes = Arc::new(AtomicU64::new(0));

            let mut tasks = Vec::with_capacity(download_queue.len());
            for shard in download_queue {
                let permit = Arc::clone(&sem)
                    .acquire_owned()
                    .await
                    .map_err(io::Error::other)?;
                let client = client.clone();
                let base = base.clone();
                let token = token.clone();
                let out_dir = out.clone();
                let dl_count = Arc::clone(&downloaded_shards);
                let cache_count = Arc::clone(&cached_shards);
                let dl_bytes = Arc::clone(&downloaded_bytes);

                tasks.push(tokio::spawn(async move {
                    let _permit = permit;
                    let dest = out_dir.join(&shard.path);
                    if dest.is_file()
                        && let Ok(existing_sha) = sha256_file_hex(&dest)
                        && existing_sha.eq_ignore_ascii_case(&shard.sha256)
                    {
                        cache_count.fetch_add(1, Ordering::Relaxed);
                        return Ok::<(), io::Error>(());
                    }
                    let url = format!("{base}/{}", shard.path);
                    let bytes_fetched = download_verified_shard(
                        &client,
                        &url,
                        &base,
                        token.as_deref(),
                        &out_dir,
                        &dest,
                        &shard.sha256,
                    )
                    .await?;
                    dl_count.fetch_add(1, Ordering::Relaxed);
                    dl_bytes.fetch_add(bytes_fetched, Ordering::Relaxed);
                    Ok(())
                }));
            }

            for task in tasks {
                task.await.map_err(io::Error::other)??;
            }

            // Merge with any existing local catalog.json and write atomically.
            for (key, (path, day, raw)) in updates {
                write_atomic(&path, &raw)?;
                local.insert(key, day);
            }
            write_atomic(
                &out.join("catalog.json"),
                &serde_json::to_vec_pretty(&catalog).map_err(io::Error::other)?,
            )?;
            write_atomic(
                &state_path,
                &serde_json::to_vec_pretty(&state).map_err(io::Error::other)?,
            )?;
            let mut inst_reports = Vec::with_capacity(pulled_daily.len());
            for (inst_id, (_, shards, gaps)) in &pulled_daily {
                let segments = derive_segments(shards);
                inst_reports.push(PulledInstrumentReport {
                    instrument_id: inst_id.clone(),
                    shards: shards.len(),
                    continuous_segments: segments,
                    gaps: gaps.clone(),
                });
            }

            let report = PullReport {
                revised_days,
                backfilled_shards,
                source: base,
                out: out.display().to_string(),
                from: window_from,
                to: window_to,
                downloaded_shards: downloaded_shards.load(Ordering::Relaxed) as usize,
                cached_shards: cached_shards.load(Ordering::Relaxed) as usize,
                downloaded_bytes: downloaded_bytes.load(Ordering::Relaxed),
                instruments: inst_reports,
            };

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).map_err(io::Error::other)?
                );
            } else {
                println!(
                    "Pulled {} shard(s) ({} cached, {} bytes) into {} revised_days={revised_days} backfilled_shards={backfilled_shards}",
                    report.downloaded_shards,
                    report.cached_shards,
                    report.downloaded_bytes,
                    report.out
                );
                for inst in &report.instruments {
                    println!(
                        "  {} shards={} segments={} gaps={}",
                        inst.instrument_id,
                        inst.shards,
                        inst.continuous_segments.len(),
                        inst.gaps.len()
                    );
                    for g in &inst.gaps {
                        println!(
                            "    gap: [{}, {}) reason={} status={}",
                            g.from, g.to, g.reason, g.status
                        );
                    }
                }
            }
            Ok(())
        }
    }
}

fn build_client() -> io::Result<HttpClient> {
    ensure_rustls_provider();
    let https = HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
        .map_err(io::Error::other)?
        .https_or_http()
        .enable_http1()
        .build();
    Ok(Client::builder(TokioExecutor::new()).build(https))
}

fn resolve_source_url(arg: Option<String>, allow_insecure_http: bool) -> io::Result<String> {
    let raw = arg
        .or_else(|| std::env::var("VELO_DATA_URL").ok())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "missing data source URL: pass --source <URL> or set VELO_DATA_URL",
            )
        })?;
    let trimmed = raw.trim().trim_end_matches('/');
    let uri: Uri = trimmed.parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid source URL `{trimmed}`"),
        )
    })?;
    let scheme = uri.scheme_str().unwrap_or("");
    let host = uri.host().unwrap_or("");
    let is_loopback = matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]");
    match scheme {
        "https" => {}
        "http" if is_loopback || allow_insecure_http => {}
        "http" => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "refusing plain HTTP for non-loopback host (use https:// or --allow-insecure-http)",
            ));
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported URL scheme `{scheme}` (expected https://)"),
            ));
        }
    }
    if trimmed.ends_with("/v1") {
        Ok(trimmed.to_owned())
    } else {
        Ok(format!("{trimmed}/v1"))
    }
}

fn uri_origin(url: &str) -> Option<(String, String, Option<u16>)> {
    let u: Uri = url.parse().ok()?;
    Some((
        u.scheme_str()?.to_ascii_lowercase(),
        u.host()?.to_ascii_lowercase(),
        u.port_u16(),
    ))
}

fn same_origin(a: &str, b: &str) -> bool {
    uri_origin(a).is_some() && uri_origin(a) == uri_origin(b)
}

async fn send_with_redirects(
    client: &HttpClient,
    initial_url: &str,
    origin_url: &str,
    token: Option<&str>,
    extra_headers: &[(&str, String)],
) -> io::Result<hyper::Response<hyper::body::Incoming>> {
    let mut url = initial_url.to_owned();
    for _ in 0..=MAX_REDIRECTS {
        let mut req = Request::builder()
            .method(Method::GET)
            .uri(&url)
            .header(header::USER_AGENT, "velo-cli/0.1");
        if let Some(tok) = token
            && same_origin(&url, origin_url)
        {
            req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        for (k, v) in extra_headers {
            req = req.header(*k, v.as_str());
        }
        let req = req
            .body(Full::new(Bytes::new()))
            .map_err(io::Error::other)?;
        let resp = tokio::time::timeout(REQUEST_TIMEOUT, client.request(req))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, format!("timeout fetching {url}"))
            })?
            .map_err(io::Error::other)?;

        if resp.status().is_redirection() {
            let loc = resp
                .headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "redirect without Location")
                })?;
            if loc.starts_with("http://") || loc.starts_with("https://") {
                url = loc.to_owned();
            } else {
                let u: Uri = url.parse().map_err(io::Error::other)?;
                let scheme = u.scheme_str().unwrap_or("https");
                let auth = u
                    .authority()
                    .map(|a| a.as_str())
                    .ok_or_else(|| io::Error::other("missing authority"))?;
                url = format!("{scheme}://{auth}{loc}");
            }
            continue;
        }
        return Ok(resp);
    }
    Err(io::Error::other("too many HTTP redirects"))
}

fn day_key(id: &str, day: &str) -> io::Result<String> {
    if !is_canonical_instrument_id(id)
        || day.len() != 10
        || chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").is_err()
    {
        return Err(io::Error::other("invalid index identity"));
    }
    Ok(format!("{id}/{day}"))
}

fn verify_day(bytes: &[u8], id: &str, d: &RemoteManifestDay) -> io::Result<RemoteDailyIndex> {
    let invalid = |msg: &str| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{msg} for {id}/{}", d.day),
        )
    };
    if !format!("{:x}", Sha256::digest(bytes)).eq_ignore_ascii_case(&d.sha256) {
        return Err(invalid("index SHA-256 mismatch"));
    }
    let daily: RemoteDailyIndex =
        serde_json::from_slice(bytes).map_err(|_| invalid("invalid daily index"))?;
    if daily.instrument_id != id
        || daily.day != d.day
        || daily.sealed != d.sealed
        || d.revision == 0
        || daily.revision != d.revision
    {
        return Err(invalid("index identity/revision mismatch"));
    }
    if daily.specs.windows(2).any(|w| w[0].to > w[1].from) {
        return Err(invalid("overlapping specs"));
    }
    Ok(daily)
}

async fn fetch_day(
    client: &HttpClient,
    base: &str,
    token: Option<&str>,
    id: &str,
    d: &RemoteManifestDay,
    refresh: bool,
) -> io::Result<(RemoteDailyIndex, Vec<u8>)> {
    let key = day_key(id, &d.day)?;
    let query = if d.sealed {
        format!("?rev={}", d.revision)
    } else {
        String::new()
    };
    let bytes = fetch_bytes(
        client,
        &format!("{base}/index/{key}.json{query}"),
        base,
        token,
        MAX_DAILY_INDEX_BYTES,
        refresh,
    )
    .await?;
    Ok((verify_day(&bytes, id, d)?, bytes))
}

async fn fetch_json<T: serde::de::DeserializeOwned>(
    client: &HttpClient,
    url: &str,
    origin: &str,
    token: Option<&str>,
    limit: usize,
    refresh: bool,
) -> io::Result<T> {
    let bytes = fetch_bytes(client, url, origin, token, limit, refresh).await?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

async fn fetch_bytes(
    client: &HttpClient,
    url: &str,
    origin: &str,
    token: Option<&str>,
    max_bytes: usize,
    refresh: bool,
) -> io::Result<Vec<u8>> {
    let mut headers = vec![("accept-encoding", "gzip".to_owned())];
    if refresh {
        headers.push(("cache-control", "no-cache".to_owned()))
    }
    for attempt in 0..=MAX_RETRIES {
        let resp = match send_with_redirects(client, url, origin, token, &headers).await {
            Ok(r) => r,
            Err(err) if attempt < MAX_RETRIES => {
                tokio::time::sleep(backoff_delay(attempt, None)).await;
                let _ = err;
                continue;
            }
            Err(err) => return Err(err),
        };
        let status = resp.status();
        if (status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error())
            && attempt < MAX_RETRIES
        {
            let retry_after = parse_retry_after(resp.headers());
            tokio::time::sleep(backoff_delay(attempt, retry_after)).await;
            continue;
        }
        if !status.is_success() {
            return Err(io::Error::other(format!("HTTP {status} for {url}")));
        }
        let is_gzip = resp
            .headers()
            .get(header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));
        let collected = tokio::time::timeout(
            REQUEST_TIMEOUT,
            Limited::new(resp.into_body(), max_bytes).collect(),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "response body timeout"))?
        .map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("response limit/read error: {e}"),
            )
        })?;
        let raw = collected.to_bytes();
        let decoded = if is_gzip {
            let mut dec = GzDecoder::new(&raw[..]);
            let mut buf = Vec::new();
            let mut limited = (&mut dec).take((max_bytes + 1) as u64);
            limited.read_to_end(&mut buf)?;
            if buf.len() > max_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "decompressed JSON exceeds size limit",
                ));
            }
            buf
        } else {
            raw.to_vec()
        };
        return Ok(decoded);
    }
    Err(io::Error::other(format!("exhausted retries for {url}")))
}

async fn download_verified_shard(
    client: &HttpClient,
    url: &str,
    origin: &str,
    token: Option<&str>,
    out_dir: &Path,
    dest: &Path,
    expected_sha256: &str,
) -> io::Result<u64> {
    let tmp_dir = out_dir.join(".pull_tmp");
    fs::create_dir_all(&tmp_dir)?;
    let part_path = tmp_dir.join(format!("{expected_sha256}.part"));

    let mut total_downloaded = 0u64;
    for attempt in 0..=MAX_RETRIES {
        let existing_len = fs::metadata(&part_path).map(|m| m.len()).unwrap_or(0);
        let mut headers = Vec::new();
        if existing_len > 0 {
            headers.push(("range", format!("bytes={existing_len}-")));
            headers.push(("if-range", format!("\"{expected_sha256}\"")));
        }

        let resp = match send_with_redirects(client, url, origin, token, &headers).await {
            Ok(r) => r,
            Err(_) if attempt < MAX_RETRIES => {
                tokio::time::sleep(backoff_delay(attempt, None)).await;
                continue;
            }
            Err(err) => return Err(err),
        };

        let status = resp.status();
        if (status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error())
            && attempt < MAX_RETRIES
        {
            let retry_after = parse_retry_after(resp.headers());
            tokio::time::sleep(backoff_delay(attempt, retry_after)).await;
            continue;
        }
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            let _ = fs::remove_file(&part_path);
            if attempt < MAX_RETRIES {
                continue;
            }
            return Err(io::Error::other(format!("HTTP 416 for {url}")));
        }
        if status != StatusCode::OK && status != StatusCode::PARTIAL_CONTENT {
            return Err(io::Error::other(format!("HTTP {status} for {url}")));
        }

        let append = status == StatusCode::PARTIAL_CONTENT && existing_len > 0;
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .append(append)
            .truncate(!append)
            .open(&part_path)
            .await?;

        let mut body = resp.into_body();
        let mut read_failed = false;
        while let Some(frame_res) = tokio::time::timeout(REQUEST_TIMEOUT, body.frame())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "chunk read timeout"))?
        {
            match frame_res {
                Ok(frame) => {
                    if let Some(chunk) = frame.data_ref() {
                        file.write_all(chunk).await?;
                        total_downloaded += chunk.len() as u64;
                    }
                }
                Err(_) if attempt < MAX_RETRIES => {
                    read_failed = true;
                    break;
                }
                Err(err) => return Err(io::Error::other(err)),
            }
        }
        file.flush().await?;
        file.sync_all().await?;
        drop(file);

        if read_failed {
            tokio::time::sleep(backoff_delay(attempt, None)).await;
            continue;
        }

        let actual_sha = sha256_file_hex(&part_path)?;
        if !actual_sha.eq_ignore_ascii_case(expected_sha256) {
            let _ = fs::remove_file(&part_path);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("SHA-256 mismatch for {url}: expected {expected_sha256}, got {actual_sha}"),
            ));
        }

        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        rename_with_retry(&part_path, dest)?;
        return Ok(total_downloaded);
    }

    let _ = fs::remove_file(&part_path);
    Err(io::Error::other(format!(
        "exhausted download retries for {url}"
    )))
}

fn validate_remote_shard(expected_instrument: &str, shard: &RemoteShard) -> io::Result<()> {
    if shard.origin == Origin::Backfill
        && shard
            .origin_provider
            .as_ref()
            .is_none_or(|p| p.trim().is_empty())
    {
        return Err(io::Error::other("missing backfill provider"));
    }
    if shard.from >= shard.to {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid remote shard interval [{}, {})",
                shard.from, shard.to
            ),
        ));
    }
    if shard.sha256.len() != 64 || !shard.sha256.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid remote shard sha256",
        ));
    }
    let p = &shard.path;
    if p.is_empty()
        || p.starts_with('/')
        || p.contains([':', '\\'])
        || p.contains("//")
        || p.split('/').any(|s| s.is_empty() || s == "." || s == "..")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsafe remote shard path `{p}`"),
        ));
    }
    let expected_prefix = match shard.source {
        RemoteSource::L2Book => format!("data/order_book_depths/{expected_instrument}/"),
        RemoteSource::Trades => format!("data/trades/{expected_instrument}/"),
        RemoteSource::Funding => format!("data/funding/{expected_instrument}/"),
    };
    let Some(filename) = p.strip_prefix(&expected_prefix) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("remote shard path `{p}` outside `{expected_prefix}`"),
        ));
    };
    if filename.contains('/') || !(filename.ends_with(".parquet") || filename.ends_with(".json")) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid remote shard filename `{filename}`"),
        ));
    }
    Ok(())
}

fn resolve_instrument_id(manifest: &RemoteManifest, symbol: &str) -> io::Result<String> {
    if is_canonical_instrument_id(symbol) {
        if manifest
            .instruments
            .iter()
            .any(|i| i.instrument_id == symbol)
        {
            return Ok(symbol.to_owned());
        }
    } else {
        let candidate = format!("{symbol}-USD-PERP.HYPERLIQUID");
        if manifest
            .instruments
            .iter()
            .any(|i| i.instrument_id == candidate)
        {
            return Ok(candidate);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!("symbol `{symbol}` not found in remote manifest"),
    ))
}

fn parse_streams(raw: &str) -> io::Result<BTreeSet<RemoteSource>> {
    let mut set = BTreeSet::new();
    for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        match part {
            "l2" | "l2_book" => {
                set.insert(RemoteSource::L2Book);
            }
            "trades" => {
                set.insert(RemoteSource::Trades);
            }
            "funding" => {
                set.insert(RemoteSource::Funding);
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unknown stream `{other}` (expected l2, trades, funding)"),
                ));
            }
        }
    }
    if set.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--streams must select at least one stream",
        ));
    }
    Ok(set)
}

fn resolve_pull_window(
    insts: &[RemoteManifestInstrument],
    from: Option<&str>,
    to: Option<&str>,
    last: Option<&str>,
) -> io::Result<(u64, u64)> {
    let max_to = insts.iter().map(|i| i.to).max().unwrap_or(0);
    let min_from = insts.iter().map(|i| i.from).min().unwrap_or(0);
    if let Some(dur_str) = last {
        let dur_ms = parse_duration_ms(dur_str)?;
        let end = max_to;
        let start = end.saturating_sub(dur_ms).max(min_from);
        return Ok((start, end));
    }
    let start = match from {
        Some(s) => parse_time_ms(s)?,
        None => min_from,
    };
    let end = match to {
        Some(s) => parse_time_ms(s)?,
        None => max_to,
    };
    Ok((start, end))
}

fn parse_time_ms(raw: &str) -> io::Result<u64> {
    if let Ok(ms) = raw.parse::<u64>() {
        return Ok(ms);
    }
    let dt = DateTime::parse_from_rfc3339(raw).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid timestamp `{raw}` (expected UTC ms or RFC3339)"),
        )
    })?;
    u64::try_from(dt.timestamp_millis())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "timestamp before Unix epoch"))
}

fn parse_duration_ms(raw: &str) -> io::Result<u64> {
    let trimmed = raw.trim();
    if let Some(v) = trimmed.strip_suffix('m') {
        return v
            .parse::<u64>()
            .ok()
            .filter(|&n| n > 0)
            .map(|n| n * 60_000)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid --last `{raw}`"),
                )
            });
    }
    if let Some(v) = trimmed.strip_suffix('h') {
        return v
            .parse::<u64>()
            .ok()
            .filter(|&n| n > 0)
            .map(|n| n * HOUR_MS)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid --last `{raw}`"),
                )
            });
    }
    if let Some(v) = trimmed.strip_suffix('d') {
        return v
            .parse::<u64>()
            .ok()
            .filter(|&n| n > 0)
            .map(|n| n * DAY_MS)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid --last `{raw}`"),
                )
            });
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("invalid --last `{raw}` (expected e.g. 30m, 6h, 24h, 7d)"),
    ))
}

fn utc_day_string(ms: u64) -> io::Result<String> {
    let secs = i64::try_from(ms / 1000).map_err(io::Error::other)?;
    let nanos = ((ms % 1000) * 1_000_000) as u32;
    let dt = DateTime::<Utc>::from_timestamp(secs, nanos)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "timestamp out of range"))?;
    Ok(format!(
        "{:04}-{:02}-{:02}",
        dt.year(),
        dt.month(),
        dt.day()
    ))
}

fn coalesce_specs(raw: &[RemoteSpecSpan]) -> Vec<RemoteSpecSpan> {
    let mut specs = raw.to_vec();
    specs.sort_by_key(|s| (s.from, s.to));
    let mut out: Vec<RemoteSpecSpan> = Vec::with_capacity(specs.len());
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

fn merge_catalog_v1(
    out_dir: &Path,
    pulled: &PulledDailyMap,
    excluded: &BTreeSet<String>,
) -> io::Result<CatalogV1> {
    let mut grouped: BTreeMap<String, (Vec<RemoteSpecSpan>, Vec<RemoteShard>)> = BTreeMap::new();

    // Merge with existing local catalog if present so repeated pulls accumulate cleanly.
    let catalog_path = out_dir.join("catalog.json");
    if catalog_path.is_file() {
        let existing: CatalogV1 =
            serde_json::from_slice(&fs::read(&catalog_path)?).map_err(io::Error::other)?;
        if existing.version != 1 {
            return Err(io::Error::other("unsupported local catalog"));
        }
        for entry in existing.instruments {
            let slot = grouped.entry(entry.instrument_id).or_default();
            for s in entry.specs {
                slot.0.push(RemoteSpecSpan {
                    from: s.from,
                    to: s.to,
                    sz_decimals: s.sz_decimals,
                });
            }
            for sh in entry.shards {
                if !excluded.contains(&sh.path) && out_dir.join(&sh.path).is_file() {
                    slot.1.push(RemoteShard {
                        origin: Origin::Live,
                        origin_provider: None,
                        source: sh.source,
                        from: sh.from,
                        to: sh.to,
                        path: sh.path,
                        sha256: sh.sha256,
                    });
                }
            }
        }
    }

    for (inst_id, (specs, shards, _)) in pulled {
        let slot = grouped.entry(inst_id.clone()).or_default();
        // A revised day may replace funding's provisional precision with live spans.
        for s in specs {
            slot.0 = slot
                .0
                .drain(..)
                .flat_map(|old| {
                    [
                        RemoteSpecSpan {
                            to: old.to.min(s.from),
                            ..old.clone()
                        },
                        RemoteSpecSpan {
                            from: old.from.max(s.to),
                            ..old
                        },
                    ]
                })
                .filter(|v| v.from < v.to)
                .collect();
            slot.0.push(s.clone());
        }
        slot.1.extend(shards.iter().cloned());
    }

    let mut instruments = Vec::with_capacity(grouped.len());
    for (inst_id, (raw_specs, mut shards)) in grouped {
        if shards.is_empty() {
            continue;
        }
        let coin = inst_id
            .strip_suffix("-USD-PERP.HYPERLIQUID")
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "noncanonical instrument"))?
            .to_owned();
        let merged_specs = coalesce_specs(&raw_specs);
        if merged_specs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("missing specs for {inst_id}"),
            ));
        }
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
        shards.sort_by(|a, b| {
            (a.source, a.from, a.to, a.path.as_str()).cmp(&(
                b.source,
                b.from,
                b.to,
                b.path.as_str(),
            ))
        });
        shards.dedup_by(|a, b| {
            a.source == b.source
                && a.from == b.from
                && a.to == b.to
                && a.path == b.path
                && a.sha256 == b.sha256
        });
        let mut paths = BTreeSet::new();
        if shards
            .windows(2)
            .any(|w| w[0].source == w[1].source && w[0].to > w[1].from)
            || shards.iter().any(|s| !paths.insert(&s.path))
        {
            return Err(io::Error::other(format!(
                "overlapping or conflicting shards for {inst_id}"
            )));
        }
        let v1_shards = shards
            .into_iter()
            .map(|s| CatalogV1Shard {
                source: s.source,
                time_unit: "ms".to_owned(),
                from: s.from,
                to: s.to,
                path: s.path,
                sha256: s.sha256,
            })
            .collect();
        instruments.push(CatalogV1Entry {
            instrument_id: inst_id,
            aliases: vec![coin],
            specs,
            shards: v1_shards,
        });
    }

    let catalog = CatalogV1 {
        version: 1,
        instruments,
    };

    Ok(catalog)
}

fn derive_segments(shards: &[RemoteShard]) -> Vec<SegmentOut> {
    let mut l2: Vec<(u64, u64)> = shards
        .iter()
        .filter(|s| s.source == RemoteSource::L2Book)
        .map(|s| (s.from, s.to))
        .collect();
    l2.sort_unstable();
    l2.dedup();
    let mut out: Vec<SegmentOut> = Vec::new();
    for (from, to) in l2 {
        if let Some(last) = out.last_mut()
            && from == last.to
        {
            last.to = to;
            continue;
        }
        out.push(SegmentOut { from, to });
    }
    out
}

fn sha256_file_hex(path: &Path) -> io::Result<String> {
    let mut f = File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}

fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("catalog.json");
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.tmp.{}.{seq}", std::process::id()));
    let res = (|| -> io::Result<()> {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);
        rename_with_retry(&tmp, path)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

fn rename_with_retry(from: &Path, to: &Path) -> io::Result<()> {
    let mut last_err = None;
    for attempt in 0..5u64 {
        match fs::rename(from, to) {
            Ok(()) => return Ok(()),
            Err(err) if cfg!(windows) && attempt < 4 => {
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(10 * (attempt + 1)));
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::other("rename failed")))
}

fn parse_retry_after(headers: &hyper::HeaderMap) -> Option<Duration> {
    headers
        .get(header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|s| Duration::from_secs(s.min(30)))
}

fn backoff_delay(attempt: u32, retry_after: Option<Duration>) -> Duration {
    if let Some(d) = retry_after {
        return d;
    }
    let max_ms = 200u64.saturating_mul(1u64 << attempt.min(6)).min(10_000);
    let mut h = DefaultHasher::new();
    attempt.hash(&mut h);
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .hash(&mut h);
    Duration::from_millis((h.finish() % max_ms).max(50))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_insecure_http_for_remote_hosts_and_allows_loopback() {
        assert!(resolve_source_url(Some("http://127.0.0.1:8080".into()), false).is_ok());
        assert!(resolve_source_url(Some("http://localhost:8080/v1".into()), false).is_ok());
        assert!(resolve_source_url(Some("http://data.example.com".into()), false).is_err());
        assert!(resolve_source_url(Some("http://data.example.com".into()), true).is_ok());
        assert_eq!(
            resolve_source_url(Some("https://data.example.com/".into()), false).unwrap(),
            "https://data.example.com/v1"
        );
    }

    #[test]
    fn rejects_path_traversal_and_wrong_prefix() {
        let valid = RemoteShard {origin:Origin::Live,origin_provider:None,
            source: RemoteSource::L2Book,
            from: 100,
            to: 200,
            path: "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/2026-12-24T00-00-00-000000000Z_2026-12-24T00-00-01-000000000Z.parquet".into(),
            sha256: "a".repeat(64),
        };
        assert!(validate_remote_shard("BTC-USD-PERP.HYPERLIQUID", &valid).is_ok());

        for bad_path in [
            "../escape.parquet",
            "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/../../evil.parquet",
            "data/trades/BTC-USD-PERP.HYPERLIQUID/file.parquet",
            "data/order_book_depths/ETH-USD-PERP.HYPERLIQUID/file.parquet",
            "/abs/file.parquet",
            "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID\\file.parquet",
        ] {
            let mut bad = valid.clone();
            bad.path = bad_path.into();
            assert!(
                validate_remote_shard("BTC-USD-PERP.HYPERLIQUID", &bad).is_err(),
                "accepted unsafe path {bad_path}"
            );
        }
    }

    #[test]
    fn cross_day_spec_coalescing_assigns_unique_monotonic_versions() {
        let dir = tempfile::tempdir().unwrap();
        let p = "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/a.parquet";
        fs::create_dir_all(
            dir.path()
                .join("data/order_book_depths/BTC-USD-PERP.HYPERLIQUID"),
        )
        .unwrap();
        fs::write(dir.path().join(p), b"x").unwrap();

        let mut pulled = BTreeMap::new();
        pulled.insert(
            "BTC-USD-PERP.HYPERLIQUID".to_owned(),
            (
                vec![
                    RemoteSpecSpan {
                        from: 0,
                        to: 100,
                        sz_decimals: 5,
                    },
                    RemoteSpecSpan {
                        from: 100,
                        to: 200,
                        sz_decimals: 5,
                    },
                    RemoteSpecSpan {
                        from: 200,
                        to: 300,
                        sz_decimals: 4,
                    },
                ],
                vec![RemoteShard {
                    origin: Origin::Live,
                    origin_provider: None,
                    source: RemoteSource::L2Book,
                    from: 0,
                    to: 300,
                    path: p.into(),
                    sha256: "a".repeat(64),
                }],
                vec![],
            ),
        );
        let cat = merge_catalog_v1(dir.path(), &pulled, &BTreeSet::new()).unwrap();
        assert_eq!(cat.instruments[0].specs.len(), 2);
        assert_eq!(cat.instruments[0].specs[0].version, 1);
        assert_eq!(cat.instruments[0].specs[0].to, 200);
        assert_eq!(cat.instruments[0].specs[1].version, 2);
        assert_eq!(cat.instruments[0].specs[1].sz_decimals, 4);
    }
}
