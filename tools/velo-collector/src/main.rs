//! Minimal standalone CLI for `velo-collector` (`run` and `check`).

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};
use tokio::sync::watch;
use tracing::{error, info, warn};
use velo_collector::{
    backfill::{
        BackfillOutcome, BackfillProvider, BackfillRequest,
        funding::{HyperliquidFundingBackfillProvider, floor, settled},
    },
    config::{CoinSelection, WsRedundancy, parse_coins_arg},
    ingest::ws::TokenBucket,
    storage::recovery::open_maintenance,
    validate::{HOUR_MS, coin_from_instrument_id},
};
use velo_collector::{
    check::check_dataset,
    config::{BookFeed, CliOverrides, CollectorConfig, FileConfig},
    ingest::{
        funding::FundingPoller,
        http_client::InfoHttpClient,
        meta::{fetch_active_perps, resolve_selected_coins},
        ws::spawn_ws_pool,
    },
    metrics::Metrics,
    serve::http::spawn_http_server,
    storage::{
        publish::Publisher,
        recovery::{available_disk_bytes, open_and_recover},
        writer::{CoinPipelineConfig, ControlCmd, spawn_coin_pipeline},
    },
    validate::{canonical_instrument_id, now_utc_ms},
};

#[derive(Parser)]
#[command(
    name = "velo-collector",
    version,
    about = "Standalone Hyperliquid mainnet market data collector and Nautilus-native Parquet distributor"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args)]
struct RunArgs {
    #[arg(long, value_name = "TOML")]
    config: Option<PathBuf>,
    #[arg(long, value_name = "DIR")]
    out: Option<PathBuf>,
    #[arg(long, value_name = "COINS|all")]
    coins: Option<String>,
    #[arg(long, value_enum, value_name = "l2|l2Book")]
    book_feed: Option<BookFeed>,
    #[arg(long, value_enum)]
    ws_redundancy: Option<WsRedundancy>,
    #[arg(long, value_name = "ADDR")]
    listen: Option<SocketAddr>,
    #[arg(long, value_name = "SECS")]
    rotate_secs: Option<u64>,
    #[arg(long)]
    no_funding: bool,
    #[arg(long, value_name = "ENV_VAR")]
    token_env: Option<String>,
    #[arg(long, value_name = "DAYS")]
    retention_days: Option<u64>,
    #[arg(long, value_name = "MB")]
    min_free_disk_mb: Option<u64>,
    #[arg(long)]
    expose_metrics: bool,
    #[arg(long, value_name = "URL")]
    ws_url: Option<String>,
    #[arg(long, value_name = "URL")]
    info_url: Option<String>,
    #[arg(long, default_value = "text", value_parser = ["text", "json"])]
    log_format: String,
}

#[derive(Subcommand)]
enum Command {
    /// Repair missing official funding hours in a stopped dataset.
    Backfill(BackfillArgs),
    /// Collect Hyperliquid mainnet perp l2Book + trades (+ optional hourly funding) and serve HTTP v1.
    Run(Box<RunArgs>),
    /// Verify dataset manifest, daily indexes, Nautilus Parquet schemas, hashes, and show segments/gaps.
    Check {
        dir: PathBuf,
        #[arg(long)]
        verify_hash: bool,
        #[arg(long)]
        json: bool,
    },
}

#[derive(clap::Args)]
struct BackfillArgs {
    #[arg(long)]
    out: PathBuf,
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    coins: Option<String>,
    #[arg(long, default_value = "funding")]
    stream: String,
    #[arg(long,value_parser=parse_time)]
    from: Option<u64>,
    #[arg(long,value_parser=parse_time)]
    to: Option<u64>,
    #[arg(long)]
    info_url: Option<String>,
    #[arg(long)]
    dry_run: bool,
    #[arg(long)]
    json: bool,
}

fn parse_time(v: &str) -> Result<u64> {
    if let Ok(n) = v.parse() {
        return Ok(n);
    }
    Ok(chrono::DateTime::parse_from_rfc3339(v)?
        .timestamp_millis()
        .try_into()?)
}

async fn backfill(a: BackfillArgs) -> Result<()> {
    ensure!(
        a.stream == "funding",
        "仅支持 funding，历史盘口/成交归档源将在后续阶段按需接入 BackfillProvider"
    );
    ensure!(
        a.from.zip(a.to).is_none_or(|(f, t)| f <= t),
        "invalid time range"
    );
    let cfg = a
        .config
        .map(|p| FileConfig::load(&p))
        .transpose()?
        .unwrap_or_default();
    let selection = parse_coins_arg(
        &a.coins
            .or_else(|| cfg.coins.map(|v| v.join(",")))
            .unwrap_or_else(|| "all".into()),
    )?;
    let recovery = open_maintenance(&a.out, a.dry_run)?;
    let publisher = Publisher::from_recovery(a.out, &recovery, Arc::new(Metrics::new()));
    ensure!(
        (1..=600).contains(&cfg.ws.rest_weight_per_min),
        "invalid REST budget"
    );
    let provider = HyperliquidFundingBackfillProvider {
        http: InfoHttpClient::new()?,
        url: a.info_url.unwrap_or(cfg.info_url),
        limiter: TokenBucket::per_minute(cfg.ws.rest_weight_per_min),
    };
    let end = settled(now_utc_ms()).min(a.to.map(floor).unwrap_or(u64::MAX));
    let mut out = BackfillOutcome::default();
    let (_tx, mut sd) = watch::channel(false);
    let mut missing = BTreeMap::new();
    if let CoinSelection::Explicit(coins) = &selection {
        for c in coins {
            let id = canonical_instrument_id(c)?;
            ensure!(
                recovery
                    .manifest
                    .instruments
                    .iter()
                    .any(|i| i.instrument_id == id),
                "no local precision for {c}"
            );
        }
    }
    for inst in &recovery.manifest.instruments {
        let coin = coin_from_instrument_id(&inst.instrument_id)?;
        if let CoinSelection::Explicit(coins) = &selection
            && !coins.iter().any(|c| c == coin)
        {
            continue;
        }
        let (first, existing) = publisher.funding_inventory(&inst.instrument_id, true)?;
        let start = floor(a.from.or(first).unwrap_or(end));
        let mut hours = std::collections::BTreeSet::new();
        for h in (start..=end).step_by(HOUR_MS as usize) {
            out.scanned_windows += 1;
            if existing.contains(&h) {
                out.skipped_existing += 1;
            } else {
                hours.insert(h);
            }
        }
        if a.dry_run {
            missing.insert(coin, hours);
            continue;
        }
        let result = provider
            .execute(
                BackfillRequest {
                    coin,
                    sz_decimals: inst.sz_decimals,
                    hours,
                },
                &publisher,
                &mut sd,
            )
            .await?;
        out.backfilled_shards += result.backfilled_shards;
        out.revised_days += result.revised_days;
        out.unavailable_windows += result.unavailable_windows;
        out.skipped_existing += result.skipped_existing;
    }
    if a.json {
        let mut value = serde_json::to_value(&out)?;
        if a.dry_run {
            value["missing_hours"] = serde_json::to_value(&missing)?
        }
        println!("{value}");
    } else {
        println!(
            "scanned_windows={} skipped_existing={} backfilled_shards={} unavailable_windows={} revised_days={}",
            out.scanned_windows,
            out.skipped_existing,
            out.backfilled_shards,
            out.unavailable_windows,
            out.revised_days
        );
        if a.dry_run {
            println!("missing_hours={missing:?}")
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("velo-collector: failed to start runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let res = match cli.command {
        Command::Backfill(args) => rt.block_on(backfill(args)),
        Command::Run(args) => {
            let RunArgs {
                config,
                out,
                coins,
                book_feed,
                ws_redundancy,
                listen,
                rotate_secs,
                no_funding,
                token_env,
                retention_days,
                min_free_disk_mb,
                expose_metrics,
                ws_url,
                info_url,
                log_format,
            } = *args;
            init_logging(&log_format);
            let file_cfg = match config {
                Some(path) => match FileConfig::load(&path) {
                    Ok(c) => c,
                    Err(err) => {
                        eprintln!("velo-collector: {err:#}");
                        return ExitCode::FAILURE;
                    }
                },
                None => FileConfig::default(),
            };
            let cfg = match CollectorConfig::from_file_and_overrides(
                file_cfg,
                CliOverrides {
                    out,
                    coins,
                    book_feed,
                    ws_redundancy,
                    listen,
                    rotate_secs,
                    no_funding,
                    token_env,
                    retention_days,
                    min_free_disk_mb,
                    ws_url,
                    info_url,
                    expose_metrics,
                },
            ) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("velo-collector: {err:#}");
                    return ExitCode::FAILURE;
                }
            };
            rt.block_on(run_collector(cfg, wait_termination_signal()))
        }
        Command::Check {
            dir,
            verify_hash,
            json,
        } => run_check(dir, verify_hash, json),
    };

    rt.shutdown_timeout(Duration::from_secs(1));
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("velo-collector: {err:#}");
            ExitCode::FAILURE
        }
    }
}

fn init_logging(format: &str) {
    let level = std::env::var("RUST_LOG")
        .ok()
        .and_then(|v| v.parse::<tracing::Level>().ok())
        .unwrap_or(tracing::Level::INFO);
    let _ = tracing_subscriber::fmt()
        .with_max_level(level)
        .with_ansi(format != "json")
        .try_init();
}

fn run_check(dir: PathBuf, verify_hash: bool, json_out: bool) -> Result<()> {
    let report = check_dataset(&dir, verify_hash)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "Dataset {} (verify_hash={verify_hash}, instruments={})",
            if report.valid { "OK" } else { "INVALID" },
            report.instruments.len()
        );
        for inst in &report.instruments {
            println!(
                "  {} (szDecimals={}) days={} shards={} segments={} gaps={}",
                inst.instrument_id,
                inst.sz_decimals,
                inst.days,
                inst.shards,
                inst.continuous_segments.len(),
                inst.gaps.len()
            );
            println!(
                "    live_shards={} backfill_shards={} healed_gaps={} missing_funding_hours={}",
                inst.live_shards,
                inst.backfill_shards,
                inst.healed_gaps,
                inst.missing_funding_hours
            );
            for seg in &inst.continuous_segments {
                println!("    segment: [{}, {})", seg.from, seg.to);
            }
            for gap in &inst.gaps {
                println!(
                    "    gap:     [{}, {}) reason={}",
                    gap.from, gap.to, gap.reason
                );
            }
            for gap in &inst.unreported_gaps {
                println!(
                    "    unreported_gap: [{}, {}) source={:?}",
                    gap.from, gap.to, gap.source
                );
            }
        }
    }
    ensure!(report.valid, "unreported market data gaps");
    Ok(())
}

async fn run_collector(cfg: CollectorConfig, stop: impl Future<Output = ()>) -> Result<()> {
    let recovery = open_and_recover(&cfg.out)?;
    if recovery.had_unclean_exit {
        warn!("previous run did not exit cleanly");
    }

    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        cfg.out.clone(),
        &recovery,
        Arc::clone(&metrics),
    ));

    publisher.refresh_manifest()?;
    let http_client = InfoHttpClient::new()?;
    let universe = fetch_active_perps(&http_client, &cfg.info_url).await?;
    let selected = resolve_selected_coins(&cfg.coins, &universe, &cfg.ws)?;
    info!(
        coins = selected.len(),
        book_feed = cfg.ws.book_feed.as_str(),
        out = %cfg.out.display(),
        rotate_secs = cfg.rotate_secs,
        funding_history = cfg.funding_history,
        "starting velo-collector"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Spawn one bounded writer pipeline per selected coin.
    let mut handles = BTreeMap::new();
    let mut writer_tasks = Vec::with_capacity(selected.len());
    for (coin, &sz_decimals) in &selected {
        let inst_id = canonical_instrument_id(coin)?;
        let prior_last_to = recovery.last_market_to_by_instrument.get(&inst_id).copied();
        let prior_gap_reason = prior_last_to.map(|_| {
            if recovery.had_unclean_exit {
                "process_crash_recovery".to_owned()
            } else {
                "graceful_restart".to_owned()
            }
        });
        let (handle, task) = spawn_coin_pipeline(
            CoinPipelineConfig {
                ws: cfg.ws.clone(),
                coin: coin.clone(),
                sz_decimals,
                rotate_ms: cfg.rotate_ms(),
                rollover_grace_ms: cfg.ws.rollover_grace_ms,
                channel_capacity: cfg.ws.channel_capacity,
                prior_last_to_ms: prior_last_to,
                prior_gap_reason,
                include_empty_trades: true,
            },
            Arc::clone(&publisher),
            Arc::clone(&metrics),
        )?;
        handles.insert(coin.clone(), handle);
        writer_tasks.push(task);
    }

    // Spawn sharded WebSocket connection pool.
    let ws_tasks = spawn_ws_pool(
        cfg.ws_url.clone(),
        cfg.ws.clone(),
        handles.clone(),
        Arc::clone(&metrics),
        shutdown_rx.clone(),
    );

    // Spawn optional hourly official fundingHistory poller.
    let funding_task = if cfg.funding_history {
        let poller = FundingPoller::new(
            http_client.clone(),
            cfg.info_url.clone(),
            cfg.ws.rest_weight_per_min,
            Arc::clone(&publisher),
            Arc::clone(&metrics),
            selected.clone(),
        )
        .with_audit(cfg.retention_days, cfg.funding_audit_max_lookback_hours);
        let sd = shutdown_rx.clone();
        Some(tokio::spawn(async move { poller.run(sd).await }))
    } else {
        None
    };

    // Spawn periodic meta refresh to detect `szDecimals` changes.
    let meta_task = {
        let http = http_client.clone();
        let url = cfg.info_url.clone();
        let mut known = selected.clone();
        let handles_ref = handles.clone();
        let mut sd = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(300));
            ticker.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = sd.changed() => { if *sd.borrow() { break; } }
                    _ = ticker.tick() => {
                        match tokio::select!{_=sd.changed()=>break,r=fetch_active_perps(&http,&url)=>r} {
                            Ok(fresh) => {
                                for (coin, old_sz) in &mut known {
                                    if let Some(&new_sz) = fresh.get(coin)
                                        && new_sz != *old_sz
                                    {
                                        *old_sz = new_sz;
                                        if let Some(h) = handles_ref.get(coin) {
                                            let _ = h.ctrl_tx.send(ControlCmd::UpdateSpec { sz_decimals: new_sz }).await;
                                        }
                                    }
                                }
                            }
                            Err(err) => warn!(error = %err, "periodic meta refresh failed"),
                        }
                    }
                }
            }
        })
    };

    // Spawn optional read-only HTTP v1 distribution server.
    let http_server = if cfg.http.listen.is_some() {
        Some(
            spawn_http_server(
                cfg.out.clone(),
                cfg.http.clone(),
                cfg.bearer_token.clone(),
                Arc::clone(&metrics),
                shutdown_rx.clone(),
            )
            .await?,
        )
    } else {
        None
    };

    // Spawn periodic disk space guard, retention pruner, and status summary logger.
    let ops_task = {
        let out_dir = cfg.out.clone();
        let min_free_bytes = cfg.min_free_disk_mb.saturating_mul(1024 * 1024);
        let retention = cfg.retention_days;
        let interval_secs = cfg.status_interval_secs.max(5);
        let metrics = Arc::clone(&metrics);
        let publisher = Arc::clone(&publisher);
        let shutdown_trigger = shutdown_tx.clone();
        let mut sd = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
            loop {
                tokio::select! {
                    biased;
                    _ = sd.changed() => { if *sd.borrow() { break; } }
                    _ = ticker.tick() => {
                        if let Ok(free) = available_disk_bytes(&out_dir) {
                            metrics.disk_free_bytes.store(free, Ordering::Relaxed);
                            if min_free_bytes > 0 && free < min_free_bytes {
                                error!(
                                    free_mb = free / (1024 * 1024),
                                    min_mb = min_free_bytes / (1024 * 1024),
                                    "free disk space below threshold; triggering safe seal & shutdown"
                                );
                                metrics.disk_healthy.store(false, Ordering::Release);
                                let _ = shutdown_trigger.send(true);
                                break;
                            }
                        }
                        if let Some(days) = retention {
                            match tokio::select!{_=sd.changed()=>break,r=publisher.prune_expired_days(days,now_utc_ms(),Duration::from_secs(60))=>r} {
                                Ok(n) if n > 0 => info!(pruned_days = n, "pruned expired local days"),
                                Err(err) => warn!(error = %err, "retention prune failed"),
                                _ => {}
                            }
                        }
                        info!(
                            ws_active = metrics.ws_active_conns.load(Ordering::Relaxed),
                            ws_expected = metrics.ws_expected_conns.load(Ordering::Relaxed),
                            ws_rtt_ms = metrics.ws_last_rtt_ms.load(Ordering::Relaxed),
                            frames = metrics.frames_received.load(Ordering::Relaxed),
                            written=metrics.frames_written.load(Ordering::Relaxed), dropped_pre_anchor=metrics.frames_dropped_pre_anchor.load(Ordering::Relaxed),
                            rejected = metrics.frames_rejected.load(Ordering::Relaxed),
                            shards = metrics.shards_published.load(Ordering::Relaxed),
                            gaps = metrics.gaps_recorded.load(Ordering::Relaxed),
                            http_conns = metrics.http_active_conns.load(Ordering::Relaxed),
                            free_mb = metrics.disk_free_bytes.load(Ordering::Relaxed) / (1024 * 1024),
                            "collector status"
                        );
                    }
                }
            }
        })
    };

    // Wait for shutdown signal (Ctrl-C / SIGTERM) or internal disk-low shutdown.
    let mut sd_wait = shutdown_rx.clone();
    tokio::select! {
        _ = stop => {
            info!("received shutdown signal; sealing active shards");
            let _ = shutdown_tx.send(true);
        }
        _ = sd_wait.changed() => {}
    }

    // Phase 1. Stop producers. Hung network operations cannot spend the disk budget.
    let stopped = join_phase(ws_tasks, 2).await;
    // Phase 2. Every coin can seal concurrently, even if one control queue is full.
    let drain = async {
        let sent = futures_util::future::join_all(
            handles
                .values()
                .map(|h| h.ctrl_tx.send(ControlCmd::Shutdown)),
        )
        .await;
        let joined = futures_util::future::join_all(&mut writer_tasks).await;
        sent.iter().all(Result::is_ok) && joined.iter().all(Result::is_ok)
    };
    let flushed = tokio::time::timeout(Duration::from_secs(15), drain)
        .await
        .unwrap_or(false);
    if !flushed {
        for t in writer_tasks {
            t.abort();
        }
    }
    // Phase 3. Reap auxiliaries separately from the writers.
    let mut aux = vec![ops_task, meta_task];
    aux.extend(funding_task);
    aux.extend(http_server.map(|s| s.task));
    let reaped = join_phase(aux, 3).await;
    // Phase 4. Missing marker is deliberate on failure, even for an empty staging dir.
    ensure!(
        flushed && stopped && reaped && metrics.disk_healthy.load(Ordering::Acquire),
        "unclean shutdown, preserving staging"
    );
    let staging = cfg.out.join(".staging");
    if staging.try_exists()? {
        std::fs::remove_dir_all(staging)?;
    }
    velo_collector::index::write_bytes_atomic(&cfg.out.join(".clean_shutdown"), b"ok")?;
    info!("velo-collector stopped cleanly");
    Ok(())
}

async fn join_phase(mut tasks: Vec<tokio::task::JoinHandle<()>>, secs: u64) -> bool {
    match tokio::time::timeout(
        Duration::from_secs(secs),
        futures_util::future::join_all(&mut tasks),
    )
    .await
    {
        Ok(r) => r.iter().all(Result::is_ok),
        Err(_) => {
            for t in tasks {
                t.abort()
            }
            false
        }
    }
}

async fn wait_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use futures_util::{SinkExt, StreamExt};
    use http_body_util::{BodyExt, Full};
    use hyper::{Request, Response, body::Incoming, service::service_fn};
    use hyper_util::rt::TokioIo;
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    #[tokio::test]
    async fn r02_shutdown_during_hung_funding_preserves_bucket() {
        let dir = tempfile::tempdir().unwrap();
        let rest = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let file = FileConfig {
            out: Some(dir.path().into()),
            coins: Some(vec!["BTC".into()]),
            info_url: format!("http://{}/info", rest.local_addr().unwrap()),
            ws_url: format!("ws://{}", ws.local_addr().unwrap()),
            ..Default::default()
        };
        let cfg = CollectorConfig::from_file_and_overrides(
            file,
            CliOverrides {
                ws_redundancy: Some(WsRedundancy::Single),
                ..Default::default()
            },
        )
        .unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let ready = started.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = rest.accept().await.unwrap();
                let ready = ready.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |r: Request<Incoming>| {
                        let ready = ready.clone();
                        async move {
                            let body = r.into_body().collect().await.unwrap().to_bytes();
                            if body.windows(14).any(|w| w == b"fundingHistory") {
                                ready.notify_one();
                                tokio::time::sleep(Duration::from_secs(60)).await;
                            }
                            Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from_static(
                                br#"{"universe":[{"name":"BTC","szDecimals":5}]}"#,
                            ))))
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), svc)
                        .await;
                });
            }
        });
        let (stop, rx) = tokio::sync::oneshot::channel();
        let run = tokio::spawn(run_collector(cfg, async { rx.await.unwrap() }));
        let mut socket = accept_async(ws.accept().await.unwrap().0).await.unwrap();
        for _ in 0..2 {
            let msg = socket.next().await.unwrap().unwrap();
            let v: serde_json::Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let ack = json!({"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":v["subscription"]}});
            socket
                .send(Message::Text(ack.to_string().into()))
                .await
                .unwrap();
        }
        let book = json!({"channel":"l2","data":{"s":{"coin":"BTC","time":now_utc_ms(),"levels":[[{"px":"50000","sz":"1","n":1}],[{"px":"50001","sz":"1","n":1}]]}}});
        socket
            .send(Message::Text(book.to_string().into()))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            started.notified().await;
            while !dir.path().join(".staging").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await
            }
        })
        .await
        .unwrap();
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), run)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(dir.path().join(".clean_shutdown").exists());
        assert!(!dir.path().join(".staging").exists());
        assert_eq!(
            check_dataset(dir.path(), true).unwrap().instruments[0]
                .continuous_segments
                .len(),
            1
        );
    }
}
