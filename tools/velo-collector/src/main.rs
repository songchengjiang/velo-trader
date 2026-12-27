//! Minimal standalone CLI for `velo-collector` (`run` and `check`).

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::Result;
use clap::{Parser, Subcommand};
use tokio::sync::watch;
use tracing::{error, info, warn};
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
        Command::Run(args) => {
            let RunArgs {
                config,
                out,
                coins,
                book_feed,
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
            rt.block_on(run_collector(cfg))
        }
        Command::Check {
            dir,
            verify_hash,
            json,
        } => run_check(dir, verify_hash, json),
    };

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
            "Dataset OK (verify_hash={verify_hash}, instruments={})",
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
            for seg in &inst.continuous_segments {
                println!("    segment: [{}, {})", seg.from, seg.to);
            }
            for gap in &inst.gaps {
                println!(
                    "    gap:     [{}, {}) reason={}",
                    gap.from, gap.to, gap.reason
                );
            }
        }
    }
    Ok(())
}

async fn run_collector(cfg: CollectorConfig) -> Result<()> {
    let recovery = open_and_recover(&cfg.out)?;
    if recovery.had_orphan_staging {
        warn!("cleaned orphan .staging files from an unclean previous run");
    }

    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        cfg.out.clone(),
        &recovery,
        Arc::clone(&metrics),
    ));

    let http_client = InfoHttpClient::new()?;
    let universe = fetch_active_perps(&http_client, &cfg.info_url).await?;
    let selected = resolve_selected_coins(&cfg.coins, &universe, cfg.ws.max_total_subs)?;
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
        let prior_last_to = recovery.last_to_by_instrument.get(&inst_id).copied();
        let prior_gap_reason = prior_last_to.map(|_| {
            if recovery.had_orphan_staging {
                "process_crash_recovery".to_owned()
            } else {
                "graceful_restart".to_owned()
            }
        });
        let (handle, task) = spawn_coin_pipeline(
            CoinPipelineConfig {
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
        );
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
                        match fetch_active_perps(&http, &url).await {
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
                            match publisher
                                .prune_expired_days(days, now_utc_ms(), Duration::from_secs(60))
                                .await
                            {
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
        _ = wait_termination_signal() => {
            info!("received shutdown signal; sealing active shards");
            let _ = shutdown_tx.send(true);
        }
        _ = sd_wait.changed() => {}
    }

    // Stop WS & auxiliary tasks first, then flush/seal all coin writer pipelines within 10s.
    let drain = async {
        for t in ws_tasks {
            let _ = t.await;
        }
        if let Some(t) = funding_task {
            let _ = t.await;
        }
        let _ = meta_task.await;
        let _ = ops_task.await;
        for h in handles.values() {
            let _ = h.ctrl_tx.send(ControlCmd::Shutdown).await;
        }
        for t in writer_tasks {
            let _ = t.await;
        }
        if let Some(srv) = http_server {
            let _ = srv.task.await;
        }
    };
    if tokio::time::timeout(Duration::from_secs(10), drain)
        .await
        .is_err()
    {
        warn!("graceful shutdown exceeded 10s drain budget");
    }
    let _ = std::fs::remove_dir_all(cfg.out.join(".staging"));
    info!("velo-collector stopped cleanly");
    Ok(())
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
