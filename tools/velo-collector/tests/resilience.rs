//! v4 offline fault-injection and revision compatibility tests.
use arrow_array::StringArray;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Incoming, header, service::service_fn};
use hyper_util::{
    client::legacy::Client,
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::tempdir;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, watch},
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};
use velo_collector::{
    backfill::{BackfillProvider, BackfillRequest, funding::HyperliquidFundingBackfillProvider},
    check::check_dataset,
    config::{CliOverrides, CoinSelection, CollectorConfig, FileConfig, HttpConfig, WsConfig},
    index::{GapEntry, GapStatus, Manifest, ShardOrigin, ShardSource},
    ingest::{
        funding::FundingPoller,
        http_client::InfoHttpClient,
        meta::resolve_selected_coins,
        ws::{TokenBucket, shard_coins, spawn_ws_pool},
    },
    metrics::Metrics,
    serve::http::spawn_http_server,
    storage::{
        publish::{MarketBackfillCommit, MarketRows, Publisher},
        recovery::{RecoveryState, open_and_recover},
        writer::{
            CoinEvent, CoinPipelineConfig, CoinPipelineHandle, ControlCmd, LegEvent,
            spawn_coin_pipeline,
        },
    },
    validate::{HOUR_MS, RawBook},
};
const T: u64 = 1704067200000;
const ID: &str = "BTC-USD-PERP.HYPERLIQUID";
fn dataset(dir: &Path) -> (RecoveryState, Arc<Metrics>, Arc<Publisher>) {
    let r = open_and_recover(dir).unwrap();
    let m = Arc::new(Metrics::new());
    let p = Arc::new(Publisher::from_recovery(dir.into(), &r, m.clone()));
    (r, m, p)
}
fn book(t: u64) -> Value {
    json!({"coin":"BTC","time":t,"levels":[[{"px":"50000","sz":"1","n":1}],[{"px":"50001","sz":"1","n":1}]]})
}
fn raw(t: u64) -> RawBook {
    serde_json::from_value(book(t)).unwrap()
}
fn trade(t: u64, id: u64) -> Value {
    json!({"coin":"BTC","time":t,"tid":id,"side":"B","px":"50000","sz":"1"})
}
fn rate(t: u64) -> String {
    format!(r#"{{ "time": {t}, "coin": "BTC", "fundingRate": "0.00001" }}"#)
}
fn archive(from: u64, to: u64) -> MarketBackfillCommit {
    MarketBackfillCommit {
        from_ms: from,
        to_ms: to,
        instrument_id: ID.into(),
        sz_decimals: 5,
        provider: "fixture".into(),
        rows: MarketRows::Books(vec![raw(from)]),
    }
}
fn pipeline(
    p: &Arc<Publisher>,
    m: &Arc<Metrics>,
    r: &RecoveryState,
    ws: &WsConfig,
) -> (CoinPipelineHandle, tokio::task::JoinHandle<()>) {
    spawn_coin_pipeline(
        CoinPipelineConfig {
            coin: "BTC".into(),
            sz_decimals: 5,
            rotate_ms: HOUR_MS,
            rollover_grace_ms: 50,
            channel_capacity: 128,
            prior_last_to_ms: r.last_market_to_by_instrument.get(ID).copied(),
            prior_gap_reason: Some(
                if r.had_unclean_exit {
                    "process_crash_recovery"
                } else {
                    "graceful_restart"
                }
                .into(),
            ),
            include_empty_trades: false,
            ws: ws.clone(),
        },
        p.clone(),
        m.clone(),
    )
    .unwrap()
}
async fn activate(h: &CoinPipelineHandle, leg: usize, epoch: u64) -> Arc<Notify> {
    let force = Arc::new(Notify::new());
    h.ctrl_tx
        .send(ControlCmd::LegActive {
            leg,
            epoch,
            force: force.clone(),
        })
        .await
        .unwrap();
    force
}
async fn send(h: &CoinPipelineHandle, leg: usize, event: CoinEvent) {
    send_epoch(h, leg, 1, event).await;
}
async fn send_epoch(h: &CoinPipelineHandle, leg: usize, epoch: u64, event: CoinEvent) {
    h.leg_data_tx[leg]
        .send(LegEvent {
            leg,
            epoch,
            event,
            received: Instant::now(),
        })
        .await
        .unwrap();
    tokio::task::yield_now().await;
}
async fn anchor(h: &CoinPipelineHandle, leg: usize, t: u64) {
    send(h, leg, CoinEvent::Book(raw(t))).await;
}
async fn tick(h: &CoinPipelineHandle, leg: usize, t: u64, id: u64) {
    send(
        h,
        leg,
        CoinEvent::Trade(serde_json::from_value(trade(t, id)).unwrap()),
    )
    .await;
}
async fn end(h: CoinPipelineHandle, task: tokio::task::JoinHandle<()>) {
    h.ctrl_tx.send(ControlCmd::Shutdown).await.unwrap();
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}
async fn fault(h: &CoinPipelineHandle, leg: usize) {
    let (done, rx) = tokio::sync::oneshot::channel();
    h.ctrl_tx
        .send(ControlCmd::LegFault {
            leg,
            epoch: 1,
            reason: "ws_disconnect".into(),
            done,
        })
        .await
        .unwrap();
    rx.await.unwrap();
}
fn read_trade_ids(dir: &Path, publisher: &Publisher) -> Vec<u64> {
    let mut ids = Vec::new();
    for day in publisher.snapshot_daily_indexes() {
        for shard in day
            .shards
            .iter()
            .filter(|s| s.source == ShardSource::Trades)
        {
            let file = fs::File::open(dir.join(&shard.path)).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .build()
                .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                let column = batch
                    .column_by_name("trade_id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                ids.extend(column.iter().map(|id| id.unwrap().parse::<u64>().unwrap()));
            }
        }
    }
    ids
}

#[tokio::test]
async fn burst_survives_duplicates_row_groups_and_mid_timestamp_failover() {
    let d = tempdir().unwrap();
    let (r, m, p) = dataset(d.path());
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, T).await;
    wait_until(|| m.frames_written.load(Ordering::Acquire) == 1).await;
    activate(&h, 1, 1).await;
    anchor(&h, 1, T).await;
    // Cross the former 512 limit, row groups (1024), and standby ring (4096).
    for id in 1..=4608 {
        tick(&h, 0, T + 1, id).await;
        tick(&h, 1, T + 1, id).await;
    }
    tick(&h, 0, T + 1, 1).await;
    tick(&h, 1, T + 1, 1).await;
    // Only the standby received the tail before the active leg disconnected.
    for id in 4609..=5120 {
        tick(&h, 1, T + 1, id).await;
    }
    fault(&h, 0).await;
    tick(&h, 1, T + 1, 1).await;
    tick(&h, 1, T + 1, 5121).await;
    tick(&h, 1, T + 2, 1).await;
    anchor(&h, 1, T + 3).await;
    end(h, j).await;
    assert_eq!(m.frames_rejected.load(Ordering::Acquire), 0);
    assert_eq!(m.ws_failovers.load(Ordering::Acquire), 1);
    let report = check_dataset(d.path(), true).unwrap();
    assert!(report.instruments[0].gaps.is_empty());
    assert_eq!(
        read_trade_ids(d.path(), &p),
        (1..=5121).chain([1]).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn burst_still_rejects_conflicting_payload_for_early_id() {
    let d = tempdir().unwrap();
    let (r, m, p) = dataset(d.path());
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    let reset = activate(&h, 0, 1).await;
    anchor(&h, 0, T).await;
    for id in 1..=1025 {
        tick(&h, 0, T + 1, id).await;
    }
    let mut conflict = trade(T + 1, 1);
    conflict["sz"] = json!("2");
    send(
        &h,
        0,
        CoinEvent::Trade(serde_json::from_value(conflict).unwrap()),
    )
    .await;
    timeout(Duration::from_secs(3), reset.notified())
        .await
        .unwrap();
    activate(&h, 1, 1).await;
    anchor(&h, 1, T + 500).await;
    end(h, j).await;
    assert_eq!(read_trade_ids(d.path(), &p), (1..=1025).collect::<Vec<_>>());
    let report = check_dataset(d.path(), true).unwrap();
    let gaps = &report.instruments[0].gaps;
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].reason, "conflicting_trade_id");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn audit_finds_only_the_unreported_part_of_a_restart_hole() {
    let d = tempdir().unwrap();
    let (_r, m, p) = dataset(d.path());
    let from = 1_798_386_864_574;
    let hour = 1_798_387_200_000;
    p.commit_market_backfill_shard(archive(from - 1000, from))
        .unwrap();
    p.commit_market_backfill_shard(archive(hour + 476, hour + 1000))
        .unwrap();
    p.commit_funding_backfill_shard(
        ID,
        5,
        hour - HOUR_MS,
        format!("[{}]", rate(hour - HOUR_MS)).as_bytes(),
        "fixture",
    )
    .unwrap();
    p.record_gap(
        ID,
        GapEntry {
            from: hour,
            to: hour + 476,
            reason: "graceful_restart".into(),
            status: GapStatus::Open,
            healed_revision: None,
        },
    )
    .unwrap();
    let before = fs::read(d.path().join("manifest.json")).unwrap();
    let check = |json: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_velo-collector"));
        cmd.arg("check").arg(d.path()).arg("--verify-hash");
        if json {
            cmd.arg("--json");
        }
        cmd.output().unwrap()
    };
    let output = check(true);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report["instruments"][0]["unreported_gaps"],
        json!([{"source":"l2_book","from":from,"to":hour}])
    );
    assert_eq!(
        report["instruments"][0]["gaps"].as_array().unwrap().len(),
        1
    );
    assert_eq!(report["valid"], false);
    assert!(!output.status.success());
    if let Some(velo) = std::env::var_os("VELO_TEST_CLI") {
        let (_tx, sd) = watch::channel(false);
        let url = format!("{}/v1", http(d.path(), &m, sd).await);
        let ls = Command::new(velo)
            .env_remove("VELO_DATA_TOKEN")
            .args(["data", "ls", "--source", &url, "--symbol", "BTC", "--json"])
            .output()
            .unwrap();
        assert!(ls.status.success(), "{ls:?}");
        let listing = cli_data(&ls, "data.ls");
        assert_eq!(
            listing["unreported_gaps"],
            report["instruments"][0]["unreported_gaps"]
        );
    }
    let text = check(false);
    assert!(!text.status.success());
    assert!(
        String::from_utf8(text.stdout)
            .unwrap()
            .contains(&format!("unreported_gap: [{from}, {hour})"))
    );
    assert_eq!(before, fs::read(d.path().join("manifest.json")).unwrap());
    p.record_gap(
        ID,
        GapEntry {
            from,
            to: hour,
            reason: "historical_outage".into(),
            status: GapStatus::Open,
            healed_revision: None,
        },
    )
    .unwrap();
    assert!(check(true).status.success());
}

#[tokio::test]
async fn r01_r02_market_waterline_restart_precision_and_dirty_marker() {
    let d = tempdir().unwrap();
    let t = T + 600_000;
    {
        let (r, m, p) = dataset(d.path());
        let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
        activate(&h, 0, 1).await;
        anchor(&h, 0, T).await;
        anchor(&h, 0, t - 1).await;
        end(h, j).await;
        p.commit_funding_shard(ID, 4, T, format!("[{}]", rate(T)).as_bytes())
            .unwrap();
        let man: Manifest =
            serde_json::from_slice(&fs::read(d.path().join("manifest.json")).unwrap()).unwrap();
        assert_eq!(man.instruments[0].to, t);
        fs::write(d.path().join(".clean_shutdown"), b"ok").unwrap();
    }
    {
        let (r, m, p) = dataset(d.path());
        assert!(!r.had_unclean_exit);
        assert_eq!(r.last_market_to_by_instrument[ID], t);
        assert!(!d.path().join(".clean_shutdown").exists());
        let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
        activate(&h, 0, 1).await;
        anchor(&h, 0, t).await;
        anchor(&h, 0, t + 3000).await;
        end(h, j).await;
        assert_eq!(m.frames_dropped_pre_anchor.load(Ordering::Relaxed), 1);
        assert_eq!(m.frames_written.load(Ordering::Relaxed), 1);
        let day = &p.snapshot_daily_indexes()[0];
        assert!(day.specs.windows(2).all(|v| v[0].to <= v[1].from));
        let g = &day.gaps[0];
        assert_eq!(
            (g.from, g.to, g.reason.as_str()),
            (t, t + 3000, "graceful_restart")
        );
    }
    let (r, m, p) = dataset(d.path());
    assert!(r.had_unclean_exit);
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, t + 5000).await;
    end(h, j).await;
    assert_eq!(
        p.snapshot_daily_indexes()[0].gaps[1].reason,
        "process_crash_recovery"
    );
}

#[tokio::test]
async fn r01_first_eligible_leg_anchors_after_restart() {
    let d = tempdir().unwrap();
    {
        let (_r, _, p) = dataset(d.path());
        p.commit_market_backfill_shard(archive(T, T + 10)).unwrap();
        fs::write(d.path().join(".clean_shutdown"), b"ok").unwrap();
    }
    let (r, m, p) = dataset(d.path());
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, T + 9).await;
    anchor(&h, 0, T + 10).await;
    activate(&h, 1, 1).await;
    tick(&h, 1, T + 11, 1).await;
    wait_until(|| m.frames_dropped_pre_anchor.load(Ordering::Acquire) == 3).await;
    for i in 1..=10 {
        anchor(&h, 1, T + 10 + 500 * i).await;
    }
    wait_until(|| m.frames_written.load(Ordering::Acquire) == 10).await;
    fault(&h, 0).await;
    anchor(&h, 1, T + 5510).await;
    end(h, j).await;
    let report = check_dataset(d.path(), true).unwrap();
    let inst = &report.instruments[0];
    assert_eq!(m.frames_written.load(Ordering::Acquire), 11);
    assert_eq!(m.frames_dropped_pre_anchor.load(Ordering::Acquire), 3);
    assert_eq!(m.ws_failovers.load(Ordering::Acquire), 0);
    assert_eq!(inst.gaps.len(), 1);
    let gap = &inst.gaps[0];
    assert_eq!(
        (gap.from, gap.to, gap.reason.as_str()),
        (T + 10, T + 510, "graceful_restart")
    );
}

#[test]
fn r06_quota_and_group_health() {
    let mut file = FileConfig {
        coins: Some(vec!["BTC".into()]),
        out: Some("x".into()),
        ..Default::default()
    };
    file.ws.max_connections = 1;
    assert!(CollectorConfig::from_file_and_overrides(file, CliOverrides::default()).is_err());
    let u = BTreeMap::from([
        ("BTC".into(), 5),
        ("ETH".into(), 4),
        ("SOL".into(), 3),
        ("HYPE".into(), 2),
    ]);
    let mut ws = WsConfig::default();
    let coins: Vec<_> = resolve_selected_coins(&CoinSelection::AllActive, &u, &ws)
        .unwrap()
        .into_keys()
        .collect();
    let legs = ws.redundancy.legs();
    assert_eq!(
        shard_coins(&coins, ws.max_connections / legs, ws.max_subs_per_conn).len() * legs,
        2
    );
    assert_eq!(coins.len() * 2 * legs, 16);
    ws.max_total_subs = 15;
    assert!(resolve_selected_coins(&CoinSelection::AllActive, &u, &ws).is_err());
    let m = Metrics::new();
    m.ws_groups.store(2, Ordering::Release);
    m.ws_expected_conns.store(4, Ordering::Release);
    m.ws_group_active[0].store(2, Ordering::Release);
    assert!(!m.is_healthy());
    m.ws_group_active[1].store(1, Ordering::Release);
    assert!(m.is_healthy());
    assert_eq!(m.degraded_groups(), 1);
}

#[tokio::test]
async fn r04_r05_stall_duplicate_tail_missed_trade_and_epoch() {
    for mode in ["stall", "missed", "conflict", "cold", "evicted", "both"] {
        let d = tempdir().unwrap();
        let (r, m, p) = dataset(d.path());
        let ws = WsConfig {
            stall_failover_ms: if mode == "stall" { 100 } else { 100000 },
            ..Default::default()
        };
        let (h, j) = pipeline(&p, &m, &r, &ws);
        let force = activate(&h, 0, 1).await;
        anchor(&h, 0, T).await;
        tick(&h, 0, T + 10, 1).await;
        tick(&h, 0, T + 10, 2).await;
        activate(&h, 1, 1).await;
        if mode != "cold" {
            anchor(&h, 1, T).await;
        }
        tick(&h, 1, T + 10, 1).await;
        tick(&h, 1, T + 10, 2).await;
        if mode == "conflict" {
            let mut v = trade(T + 10, 1);
            v["px"] = json!("50001");
            send(&h, 0, CoinEvent::Trade(serde_json::from_value(v).unwrap())).await;
            timeout(Duration::from_secs(1), force.notified())
                .await
                .unwrap();
            assert_eq!(m.frames_rejected.load(Ordering::Relaxed), 1);
        } else {
            tick(&h, 1, T + 10, 3).await;
            if mode == "missed" {
                tick(&h, 0, T + 15, 4).await;
            }
            if mode == "evicted" {
                for i in 1..=65 {
                    anchor(&h, 1, T + i).await;
                }
            }
            if mode == "both" {
                fault(&h, 1).await;
            }
            if mode == "stall" {
                sleep(Duration::from_millis(205)).await;
                assert_eq!(m.ws_failovers.load(Ordering::Acquire), 0);
                anchor(&h, 1, T + 50).await;
                anchor(&h, 1, T + 101).await;
                timeout(Duration::from_secs(1), force.notified())
                    .await
                    .unwrap();
            } else {
                fault(&h, 0).await;
            }
        }
        if mode == "both" {
            activate(&h, 1, 2).await;
        }
        h.leg_data_tx[1]
            .send(LegEvent {
                leg: 1,
                epoch: if mode == "both" { 2 } else { 1 },
                event: CoinEvent::Book(raw(T + 500)),
                received: Instant::now(),
            })
            .await
            .unwrap();
        anchor(&h, 0, T + 9000).await;
        end(h, j).await;
        let report = check_dataset(d.path(), true).unwrap();
        let inst = &report.instruments[0];
        assert_eq!(inst.to, T + 501, "{mode}");
        if mode == "stall" {
            assert!(inst.gaps.is_empty());
            assert_eq!(m.ws_failovers.load(Ordering::Relaxed), 1);
            assert_eq!(m.frames_written.load(Ordering::Relaxed), 7);
        } else {
            let g = &inst.gaps[0];
            assert!(g.to > g.from);
            if mode == "missed" {
                assert_eq!(g.reason, "ws_failover_missed_trade");
            }
            if mode == "conflict" {
                assert_eq!(g.reason, "conflicting_trade_id");
            }
            if mode == "evicted" {
                assert_eq!(g.reason, "ws_failover_buffer_evicted");
            }
        }
    }
}

#[tokio::test]
async fn r05_evicted_trade_needs_exact_confirmation_before_failover() {
    for mode in ["missing", "other_tid", "conflict", "reconnect", "confirmed"] {
        let d = tempdir().unwrap();
        let (r, m, p) = dataset(d.path());
        let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
        activate(&h, 0, 1).await;
        anchor(&h, 0, T).await;
        activate(&h, 1, 1).await;
        anchor(&h, 1, T).await;
        tick(&h, 1, T + 1, 1).await;
        for i in 1..=31 {
            for leg in 0..=1 {
                anchor(&h, leg, T + i * 500).await;
            }
        }
        let mut epoch = 1;
        match mode {
            "confirmed" => tick(&h, 0, T + 1, 1).await,
            "other_tid" => tick(&h, 0, T + 1, 3).await,
            "conflict" => {
                let mut v = trade(T + 1, 1);
                v["sz"] = json!("2");
                send(&h, 0, CoinEvent::Trade(serde_json::from_value(v).unwrap())).await;
            }
            "reconnect" => {
                fault(&h, 1).await;
                epoch = 2;
                activate(&h, 1, epoch).await;
                send_epoch(&h, 1, epoch, CoinEvent::Book(raw(T + 15500))).await;
            }
            _ => {}
        }
        tick(&h, 0, T + 15501, 2).await;
        send_epoch(
            &h,
            1,
            epoch,
            CoinEvent::Trade(serde_json::from_value(trade(T + 15501, 2)).unwrap()),
        )
        .await;
        fault(&h, 0).await;
        send_epoch(&h, 1, epoch, CoinEvent::Book(raw(T + 16000))).await;
        end(h, j).await;
        let report = check_dataset(d.path(), true).unwrap();
        let inst = &report.instruments[0];
        assert_eq!(inst.to, T + 16001, "{mode}");
        if mode == "confirmed" {
            assert_eq!(m.ws_failovers.load(Ordering::Acquire), 1);
            assert!(inst.gaps.is_empty());
            assert_eq!(m.frames_written.load(Ordering::Acquire), 35);
        } else {
            assert_eq!(m.ws_failovers.load(Ordering::Acquire), 0, "{mode}");
            assert_eq!(m.ws_failover_gaps.load(Ordering::Acquire), 1, "{mode}");
            assert_eq!(inst.continuous_segments.len(), 2, "{mode}");
            let g = &inst.gaps[0];
            assert_eq!(
                (g.from, g.to, g.reason.as_str()),
                (T + 15502, T + 16000, "ws_failover_missed_trade"),
                "{mode}"
            );
        }
    }
}

type Socket = WebSocketStream<TcpStream>;
async fn connect(listener: &TcpListener) -> Socket {
    let (socket, _) = timeout(Duration::from_secs(4), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut ws = accept_async(socket).await.unwrap();
    for _ in 0..2 {
        let msg = ws.next().await.unwrap().unwrap();
        let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
        push(&mut ws,json!({"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":v["subscription"]}})).await;
    }
    ws
}
async fn push(ws: &mut Socket, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}
async fn snapshot(ws: &mut Socket, t: u64) {
    push(ws, json!({"channel":"l2","data":{"s":book(t)}})).await;
}
async fn wait_until(f: impl Fn() -> bool) {
    timeout(Duration::from_secs(4), async {
        while !f() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}
async fn http(dir: &Path, m: &Arc<Metrics>, sd: watch::Receiver<bool>) -> String {
    let server = spawn_http_server(
        dir.into(),
        HttpConfig {
            listen: Some("127.0.0.1:0".parse().unwrap()),
            expose_metrics: true,
            per_ip_rps: 100,
            ..Default::default()
        },
        None,
        m.clone(),
        sd,
    )
    .await
    .unwrap();
    format!("http://{}", server.local_addr)
}
async fn get(url: &str, etag: Option<&str>) -> (u16, hyper::HeaderMap, Bytes) {
    let client = Client::builder(TokioExecutor::new()).build_http();
    let mut r = Request::get(url);
    if let Some(e) = etag {
        r = r.header(header::IF_NONE_MATCH, e);
    }
    let resp = client
        .request(r.body(Full::new(Bytes::new())).unwrap())
        .await
        .unwrap();
    (
        resp.status().as_u16(),
        resp.headers().clone(),
        resp.into_body().collect().await.unwrap().to_bytes(),
    )
}

#[tokio::test]
async fn r06_reconnects_cannot_spend_a_fractionally_refilled_slot() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let d = tempdir().unwrap();
    let (r, m, p) = dataset(d.path());
    let ws = WsConfig {
        conn_per_min: 10,
        msg_per_min: 20,
        ..Default::default()
    };
    let (h, j) = pipeline(&p, &m, &r, &ws);
    let (stop, sd) = watch::channel(false);
    let tasks = spawn_ws_pool(
        format!("ws://{}", listener.local_addr().unwrap()),
        ws,
        BTreeMap::from([("BTC".into(), h.clone())]),
        m,
        sd,
    );
    // The old rate bucket allowed connection 11 at t=6s. A rolling window
    // must keep both legs waiting until the first slot actually expires.
    let start = Instant::now();
    for _ in 0..10 {
        let socket = connect(&listener).await;
        sleep(Duration::from_millis(50)).await;
        drop(socket);
    }
    assert!(
        tokio::time::timeout_at(start + Duration::from_secs(8), listener.accept())
            .await
            .is_err()
    );
    stop.send(true).unwrap();
    for task in tasks {
        timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap();
    }
    end(h, j).await;
}

#[tokio::test]
async fn r03_r04_dual_socket_tcp_timeout_resync_and_bad_standby() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let d = tempdir().unwrap();
    let (r, m, p) = dataset(d.path());
    let ws = WsConfig {
        standby_stagger_ms: 150,
        ping_interval_secs: 2,
        pong_timeout_secs: 1,
        ..Default::default()
    };
    let (h, j) = pipeline(&p, &m, &r, &ws);
    let (tx, sd) = watch::channel(false);
    let (_stop, server_sd) = watch::channel(false);
    let base = http(d.path(), &m, server_sd).await;
    let tasks = spawn_ws_pool(
        format!("ws://{}", listener.local_addr().unwrap()),
        ws,
        BTreeMap::from([("BTC".into(), h.clone())]),
        m.clone(),
        sd,
    );
    let mut a = connect(&listener).await;
    snapshot(&mut a, T).await;
    wait_until(|| m.frames_written.load(Ordering::Acquire) == 1).await;
    let mut b = connect(&listener).await;
    let mut bad = book(T);
    bad["levels"][1][0]["px"] = json!("49000");
    push(&mut b, json!({"channel":"l2Book","data":bad})).await;
    wait_until(|| m.frames_rejected.load(Ordering::Acquire) == 1).await;
    let mut b = connect(&listener).await;
    snapshot(&mut b, T).await;
    for s in [&mut a, &mut b] {
        push(
            s,
            json!({"channel":"trades","data":[trade(T+1,1),trade(T+1,2)]}),
        )
        .await;
    }
    push(&mut b, json!({"channel":"trades","data":[trade(T+1,3)]})).await;
    snapshot(&mut b, T + 500).await;
    wait_until(|| m.frames_received.load(Ordering::Acquire) >= 9).await;
    drop(a);
    wait_until(|| m.ws_failovers.load(Ordering::Acquire) == 1).await;
    let (code, _, body) = get(&format!("{base}/healthz"), None).await;
    assert_eq!(code, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["degraded_redundancy"],
        true
    );
    let mut a = connect(&listener).await;
    snapshot(&mut a, T + 500).await;
    // Keep feeding A while B stops replying to ping. A must still be fresh at timeout.
    for i in 1..=24 {
        sleep(Duration::from_millis(100)).await;
        if m.ws_failovers.load(Ordering::Acquire) == 2 {
            break;
        }
        snapshot(&mut a, T + 500 + i * 50).await;
    }
    assert_eq!(m.ws_failovers.load(Ordering::Acquire), 2);
    let mut b = connect(&listener).await;
    snapshot(&mut b, T + 500).await;
    snapshot(&mut b, T + 2000).await;
    wait_until(|| m.ws_active_conns.load(Ordering::Acquire) == 2).await;
    sleep(Duration::from_millis(75)).await;
    push(&mut a, json!({"channel":"l2","data":{"c":"invalid!"}})).await;
    wait_until(|| m.ws_failovers.load(Ordering::Acquire) == 3).await;
    tx.send(true).unwrap();
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(get(&format!("{base}/healthz"), None).await.0, 503);
    end(h, j).await;
    let report = check_dataset(d.path(), true).unwrap();
    assert!(report.instruments[0].gaps.is_empty());
    assert_eq!(report.instruments[0].continuous_segments.len(), 1);
    let mut count = 0;
    for shard in &p.snapshot_daily_indexes()[0].shards {
        let f = fs::File::open(d.path().join(&shard.path)).unwrap();
        let n = ArrowReaderMetadata::load(&f, Default::default())
            .unwrap()
            .metadata()
            .file_metadata()
            .num_rows();
        if shard.source == ShardSource::Trades {
            assert_eq!(n, 3);
        }
        count += n;
    }
    assert_eq!(count as u64, m.frames_written.load(Ordering::Acquire));
}

async fn info_server(rows: Vec<(u64, String)>) -> (String, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let count = hits.clone();
    let rows = Arc::new(rows);
    tokio::spawn(async move {
        loop {
            let (s, _) = listener.accept().await.unwrap();
            let rows = rows.clone();
            let hits = count.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let rows = rows.clone();
                    let hits = hits.clone();
                    async move {
                        let data = req.into_body().collect().await.unwrap().to_bytes();
                        let v: Value = serde_json::from_slice(&data).unwrap();
                        assert_eq!(v["type"], "fundingHistory");
                        let lo = v["startTime"].as_u64().unwrap();
                        let hi = v["endTime"].as_u64().unwrap();
                        let items = rows
                            .iter()
                            .filter(|(h, _)| (lo..=hi).contains(h))
                            .take(500)
                            .map(|(_, s)| s.as_str())
                            .collect::<Vec<_>>();
                        hits.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from(format!(
                            "[{}]",
                            items.join(",")
                        )))))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(s), svc)
                    .await;
            });
        }
    });
    (url, hits)
}

#[tokio::test]
async fn r07_audit_sealed_days_unavailable_cap_and_pagination() {
    let d = tempdir().unwrap();
    let (_r, m, p) = dataset(d.path());
    let start = T - HOUR_MS;
    p.commit_market_backfill_shard(archive(start, T)).unwrap();
    p.commit_market_backfill_shard(archive(T, T + 2 * HOUR_MS))
        .unwrap();
    p.commit_funding_shard(ID, 5, T, format!("[{}]", rate(T)).as_bytes())
        .unwrap();
    p.seal_completed_days("2024-01-01", &BTreeSet::new())
        .unwrap();
    let (url, hits) =
        info_server(vec![(start, rate(start)), (T + HOUR_MS, rate(T + HOUR_MS))]).await;
    let mut poll = FundingPoller::new(
        InfoHttpClient::new().unwrap(),
        url,
        600,
        p.clone(),
        m.clone(),
        BTreeMap::from([("BTC".into(), 5)]),
    );
    let (_sd, mut rx) = watch::channel(false);
    poll.audit_and_backfill_missing(T + HOUR_MS + 30_000, &mut rx)
        .await
        .unwrap();
    let idx = p.snapshot_daily_indexes();
    assert!(idx[0].sealed);
    assert_eq!(idx[0].revision, 3);
    assert_eq!(idx[0].shards[1].origin, ShardOrigin::Backfill);
    assert_eq!(p.funding_inventory(ID, true).unwrap().1.len(), 3);
    assert_eq!(hits.load(Ordering::Acquire), 1);
    // The only old hole is T+2h. Current and previous settled hours are already present.
    for i in [3, 4] {
        let h = T + i * HOUR_MS;
        p.commit_funding_shard(ID, 5, h, format!("[{}]", rate(h)).as_bytes())
            .unwrap();
    }
    for _ in 0..5 {
        poll.audit_and_backfill_missing(T + 4 * HOUR_MS + 30_000, &mut rx)
            .await
            .unwrap();
    }
    assert_eq!(hits.load(Ordering::Acquire), 4);
    let rows = (0..501)
        .map(|n| {
            let h = T + n * HOUR_MS;
            (h, rate(h))
        })
        .collect();
    let (url, hits) = info_server(rows).await;
    let prov = HyperliquidFundingBackfillProvider {
        url,
        http: InfoHttpClient::new().unwrap(),
        limiter: TokenBucket::per_minute(600),
    };
    let result = prov
        .execute(
            BackfillRequest {
                coin: "BTC",
                sz_decimals: 5,
                hours: BTreeSet::from([T + 2 * HOUR_MS, T + 502 * HOUR_MS]),
            },
            &p,
            &mut rx,
        )
        .await
        .unwrap();
    assert_eq!(result.backfilled_shards, 1);
    assert_eq!(result.unavailable_windows, 1);
    assert!(!d.path().join("data/settlement_oracle").exists());
    // Force both pages with 501 matching hours, only publishing the selected endpoints.
    let other = tempdir().unwrap();
    let (_r, _, publisher) = dataset(other.path());
    let result = prov
        .execute(
            BackfillRequest {
                coin: "BTC",
                sz_decimals: 5,
                hours: BTreeSet::from([T, T + 500 * HOUR_MS]),
            },
            &publisher,
            &mut rx,
        )
        .await
        .unwrap();
    assert_eq!(hits.load(Ordering::Acquire), 3);
    assert_eq!(result.backfilled_shards, 2);
    for h in [T, T + 500 * HOUR_MS] {
        assert_eq!(
            fs::read_to_string(other.path().join(format!("data/funding/{ID}/{h}.json"))).unwrap(),
            format!("[{}]", rate(h))
        );
    }
    check_dataset(other.path(), true).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r08_manual_backfill_lock_noop_and_dry_run() {
    let d = tempdir().unwrap();
    let (r, _, p) = dataset(d.path());
    p.commit_market_backfill_shard(archive(T, T + 1000))
        .unwrap();
    let (url, hits) = info_server(vec![(T, rate(T))]).await;
    let run = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_velo-collector"))
            .args(["backfill", "--out"])
            .arg(d.path())
            .args(["--info-url", &url, "--to", "2024-01-01T00:59:00Z", "--json"])
            .args(extra)
            .output()
            .unwrap()
    };
    assert!(!run(&[]).status.success());
    assert!(!run(&["--dry-run"]).status.success());
    drop(r);
    let old = fs::read(d.path().join("manifest.json")).unwrap();
    let result = run(&["--dry-run"]);
    assert!(result.status.success(), "{result:?}");
    assert_eq!(old, fs::read(d.path().join("manifest.json")).unwrap());
    assert_eq!(hits.load(Ordering::Acquire), 0);
    let result = run(&["--stream", "funding"]);
    assert!(result.status.success(), "{result:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout).unwrap()["backfilled_shards"],
        1
    );
    let revised = fs::read(d.path().join("manifest.json")).unwrap();
    assert_ne!(old, revised);
    let again = run(&[]);
    assert_eq!(
        serde_json::from_slice::<Value>(&again.stdout).unwrap()["skipped_existing"],
        1
    );
    assert_eq!(revised, fs::read(d.path().join("manifest.json")).unwrap());
    assert_eq!(hits.load(Ordering::Acquire), 1);
    for source in ["l2", "trades"] {
        let result = run(&["--stream", source]);
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("BackfillProvider"));
    }
}

#[tokio::test]
async fn r09_http_versions_etag_cache_matrix() {
    let d = tempdir().unwrap();
    let (_r, m, p) = dataset(d.path());
    p.commit_market_backfill_shard(archive(T, T + 1000))
        .unwrap();
    let (_tx, sd) = watch::channel(false);
    let url = format!(
        "{}/v1/index/{ID}/2024-01-01.json",
        http(d.path(), &m, sd).await
    );
    assert_eq!(
        get(&format!("{url}?rev=1"), None).await.1[header::CACHE_CONTROL],
        "no-store"
    );
    p.seal_completed_days("2024-01-02", &BTreeSet::new())
        .unwrap();
    let (_, headers, _) = get(&url, None).await;
    assert_eq!(
        headers[header::CACHE_CONTROL],
        "public, max-age=60, stale-while-revalidate=300"
    );
    let tag = headers[header::ETAG].to_str().unwrap();
    assert_eq!(get(&url, Some(tag)).await.0, 304);
    let old = format!("{url}?rev=2");
    assert!(
        get(&old, None).await.1[header::CACHE_CONTROL]
            .to_str()
            .unwrap()
            .contains("immutable")
    );
    p.commit_funding_backfill_shard(ID, 5, T, format!("[{}]", rate(T)).as_bytes(), "fixture")
        .unwrap();
    let (code, headers, body) = get(&old, Some(tag)).await;
    assert_eq!(code, 200);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["revision"],
        3
    );
    let (_, headers, _) = get(&format!("{url}?rev=3"), None).await;
    assert_ne!(headers[header::ETAG], tag);
    assert!(
        headers[header::CACHE_CONTROL]
            .to_str()
            .unwrap()
            .contains("immutable")
    );
    for q in [
        "foo=1",
        "rev=abc",
        "rev=0",
        "rev=3&rev=3",
        "rev=-1",
        "rev=+3",
    ] {
        assert_eq!(get(&format!("{url}?{q}"), None).await.0, 400);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r11_midnight_repairs_are_day_local_in_either_order() {
    let halves = [(T - 10, T), (T, T + 10)];
    for order in [[0, 1], [1, 0]] {
        let dir = tempdir().unwrap();
        let (r, m, p) = dataset(dir.path());
        let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
        activate(&h, 0, 1).await;
        anchor(&h, 0, T - 11).await;
        fault(&h, 0).await;
        p.seal_completed_days("2024-01-01", &BTreeSet::new())
            .unwrap();
        activate(&h, 1, 1).await;
        anchor(&h, 1, T + 10).await;
        end(h, j).await;
        p.seal_completed_days("2024-01-02", &BTreeSet::new())
            .unwrap();
        assert_eq!(m.gaps_recorded.load(Ordering::Relaxed), 1);

        let (_tx, sd) = watch::channel(false);
        let url = format!("{}/v1", http(dir.path(), &m, sd).await);
        let out = tempdir().unwrap();
        let mut healed = [false; 2];
        for step in 0..=2 {
            if step > 0 {
                let i = order[step - 1];
                let (from, to) = halves[i];
                p.commit_market_backfill_shard(archive(from, to)).unwrap();
                healed[i] = true;
            }
            let days = p.snapshot_daily_indexes();
            assert_eq!(days.len(), 2);
            for (i, d) in days.iter().enumerate() {
                assert!(d.sealed);
                assert_eq!(d.revision, [3, 2][i] + u64::from(healed[i]));
                assert_eq!(d.gaps.len(), 1);
                let gap = &d.gaps[0];
                assert_eq!((gap.from, gap.to), halves[i]);
                assert_eq!(gap.reason, "ws_disconnect");
                assert_eq!(gap.status == GapStatus::HealedByBackfill, healed[i]);
                assert_eq!(gap.healed_revision, healed[i].then_some(d.revision));
            }
            let report = check_dataset(dir.path(), true).unwrap();
            let inst = &report.instruments[0];
            assert!(report.valid && inst.unreported_gaps.is_empty());
            assert_eq!(inst.healed_gaps, step);
            assert_eq!(
                inst.continuous_segments.len(),
                if step == 2 { 1 } else { 2 }
            );
            if let Some(velo) = std::env::var_os("VELO_TEST_CLI") {
                let pulled = Command::new(velo)
                    .env_remove("VELO_DATA_TOKEN")
                    .args([
                        "data",
                        "pull",
                        "--symbols",
                        "BTC",
                        "--source",
                        &url,
                        "--json",
                        "--out",
                    ])
                    .arg(out.path())
                    .output()
                    .unwrap();
                assert!(pulled.status.success(), "{pulled:?}");
                let json = cli_data(&pulled, "data.pull");
                assert_eq!(json["revised_days"], usize::from(step > 0));
                assert_eq!(json["downloaded_shards"], if step == 0 { 2 } else { 1 });
                assert_eq!(json["cached_shards"], [0, 2, 3][step]);
                assert_eq!(
                    json["instruments"][0]["continuous_segments"],
                    json!(inst.continuous_segments)
                );
                for (i, gap) in inst.gaps.iter().enumerate() {
                    let pulled_gap = &json["instruments"][0]["gaps"][i];
                    assert_eq!(pulled_gap["status"], json!(gap.status));
                    assert_eq!(pulled_gap["healed_revision"], json!(gap.healed_revision));
                }
            }
        }
    }
}

#[test]
fn r11_repair_localizes_legacy_gap_from_recovery_day() {
    let dir = tempdir().unwrap();
    let (mut r, m, _) = dataset(dir.path());
    let mut day = velo_collector::index::DailyIndex::new(ID.into(), "2024-01-01".into());
    day.sealed = true;
    day.gaps.push(GapEntry {
        from: T - 10,
        to: T + 10,
        reason: "ws_disconnect".into(),
        status: GapStatus::Open,
        healed_revision: None,
    });
    r.daily_indexes.insert((ID.into(), day.day.clone()), day);
    let p = Publisher::from_recovery(dir.path().into(), &r, m);
    p.commit_market_backfill_shard(archive(T - 10, T)).unwrap();
    let first = p.snapshot_daily_indexes();
    assert_eq!(first[0].gaps[0].healed_revision, Some(1));
    assert_eq!(first[1].revision, 2);
    assert_eq!(first[1].gaps[0].from, T);
    assert_eq!(first[1].gaps[0].status, GapStatus::Open);
    p.commit_market_backfill_shard(archive(T, T + 10)).unwrap();
    let report = check_dataset(dir.path(), true).unwrap();
    assert_eq!(report.instruments[0].healed_gaps, 2);
    assert_eq!(report.instruments[0].gaps[1].healed_revision, Some(3));
}

#[tokio::test]
async fn r11_archive_contract_and_split_gaps() {
    let d = tempdir().unwrap();
    let (r, m, p) = dataset(d.path());
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, T).await;
    end(h, j).await;
    let live = fs::read(d.path().join(&p.snapshot_daily_indexes()[0].shards[0].path)).unwrap();
    assert!(p.commit_market_backfill_shard(archive(T, T + 1)).is_err());
    assert_eq!(
        live,
        fs::read(d.path().join(&p.snapshot_daily_indexes()[0].shards[0].path)).unwrap()
    );
    assert!(
        p.commit_market_backfill_shard(archive(T - 1, T + 1))
            .is_err()
    );
    let mut bad = archive(T + 5, T + 10);
    bad.provider.clear();
    assert!(p.commit_market_backfill_shard(bad).is_err());
    let mut bad = archive(T + 5, T + 10);
    bad.rows = MarketRows::Books(vec![raw(T + 11)]);
    assert!(p.commit_market_backfill_shard(bad).is_err());
    p.record_gap(
        ID,
        GapEntry {
            from: T + 1,
            to: T + 20,
            reason: "outage".into(),
            status: GapStatus::Open,
            healed_revision: None,
        },
    )
    .unwrap();
    p.commit_market_backfill_shard(archive(T + 5, T + 10))
        .unwrap();
    let day = &p.snapshot_daily_indexes()[0];
    assert_eq!(day.gaps.len(), 3);
    assert_eq!(day.gaps[1].status, GapStatus::HealedByBackfill);
    assert_eq!(day.gaps[1].healed_revision, Some(3));
    assert_eq!(day.gaps[0].to, T + 5);
    assert_eq!(day.gaps[2].from, T + 10);
    p.commit_market_backfill_shard(archive(T + 1, T + 5))
        .unwrap();
    p.commit_market_backfill_shard(archive(T + 10, T + 20))
        .unwrap();
    let report = check_dataset(d.path(), true).unwrap();
    assert_eq!(report.instruments[0].healed_gaps, 3);
    assert_eq!(report.instruments[0].backfill_shards, 3);
    // Optional external native decoder, keeping the collector dependency graph standalone.
    if let Some(bin) = std::env::var_os("VELO_TEST_NATIVE_DECODER") {
        for s in &p.snapshot_daily_indexes()[0].shards {
            if s.origin == ShardOrigin::Backfill {
                assert!(
                    Command::new(&bin)
                        .arg(d.path().join(&s.path))
                        .status()
                        .unwrap()
                        .success()
                );
            }
        }
    }
}

fn cli_data(output: &std::process::Output, command: &str) -> Value {
    assert!(output.stderr.is_empty(), "{output:?}");
    let mut envelope: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(envelope["command"], command);
    assert_eq!(envelope["ok"], true);
    envelope["data"].take()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r10_real_pull_repair_replay_and_live_only() {
    let Ok(velo) = std::env::var("VELO_TEST_CLI") else {
        return;
    };
    let dir = tempdir().unwrap();
    let (r, m, p) = dataset(dir.path());
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, T).await;
    fault(&h, 0).await;
    activate(&h, 1, 1).await;
    anchor(&h, 1, T + 2000).await;
    end(h, j).await;
    let (_tx, sd) = watch::channel(false);
    let url = format!("{}/v1", http(dir.path(), &m, sd).await);
    let out = tempdir().unwrap();
    let pull = |args: &[&str]| {
        let result = Command::new(&velo)
            .env_remove("VELO_DATA_TOKEN")
            .args([
                "data",
                "pull",
                "--symbols",
                "BTC",
                "--source",
                &url,
                "--out",
            ])
            .arg(out.path())
            .arg("--json")
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        cli_data(&result, "data.pull")
    };
    let replay = || {
        let strategy =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/strategies/observe-btc");
        Command::new(&velo)
            .env("VELO_DATA_DIR", out.path().join(".bt"))
            .args(["strat", "bt", "run", "--data-dir"])
            .arg(out.path())
            .args([
                "--symbols",
                "BTC",
                "--verify-hash",
                "--funding",
                "disabled",
                "--strategy",
            ])
            .arg(strategy)
            .args(["--from", &T.to_string(), "--to", &(T + 2001).to_string()])
            .output()
            .unwrap()
    };
    assert_eq!(pull(&[])["downloaded_shards"], 2);
    assert!(out.path().join(".velo-pull-state.json").exists());
    assert!(
        out.path()
            .join(format!(".pull_cache/index/{ID}/2024-01-01.json"))
            .exists()
    );
    let run_bt = std::env::var_os("VELO_TEST_BT").is_some();
    if run_bt {
        let bad = replay();
        assert!(
            !bad.status.success() && String::from_utf8_lossy(&bad.stderr).contains("gap"),
            "{bad:?}"
        );
    }
    p.commit_funding_backfill_shard(
        ID,
        4,
        T,
        format!("[{}]", rate(T)).as_bytes(),
        "hyperliquid_info_funding_history",
    )
    .unwrap();
    p.commit_market_backfill_shard(archive(T + 1, T + 2000))
        .unwrap();
    p.seal_completed_days("2024-01-02", &BTreeSet::new())
        .unwrap();
    let revised = pull(&[]);
    assert_eq!(revised["revised_days"], 1);
    assert_eq!(revised["backfilled_shards"], 2);
    assert_eq!(revised["cached_shards"], 2);
    assert_eq!(revised["downloaded_shards"], 2);
    assert_eq!(
        revised["instruments"][0]["continuous_segments"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let catalog = || {
        serde_json::from_slice::<Value>(&fs::read(out.path().join("catalog.json")).unwrap())
            .unwrap()
    };
    let doc = catalog();
    assert!(!doc.to_string().contains("origin"));
    assert!(!doc.to_string().contains("revision"));
    assert_eq!(doc["instruments"][0]["shards"].as_array().unwrap().len(), 4);
    if run_bt {
        let ok = replay();
        assert!(ok.status.success(), "{ok:?}");
    }
    assert_eq!(pull(&["--live-only"])["downloaded_bytes"], 0);
    let live = catalog();
    let shards = live["instruments"][0]["shards"].as_array().unwrap();
    assert_eq!(shards.len(), 3);
    assert!(shards.iter().any(|s| s["source"] == "funding"));
    assert_eq!(pull(&[])["cached_shards"], 4);
    assert_eq!(doc, catalog());
}

#[tokio::test]
async fn r02_blocked_anchor_remains_observable_and_budget_interruptible() {
    let dir = tempdir().unwrap();
    let (mut recovery, metrics, p) = dataset(dir.path());
    recovery
        .last_market_to_by_instrument
        .insert(ID.into(), T + 60_000);
    let (h, j) = pipeline(&p, &metrics, &recovery, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, T).await;
    wait_until(|| metrics.frames_dropped_pre_anchor.load(Ordering::Relaxed) == 1).await;
    sleep(Duration::from_millis(15_050)).await;
    anchor(&h, 0, T + 15_050).await;
    end(h, j).await;
    let text = metrics.render_prometheus();
    assert!(text.contains("velo_collector_frames_dropped_pre_anchor_total 2"));
    assert!(text.contains("velo_collector_frames_written_total 0"));
    let bucket = TokenBucket::per_minute(1);
    let (tx, mut rx) = watch::channel(false);
    assert!(bucket.acquire_or_shutdown(1, &mut rx).await);
    let task = tokio::spawn(async move { bucket.acquire_or_shutdown(1, &mut rx).await });
    tokio::task::yield_now().await;
    tx.send(true).unwrap();
    assert!(
        !timeout(Duration::from_millis(300), task)
            .await
            .unwrap()
            .unwrap()
    );
}

#[tokio::test]
async fn r07_startup_and_reconnect_notification_debounced() {
    use velo_collector::{backfill::funding::settled, validate::now_utc_ms};
    let d = tempdir().unwrap();
    let (_r, m, p) = dataset(d.path());
    let current = settled(now_utc_ms());
    let start = current - 2 * HOUR_MS;
    p.commit_market_backfill_shard(archive(start, start + 500))
        .unwrap();
    let (url, hits) = info_server(vec![(current, rate(current))]).await;
    let poll = FundingPoller::new(
        InfoHttpClient::new().unwrap(),
        url,
        600,
        p.clone(),
        m.clone(),
        BTreeMap::from([("BTC".into(), 5)]),
    );
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(poll.run(rx));
    wait_until(|| m.funding_polls_ok.load(Ordering::Acquire) == 1).await;
    assert!(p.funding_inventory(ID, true).unwrap().1.contains(&current));
    m.funding_audit.notify_one();
    wait_until(|| hits.load(Ordering::Acquire) == 2).await;
    for _ in 0..4 {
        m.funding_audit.notify_one();
        tokio::task::yield_now().await;
    }
    sleep(Duration::from_millis(100)).await;
    assert_eq!(hits.load(Ordering::Acquire), 2);
    tx.send(true).unwrap();
    timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn r02_failure_keeps_staging_and_midnight_does_not_seal_an_open_writer() {
    let dir = tempdir().unwrap();
    let (r, m, p) = dataset(dir.path());
    p.commit_funding_shard(ID, 5, T, format!("[{}]", rate(T)).as_bytes())
        .unwrap();
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, T + 100).await;
    wait_until(|| m.frames_written.load(Ordering::Relaxed) == 1).await;
    assert_eq!(
        p.seal_completed_days("2024-01-02", &BTreeSet::new())
            .unwrap(),
        0
    );
    fs::write(
        dir.path().join("data/order_book_depths"),
        b"simulate unavailable output directory",
    )
    .unwrap();
    end(h, j).await;
    assert!(!m.disk_healthy.load(Ordering::Acquire));
    assert!(dir.path().join(".staging").is_dir());
    assert!(!dir.path().join(".clean_shutdown").exists());
    drop(r);
    assert!(open_and_recover(dir.path()).unwrap().had_unclean_exit);
}

#[tokio::test]
async fn r05_late_standby_after_promotion_never_regresses_waterline() {
    let dir = tempdir().unwrap();
    let (r, m, p) = dataset(dir.path());
    let (h, j) = pipeline(&p, &m, &r, &WsConfig::default());
    activate(&h, 0, 1).await;
    anchor(&h, 0, T).await;
    anchor(&h, 0, T + 500).await;
    activate(&h, 1, 1).await;
    anchor(&h, 1, T).await;
    fault(&h, 0).await;
    anchor(&h, 1, T + 250).await;
    anchor(&h, 1, T + 500).await;
    anchor(&h, 1, T + 1000).await;
    end(h, j).await;
    assert_eq!(m.frames_written.load(Ordering::Acquire), 3);
    assert_eq!(m.ws_failovers.load(Ordering::Acquire), 1);
    assert!(
        check_dataset(dir.path(), true).unwrap().instruments[0]
            .gaps
            .is_empty()
    );
}
