//! Offline end-to-end integration tests for `velo-collector` (AC-02 through AC-12).
//! All network tests bind strictly to `127.0.0.1:0` (CI loopback-only compliant).

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, StatusCode, body::Incoming, header, service::service_fn};
use hyper_util::{
    client::legacy::Client,
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use tempfile::tempdir;
use tokio::{net::TcpListener, sync::watch};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_collector::{
    check::check_dataset,
    config::{BookFeed, HttpConfig, WsConfig},
    index::{DailyIndex, Manifest, ShardSource, build_catalog_v1, sha256_bytes_hex},
    ingest::{funding::FundingPoller, http_client::InfoHttpClient, ws::spawn_ws_pool},
    metrics::Metrics,
    schema::{KEY_INSTRUMENT_ID, KEY_PRICE_PRECISION, KEY_SIZE_PRECISION, KEY_TYPE_NAME},
    serve::http::spawn_http_server,
    storage::{
        publish::Publisher,
        recovery::open_and_recover,
        writer::{
            CoinEvent, CoinPipelineConfig, ControlCmd, ingest_offline_jsonl, spawn_coin_pipeline,
        },
    },
    validate::{RawBook, RawLevel},
};

fn book_frame(coin: &str, time_ms: i64, bid: &str, ask: &str) -> String {
    serde_json::json!({
        "channel": "l2Book",
        "data": {
            "coin": coin,
            "time": time_ms,
            "levels": [
                [{"px": bid, "sz": "1.00000", "n": 1}],
                [{"px": ask, "sz": "1.00000", "n": 1}]
            ]
        }
    })
    .to_string()
}

fn trade_frame(coin: &str, time_ms: i64, tid: u64, side: &str, px: &str, sz: &str) -> String {
    serde_json::json!({
        "channel": "trades",
        "data": [{
            "coin": coin,
            "side": side,
            "time": time_ms,
            "tid": tid,
            "px": px,
            "sz": sz
        }]
    })
    .to_string()
}

#[test]
fn offline_fixture_emits_nautilus_native_parquet_and_minimal_index() {
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/fixtures/hyperliquid_btc.jsonl");
    let dir = tempdir().unwrap();
    ingest_offline_jsonl(&fixture, dir.path(), "BTC", 5).unwrap();

    // Minimal layout: no redundant collector_manifest.json, gaps.jsonl, or mark_funding.
    assert!(dir.path().join("manifest.json").is_file());
    assert!(!dir.path().join("collector_manifest.json").exists());
    assert!(!dir.path().join("gaps.jsonl").exists());

    let report = check_dataset(dir.path(), true).unwrap();
    assert!(report.valid);
    assert_eq!(report.instruments.len(), 1);
    assert_eq!(
        report.instruments[0].instrument_id,
        "BTC-USD-PERP.HYPERLIQUID"
    );
    assert_eq!(report.instruments[0].shards, 2);
    assert_eq!(report.instruments[0].continuous_segments.len(), 1);
    assert!(report.instruments[0].gaps.is_empty());

    let manifest: Manifest =
        serde_json::from_slice(&fs::read(dir.path().join("manifest.json")).unwrap()).unwrap();
    let day = &manifest.instruments[0].days[0].day;
    let daily: DailyIndex = serde_json::from_slice(
        &fs::read(
            dir.path()
                .join(format!("index/BTC-USD-PERP.HYPERLIQUID/{day}.json")),
        )
        .unwrap(),
    )
    .unwrap();

    let depth_shard = daily
        .shards
        .iter()
        .find(|s| s.source == ShardSource::L2Book)
        .unwrap();
    assert!(
        depth_shard
            .path
            .starts_with("data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/")
    );
    let depth_meta = ArrowReaderMetadata::load(
        &fs::File::open(dir.path().join(&depth_shard.path)).unwrap(),
        Default::default(),
    )
    .unwrap();
    let dsm = depth_meta.schema().metadata();
    assert_eq!(
        dsm.get(KEY_TYPE_NAME).map(String::as_str),
        Some("OrderBookDepth")
    );
    assert_eq!(
        dsm.get(KEY_INSTRUMENT_ID).map(String::as_str),
        Some("BTC-USD-PERP.HYPERLIQUID")
    );
    assert_eq!(dsm.get(KEY_PRICE_PRECISION).map(String::as_str), Some("1"));
    assert_eq!(dsm.get(KEY_SIZE_PRECISION).map(String::as_str), Some("5"));
    let dcols: Vec<&str> = depth_meta
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(
        dcols,
        [
            "bids",
            "asks",
            "flags",
            "sequence",
            "ts_event",
            "ts_init",
            "identifier"
        ]
    );

    let trade_shard = daily
        .shards
        .iter()
        .find(|s| s.source == ShardSource::Trades)
        .unwrap();
    assert!(
        trade_shard
            .path
            .starts_with("data/trades/BTC-USD-PERP.HYPERLIQUID/")
    );
    let trade_meta = ArrowReaderMetadata::load(
        &fs::File::open(dir.path().join(&trade_shard.path)).unwrap(),
        Default::default(),
    )
    .unwrap();
    let tcols: Vec<&str> = trade_meta
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(
        tcols,
        [
            "price",
            "size",
            "aggressor_side",
            "trade_id",
            "ts_event",
            "ts_init",
            "identifier"
        ]
    );

    let depth_path = depth_shard.path.clone();
    // Verify catalog v1 projection compiles cleanly.
    let cat = build_catalog_v1(&[daily]).unwrap();
    assert_eq!(cat.version, 1);
    assert_eq!(cat.instruments[0].specs[0].version, 1);

    // Tampering a single byte must fail `check_dataset(..., verify_hash=true)`.
    let mut tampered = fs::read(dir.path().join(&depth_path)).unwrap();
    tampered[0] ^= 0xff;
    fs::write(dir.path().join(&depth_path), tampered).unwrap();
    assert!(check_dataset(dir.path(), true).is_err());
}

#[tokio::test]
async fn mock_ws_ack_gating_rollover_and_disconnect_gap() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_srv = Arc::clone(&conn_count);

    let server = tokio::spawn(async move {
        // Session 1: pre-ACK frame (must be dropped), ACKs, rollover across 60s cut, then drop!
        let (stream, _) = listener.accept().await.unwrap();
        conn_count_srv.fetch_add(1, Ordering::SeqCst);
        let mut ws = accept_async(stream).await.unwrap();
        // Send data BEFORE acks — must be discarded by ACK gate!
        ws.send(Message::Text(
            book_frame("BTC", 1_704_083_200_000, "49990", "49991").into(),
        ))
        .await
        .unwrap();
        // Read 2 subscribe requests and ACK them.
        for _ in 0..2 {
            let msg = ws.next().await.unwrap().unwrap();
            let v: serde_json::Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let ack = serde_json::json!({
                "channel": "subscriptionResponse",
                "data": { "method": "subscribe", "subscription": v["subscription"] }
            });
            ws.send(Message::Text(ack.to_string().into()))
                .await
                .unwrap();
        }
        // Bucket 1: [1704083220000, 1704083280000)
        ws.send(Message::Text(
            book_frame("BTC", 1_704_083_220_000, "50000", "50001").into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            trade_frame("BTC", 1_704_083_220_050, 1001, "B", "50001", "0.10000").into(),
        ))
        .await
        .unwrap();
        // Duplicate consistent tid must be deduplicated cleanly.
        ws.send(Message::Text(
            trade_frame("BTC", 1_704_083_220_050, 1001, "B", "50001", "0.10000").into(),
        ))
        .await
        .unwrap();
        // Cross into Bucket 2: [1704083280000, 1704083340000)
        ws.send(Message::Text(
            book_frame("BTC", 1_704_083_280_000, "50010", "50011").into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            trade_frame("BTC", 1_704_083_280_100, 1002, "A", "50010", "0.20000").into(),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        // Abrupt disconnect mid-Bucket 2!
        let _ = ws.close(None).await;

        // Session 2: reconnect after disconnect, push fresh frames after explicit gap.
        let (stream2, _) = listener.accept().await.unwrap();
        conn_count_srv.fetch_add(1, Ordering::SeqCst);
        let mut ws2 = accept_async(stream2).await.unwrap();
        for _ in 0..2 {
            let msg = ws2.next().await.unwrap().unwrap();
            let v: serde_json::Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let ack = serde_json::json!({
                "channel": "subscriptionResponse",
                "data": { "method": "subscribe", "subscription": v["subscription"] }
            });
            ws2.send(Message::Text(ack.to_string().into()))
                .await
                .unwrap();
        }
        // Frame at 1704083295000 (> sealed_to = 1704083280101) creates explicit gap.
        ws2.send(Message::Text(
            book_frame("BTC", 1_704_083_295_000, "50020", "50021").into(),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
    });

    let dir = tempdir().unwrap();
    let recovery = open_and_recover(dir.path()).unwrap();
    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        dir.path().to_path_buf(),
        &recovery,
        Arc::clone(&metrics),
    ));
    let (handle, writer_task) = spawn_coin_pipeline(
        CoinPipelineConfig {
            ws: WsConfig {
                redundancy: velo_collector::config::WsRedundancy::Single,
                ..Default::default()
            },
            coin: "BTC".into(),
            sz_decimals: 5,
            rotate_ms: 60_000,
            rollover_grace_ms: 50,
            channel_capacity: 64,
            prior_last_to_ms: None,
            prior_gap_reason: None,
            include_empty_trades: true,
        },
        Arc::clone(&publisher),
        Arc::clone(&metrics),
    )
    .unwrap();

    let (sd_tx, sd_rx) = watch::channel(false);
    let mut handles = BTreeMap::new();
    handles.insert("BTC".into(), handle.clone());
    let ws_tasks = spawn_ws_pool(
        format!("ws://{addr}"),
        WsConfig {
            redundancy: velo_collector::config::WsRedundancy::Single,
            book_feed: BookFeed::Snapshot,
            max_connections: 1,
            rollover_grace_ms: 50,
            ..Default::default()
        },
        handles,
        Arc::clone(&metrics),
        sd_rx,
    );

    server.await.unwrap();
    let _ = sd_tx.send(true);
    for t in ws_tasks {
        let _ = t.await;
    }
    let _ = handle.ctrl_tx.send(ControlCmd::Shutdown).await;
    let _ = writer_task.await;

    assert_eq!(conn_count.load(Ordering::SeqCst), 2);
    let report = check_dataset(dir.path(), true).unwrap();
    let btc = &report.instruments[0];
    // Pre-ACK frame at 1704083200000 must NOT appear.
    assert_eq!(btc.from, 1_704_083_220_000);
    // Bucket 1 [..220000, ..280000) and Bucket 2 [..280000, ..280101) are seamless -> 1 segment,
    // followed by explicit gap [..280101, ..295000) and Session 2 segment [..295000, ..295001).
    assert_eq!(btc.continuous_segments.len(), 2);
    assert_eq!(btc.continuous_segments[0].from, 1_704_083_220_000);
    assert_eq!(btc.continuous_segments[0].to, 1_704_083_280_101);
    assert_eq!(btc.continuous_segments[1].from, 1_704_083_295_000);
    assert_eq!(btc.gaps.len(), 1);
    assert_eq!(btc.gaps[0].from, 1_704_083_280_101);
    assert_eq!(btc.gaps[0].to, 1_704_083_295_000);
    assert_eq!(btc.gaps[0].reason, "ws_disconnect");
}

#[tokio::test]
async fn ws_pong_timeout_and_validation_fault_seal_cleanly() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        // Conn 1: ACK, send valid book, then ignore ping -> triggers ws_pong_timeout.
        let (s1, _) = listener.accept().await.unwrap();
        let mut ws1 = accept_async(s1).await.unwrap();
        for _ in 0..2 {
            let msg = ws1.next().await.unwrap().unwrap();
            let v: serde_json::Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let ack = serde_json::json!({
                "channel": "subscriptionResponse",
                "data": { "method": "subscribe", "subscription": v["subscription"] }
            });
            ws1.send(Message::Text(ack.to_string().into()))
                .await
                .unwrap();
        }
        ws1.send(Message::Text(
            book_frame("BTC", 1_704_083_260_000, "50000", "50001").into(),
        ))
        .await
        .unwrap();
        // Keep ws1 open and wait for Conn 2 after client triggers pong timeout.
        let (s2, _) = listener.accept().await.unwrap();
        drop(ws1);
        let mut ws2 = accept_async(s2).await.unwrap();
        for _ in 0..2 {
            let msg = ws2.next().await.unwrap().unwrap();
            let v: serde_json::Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let ack = serde_json::json!({
                "channel": "subscriptionResponse",
                "data": { "method": "subscribe", "subscription": v["subscription"] }
            });
            ws2.send(Message::Text(ack.to_string().into()))
                .await
                .unwrap();
        }
        // Valid resume frame -> records ws_pong_timeout gap.
        ws2.send(Message::Text(
            book_frame("BTC", 1_704_083_265_000, "50005", "50006").into(),
        ))
        .await
        .unwrap();
        // Crossed book -> triggers validation_fault seal.
        ws2.send(Message::Text(
            book_frame("BTC", 1_704_083_266_000, "50010", "50010").into(),
        ))
        .await
        .unwrap();
        // Valid resume frame -> records validation_fault gap.
        ws2.send(Message::Text(
            book_frame("BTC", 1_704_083_270_000, "50012", "50013").into(),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
    });

    let dir = tempdir().unwrap();
    let recovery = open_and_recover(dir.path()).unwrap();
    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        dir.path().to_path_buf(),
        &recovery,
        Arc::clone(&metrics),
    ));
    let (handle, writer_task) = spawn_coin_pipeline(
        CoinPipelineConfig {
            ws: WsConfig {
                redundancy: velo_collector::config::WsRedundancy::Single,
                ..Default::default()
            },
            coin: "BTC".into(),
            sz_decimals: 5,
            rotate_ms: 3_600_000,
            rollover_grace_ms: 50,
            channel_capacity: 64,
            prior_last_to_ms: None,
            prior_gap_reason: None,
            include_empty_trades: false,
        },
        Arc::clone(&publisher),
        Arc::clone(&metrics),
    )
    .unwrap();

    let (sd_tx, sd_rx) = watch::channel(false);
    let mut handles = BTreeMap::new();
    handles.insert("BTC".into(), handle.clone());
    let ws_tasks = spawn_ws_pool(
        format!("ws://{addr}"),
        WsConfig {
            redundancy: velo_collector::config::WsRedundancy::Single,
            book_feed: BookFeed::Snapshot,
            max_connections: 1,
            ping_interval_secs: 1,
            pong_timeout_secs: 1,
            ..Default::default()
        },
        handles,
        Arc::clone(&metrics),
        sd_rx,
    );

    server.await.unwrap();
    let _ = sd_tx.send(true);
    for t in ws_tasks {
        let _ = t.await;
    }
    let _ = handle.ctrl_tx.send(ControlCmd::Shutdown).await;
    let _ = writer_task.await;

    let report = check_dataset(dir.path(), true).unwrap();
    let reasons: Vec<&str> = report.instruments[0]
        .gaps
        .iter()
        .map(|g| g.reason.as_str())
        .collect();
    assert_eq!(reasons, ["ws_pong_timeout", "validation_fault"]);
    assert_eq!(metrics.frames_rejected.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn backpressure_overflow_seals_without_silent_drop() {
    let dir = tempdir().unwrap();
    let recovery = open_and_recover(dir.path()).unwrap();
    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        dir.path().to_path_buf(),
        &recovery,
        Arc::clone(&metrics),
    ));
    let (handle, writer_task) = spawn_coin_pipeline(
        CoinPipelineConfig {
            ws: WsConfig {
                redundancy: velo_collector::config::WsRedundancy::Single,
                ..Default::default()
            },
            coin: "BTC".into(),
            sz_decimals: 5,
            rotate_ms: 3_600_000,
            rollover_grace_ms: 50,
            channel_capacity: 16,
            prior_last_to_ms: None,
            prior_gap_reason: None,
            include_empty_trades: false,
        },
        Arc::clone(&publisher),
        Arc::clone(&metrics),
    )
    .unwrap();

    handle
        .ctrl_tx
        .send(ControlCmd::LegActive {
            leg: 0,
            epoch: 1,
            force: Default::default(),
        })
        .await
        .unwrap();
    let mk_book = |t: i64| velo_collector::storage::writer::LegEvent {
        leg: 0,
        epoch: 1,
        received: tokio::time::Instant::now(),
        event: CoinEvent::Book(RawBook {
            coin: "BTC".into(),
            time: t,
            levels: vec![
                vec![RawLevel {
                    px: "50000".into(),
                    sz: "1.00000".into(),
                    n: 1,
                }],
                vec![RawLevel {
                    px: "50001".into(),
                    sz: "1.00000".into(),
                    n: 1,
                }],
            ],
        }),
    };

    handle.leg_data_tx[0]
        .send(mk_book(1_704_083_260_000))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while handle.leg_data_tx[0].capacity() < 16 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    // Simulate overflow control signal emitted when WS `try_send` hits `Full`.
    handle
        .ctrl_tx
        .send(ControlCmd::FaultSeal {
            reason: "backpressure_overflow".into(),
        })
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while metrics.shards_published.load(Ordering::Relaxed) < 1
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    handle.leg_data_tx[0]
        .send(mk_book(1_704_083_265_000))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while handle.leg_data_tx[0].capacity() < 16 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    handle.ctrl_tx.send(ControlCmd::Shutdown).await.unwrap();
    writer_task.await.unwrap();

    let report = check_dataset(dir.path(), true).unwrap();
    assert_eq!(report.instruments[0].gaps.len(), 1);
    assert_eq!(
        report.instruments[0].gaps[0].reason,
        "backpressure_overflow"
    );
    assert_eq!(report.instruments[0].continuous_segments.len(), 2);
}

#[tokio::test]
async fn funding_poller_and_http_v1_server_range_etag_auth_and_rate_limit() {
    let dir = tempdir().unwrap();
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/fixtures/hyperliquid_btc.jsonl");
    ingest_offline_jsonl(&fixture, dir.path(), "BTC", 5).unwrap();

    // 1) Mock `/info` server for official fundingHistory.
    let info_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info_addr = info_listener.local_addr().unwrap();
    let funding_payload =
        br#"[{"coin":"BTC","time":1704081600006,"fundingRate":"0.0001","premium":"0"}]"#;
    let info_srv = tokio::spawn(async move {
        let (stream, _) = info_listener.accept().await.unwrap();
        let io = TokioIo::new(stream);
        let svc = service_fn(move |_req: Request<Incoming>| async move {
            Ok::<_, hyper::Error>(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from_static(funding_payload)))
                    .unwrap(),
            )
        });
        let _ = auto::Builder::new(TokioExecutor::new())
            .serve_connection(io, svc)
            .await;
    });

    let recovery = open_and_recover(dir.path()).unwrap();
    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        dir.path().to_path_buf(),
        &recovery,
        Arc::clone(&metrics),
    ));
    let poller = FundingPoller::new(
        InfoHttpClient::new().unwrap(),
        format!("http://{info_addr}/info"),
        400,
        Arc::clone(&publisher),
        Arc::clone(&metrics),
        BTreeMap::from([("BTC".into(), 5)]),
    );
    assert!(
        poller
            .poll_one_coin("BTC", 5, 1_704_081_600_000)
            .await
            .unwrap()
    );
    drop(poller);
    info_srv.abort();

    // Close the real-time window.
    assert_eq!(
        publisher
            .seal_completed_days("2024-01-02", &BTreeSet::new())
            .unwrap(),
        1
    );
    let report = check_dataset(dir.path(), true).unwrap();
    assert_eq!(report.instruments[0].shards, 3); // l2 + trades + funding

    // 2) Start read-only HTTP v1 server with Bearer auth + tight per-IP RPS.
    let (sd_tx, sd_rx) = watch::channel(false);
    let http_cfg = HttpConfig {
        listen: Some("127.0.0.1:0".parse::<SocketAddr>().unwrap()),
        max_connections: 64,
        max_concurrent_downloads: 32,
        per_ip_max_conns: 16,
        per_ip_rps: 20,
        trust_loopback_forwarded_ip: true,
        expose_metrics: true,
    };
    let bound = spawn_http_server(
        dir.path().to_path_buf(),
        http_cfg,
        Some("secret-token".into()),
        Arc::clone(&metrics),
        sd_rx,
    )
    .await
    .unwrap();
    let base = format!("http://{}", bound.local_addr);
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    // /healthz works without auth.
    let health = client
        .request(
            Request::get(format!("{base}/healthz"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    // /v1/manifest.json rejects missing auth.
    let unauth = client
        .request(
            Request::get(format!("{base}/v1/manifest.json"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // /v1/manifest.json succeeds with Bearer token and returns ETag -> 304 on repeat.
    let ok_manifest = client
        .request(
            Request::get(format!("{base}/v1/manifest.json"))
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_manifest.status(), StatusCode::OK);
    let etag = ok_manifest
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let not_mod = client
        .request(
            Request::get(format!("{base}/v1/manifest.json"))
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .header(header::IF_NONE_MATCH, &etag)
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);

    // Bare sealed index remains revalidatable.
    let idx_resp = client
        .request(
            Request::get(format!(
                "{base}/v1/index/BTC-USD-PERP.HYPERLIQUID/2024-01-01.json"
            ))
            .header(header::AUTHORIZATION, "Bearer secret-token")
            .body(Full::new(Bytes::new()))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(idx_resp.status(), StatusCode::OK);
    assert!(
        idx_resp
            .headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("max-age=60")
    );
    let idx_bytes = idx_resp.into_body().collect().await.unwrap().to_bytes();
    let daily: DailyIndex = serde_json::from_slice(&idx_bytes).unwrap();
    let l2 = daily
        .shards
        .iter()
        .find(|s| s.source == ShardSource::L2Book)
        .unwrap();

    // Range resume (206 Partial Content) reassembles exact SHA-256.
    let part1 = client
        .request(
            Request::get(format!("{base}/v1/{}", l2.path))
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .header(header::RANGE, "bytes=0-127")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(part1.status(), StatusCode::PARTIAL_CONTENT);
    assert!(
        part1
            .headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("immutable")
    );
    let b1 = part1.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(b1.len(), 128);

    let part2 = client
        .request(
            Request::get(format!("{base}/v1/{}", l2.path))
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .header(header::RANGE, "bytes=128-")
                .header(header::IF_RANGE, format!("\"{}\"", l2.sha256))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(part2.status(), StatusCode::PARTIAL_CONTENT);
    let b2 = part2.into_body().collect().await.unwrap().to_bytes();
    let mut joined = Vec::with_capacity(b1.len() + b2.len());
    joined.extend_from_slice(&b1);
    joined.extend_from_slice(&b2);
    assert_eq!(sha256_bytes_hex(&joined), l2.sha256);

    // Path traversal must be rejected.
    let traversal = client
        .request(
            Request::get(format!(
                "{base}/v1/data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/..%2F..%2Fmanifest.json"
            ))
            .header(header::AUTHORIZATION, "Bearer secret-token")
            .body(Full::new(Bytes::new()))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(traversal.status(), StatusCode::BAD_REQUEST);

    // Burst exceeds per-IP RPS -> returns 429 with Retry-After.
    let mut saw_429 = false;
    for _ in 0..40 {
        let r = client
            .request(
                Request::get(format!("{base}/v1/manifest.json"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        if r.status() == StatusCode::TOO_MANY_REQUESTS {
            assert!(r.headers().contains_key(header::RETRY_AFTER));
            saw_429 = true;
            break;
        }
    }
    assert!(saw_429, "expected per-IP rate limiter to return 429");

    // Verify /metrics renders Prometheus counters.
    let prom = client
        .request(
            Request::get(format!("{base}/metrics"))
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prom.status(), StatusCode::OK);
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("velo_collector_http_rate_limited_total"));

    let _ = sd_tx.send(true);
    let _ = bound.task.await;
}

#[tokio::test]
async fn loopback_proxy_isolates_client_limits() {
    check_loopback_limits(true).await;
}

#[tokio::test]
async fn direct_loopback_clients_share_limits_when_forwarding_is_disabled() {
    check_loopback_limits(false).await;
}

async fn check_loopback_limits(trust_loopback_forwarded_ip: bool) {
    const A: &str = "198.51.100.1";
    const B: &str = "198.51.100.2";
    const C: &str = "2001:db8::1";
    const SHARD: &str = "data/funding/BTC-USD-PERP.HYPERLIQUID/part.json";
    const MANIFEST: &str = "manifest.json";

    let dir = tempdir().unwrap();
    fs::create_dir_all(dir.path().join(SHARD).parent().unwrap()).unwrap();
    fs::write(dir.path().join(SHARD), b"[]").unwrap();
    fs::write(dir.path().join(MANIFEST), b"{}").unwrap();
    let (tx, rx) = watch::channel(false);
    let bound = spawn_http_server(
        dir.path().to_owned(),
        HttpConfig {
            listen: Some("127.0.0.1:0".parse().unwrap()),
            per_ip_max_conns: 1,
            per_ip_rps: 2,
            trust_loopback_forwarded_ip,
            ..Default::default()
        },
        None,
        Arc::new(Metrics::new()),
        rx,
    )
    .await
    .unwrap();
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let get = async |ip: &str, path: &str, expected: StatusCode| {
        let request = Request::get(format!("http://{}/v1/{path}", bound.local_addr))
            .header("X-Real-IP", ip)
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), expected, "{ip} {path}");
        if expected == StatusCode::TOO_MANY_REQUESTS {
            assert_eq!(response.headers()[header::RETRY_AFTER], "1");
        }
        let body = response.into_body().collect().await.unwrap().to_bytes();
        if expected == StatusCode::OK {
            assert_eq!(body, if path == SHARD { "[]" } else { "{}" });
        }
    };
    let pull = async |ip: &str| {
        get(ip, SHARD, StatusCode::OK).await;
        // With a one-connection limit this also checks that the stream released its own IP.
        get(ip, MANIFEST, StatusCode::OK).await;
    };

    pull(A).await;
    if trust_loopback_forwarded_ip {
        tokio::join!(
            get(A, MANIFEST, StatusCode::TOO_MANY_REQUESTS),
            pull(B),
            pull(C)
        );
    } else {
        tokio::join!(
            get(B, MANIFEST, StatusCode::TOO_MANY_REQUESTS),
            get(C, SHARD, StatusCode::TOO_MANY_REQUESTS)
        );
    }

    tx.send(true).unwrap();
    bound.task.await.unwrap();
}

#[tokio::test]
async fn cross_binary_velo_cli_pulls_real_nautilus_shards_from_collector_http() {
    let Ok(velo_bin) = std::env::var("VELO_TEST_CLI") else {
        return; // Enabled when testing against built `velo` binary.
    };
    let dir = tempdir().unwrap();
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/fixtures/hyperliquid_btc.jsonl");
    ingest_offline_jsonl(&fixture, dir.path(), "BTC", 5).unwrap();

    let metrics = Arc::new(Metrics::new());
    let (sd_tx, sd_rx) = watch::channel(false);
    let bound = spawn_http_server(
        dir.path().to_path_buf(),
        HttpConfig {
            listen: Some("127.0.0.1:0".parse::<SocketAddr>().unwrap()),
            ..Default::default()
        },
        None,
        Arc::clone(&metrics),
        sd_rx,
    )
    .await
    .unwrap();

    let source = format!("http://{}/v1", bound.local_addr);
    let pulled = tempdir().unwrap();
    let pulled_path = pulled.path().to_path_buf();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new(&velo_bin)
            .args([
                "data",
                "pull",
                "--source",
                &source,
                "--symbols",
                "BTC",
                "--out",
                pulled_path.to_str().unwrap(),
                "--json",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "velo data pull failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(out.stderr.is_empty());
    assert_eq!(report["command"], "data.pull");
    assert_eq!(report["ok"], true);
    assert_eq!(report["data"]["downloaded_shards"], 2);
    assert!(pulled.path().join("catalog.json").is_file());

    // Optionally persist pulled dir path if caller wants downstream `velo-backtest` to load it.
    if let Ok(export_dir) = std::env::var("VELO_TEST_EXPORT_PULLED_DIR") {
        let dst = Path::new(&export_dir);
        let _ = fs::remove_dir_all(dst);
        copy_dir_recursive(pulled.path(), dst).unwrap();
    }

    let _ = sd_tx.send(true);
    let _ = bound.task.await;
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_recursive(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn mock_ws_compact_l2_default_reconstructs_and_resyncs_on_corrupt_update() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use flate2::{Compression, write::DeflateEncoder};
    use std::io::Write;

    let encode_c = |json_str: &str| -> String {
        let mut enc = DeflateEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(json_str.as_bytes()).unwrap();
        let b64 = STANDARD.encode(enc.finish().unwrap());
        serde_json::json!({"channel": "l2", "data": {"c": b64}}).to_string()
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        // Conn 1: send snapshot `s` between l2 ACK and trades ACK, then compressed update `c`,
        // then corrupt out-of-bounds removal index to force `ws_l2_resync`.
        let (s1, _) = listener.accept().await.unwrap();
        let mut ws1 = accept_async(s1).await.unwrap();
        let mut subs = Vec::new();
        for _ in 0..2 {
            let msg = ws1.next().await.unwrap().unwrap();
            let v: serde_json::Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            subs.push(v["subscription"].clone());
        }
        assert_eq!(subs[0]["type"], "l2");
        assert_eq!(subs[0]["c"], "BTC");
        // ACK l2 first, then immediately send snapshot `s` BEFORE trades ACK!
        ws1.send(Message::Text(
            serde_json::json!({
                "channel": "subscriptionResponse",
                "data": { "method": "subscribe", "subscription": subs[0] }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let snap1 = serde_json::json!({
            "channel": "l2",
            "data": {
                "s": {
                    "coin": "BTC",
                    "time": 1_704_083_260_000_i64,
                    "levels": [
                        [{"px": "50000", "sz": "1.00000", "n": 2}, {"px": "49999", "sz": "2.00000", "n": 1}],
                        [{"px": "50001", "sz": "1.50000", "n": 2}, {"px": "50002", "sz": "2.50000", "n": 1}]
                    ]
                }
            }
        });
        ws1.send(Message::Text(snap1.to_string().into()))
            .await
            .unwrap();
        // Now ACK trades so stream becomes active.
        ws1.send(Message::Text(
            serde_json::json!({
                "channel": "subscriptionResponse",
                "data": { "method": "subscribe", "subscription": subs[1] }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        // Compressed update `c` at +500ms updates best bid size & price using pre-ACK baseline!
        let upd1 = encode_c(
            r#"{"c":"BTC","t":1704083260500,"r":[[0],[]],"l":[[{"p":"50000","s":"3.00000"}],[]]}"#,
        );
        ws1.send(Message::Text(upd1.into())).await.unwrap();
        // Corrupt update with out-of-bounds removal index -> forces ws_l2_resync gap + reconnect!
        let bad_upd = encode_c(r#"{"c":"BTC","t":1704083261000,"r":[[99],[]],"l":[[],[]]}"#);
        ws1.send(Message::Text(bad_upd.into())).await.unwrap();

        // Conn 2: fresh snapshot after resync at 1704083265000.
        let (s2, _) = listener.accept().await.unwrap();
        drop(ws1);
        let mut ws2 = accept_async(s2).await.unwrap();
        for _ in 0..2 {
            let msg = ws2.next().await.unwrap().unwrap();
            let v: serde_json::Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws2.send(Message::Text(
                serde_json::json!({
                    "channel": "subscriptionResponse",
                    "data": { "method": "subscribe", "subscription": v["subscription"] }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        }
        let snap2 = serde_json::json!({
            "channel": "l2",
            "data": {
                "s": {
                    "coin": "BTC",
                    "time": 1_704_083_265_000_i64,
                    "levels": [
                        [{"px": "50010", "sz": "1.00000", "n": 1}],
                        [{"px": "50011", "sz": "1.00000", "n": 1}]
                    ]
                }
            }
        });
        ws2.send(Message::Text(snap2.to_string().into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let dir = tempdir().unwrap();
    let recovery = open_and_recover(dir.path()).unwrap();
    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        dir.path().to_path_buf(),
        &recovery,
        Arc::clone(&metrics),
    ));
    let (handle, writer_task) = spawn_coin_pipeline(
        CoinPipelineConfig {
            ws: WsConfig {
                redundancy: velo_collector::config::WsRedundancy::Single,
                ..Default::default()
            },
            coin: "BTC".into(),
            sz_decimals: 5,
            rotate_ms: 3_600_000,
            rollover_grace_ms: 50,
            channel_capacity: 64,
            prior_last_to_ms: None,
            prior_gap_reason: None,
            include_empty_trades: false,
        },
        Arc::clone(&publisher),
        Arc::clone(&metrics),
    )
    .unwrap();

    let (sd_tx, sd_rx) = watch::channel(false);
    let mut handles = BTreeMap::new();
    handles.insert("BTC".into(), handle.clone());
    // Default `WsConfig::default()` uses `BookFeed::Compact` (`l2`).
    let ws_tasks = spawn_ws_pool(
        format!("ws://{addr}"),
        WsConfig {
            redundancy: velo_collector::config::WsRedundancy::Single,
            max_connections: 1,
            ..Default::default()
        },
        handles,
        Arc::clone(&metrics),
        sd_rx,
    );

    server.await.unwrap();
    let _ = sd_tx.send(true);
    for t in ws_tasks {
        let _ = t.await;
    }
    let _ = handle.ctrl_tx.send(ControlCmd::Shutdown).await;
    let _ = writer_task.await;

    let report = check_dataset(dir.path(), true).unwrap();
    let btc = &report.instruments[0];
    // Pre-ACK snapshot at 1704083260000 was synced in memory only; persisted data starts at +500ms!
    assert_eq!(btc.from, 1_704_083_260_500);
    assert_eq!(btc.continuous_segments.len(), 2);
    assert_eq!(btc.gaps.len(), 1);
    assert_eq!(btc.gaps[0].reason, "ws_l2_resync");
}
