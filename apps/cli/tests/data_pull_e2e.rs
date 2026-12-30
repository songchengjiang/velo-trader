//! End-to-end tests for `velo data ls` and `velo data pull` against a loopback HTTP v1 server.

use std::{
    fs,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use http_body_util::Full;
use hyper::{Request, Response, StatusCode, body::Incoming, header, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use tokio::net::TcpListener;

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[tokio::test]
async fn velo_data_ls_pull_incremental_resume_and_tamper_defense() {
    let l2_bytes = b"PAR1-fake-l2-nautilus-depth-payload-0123456789abcdef".to_vec();
    let tr_bytes = b"PAR1-fake-trades-nautilus-tick-payload-abcdef0123456".to_vec();
    let l2_sha = sha256_hex(&l2_bytes);
    let tr_sha = sha256_hex(&tr_bytes);
    let l2_rel = "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/2024-01-01T04-27-40-000000000Z_2024-01-01T04-27-40-200000000Z.parquet";
    let tr_rel = "data/trades/BTC-USD-PERP.HYPERLIQUID/2024-01-01T04-27-40-050000000Z_2024-01-01T04-27-40-050000000Z.parquet";

    let daily_json = serde_json::to_vec(&json!({
        "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
        "day": "2024-01-01",
        "sealed": true,
        "specs": [{"from": 1704083260000_u64, "to": 1704083260201_u64, "szDecimals": 5}],
        "shards": [
            {"source": "l2_book", "from": 1704083260000_u64, "to": 1704083260201_u64, "path": l2_rel, "sha256": l2_sha},
            {"source": "trades", "from": 1704083260000_u64, "to": 1704083260201_u64, "path": tr_rel, "sha256": tr_sha}
        ],
        "gaps": []
    }))
    .unwrap();
    let daily_sha = sha256_hex(&daily_json);
    let manifest_json = serde_json::to_vec(&json!({
        "version": 1,
        "instruments": [{
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "sz_decimals": 5,
            "from": 1704083260000_u64,
            "to": 1704083260201_u64,
            "days": [{"day": "2024-01-01", "sealed": true, "sha256": daily_sha}]
        }]
    }))
    .unwrap();

    let index_hits = Arc::new(AtomicUsize::new(0));
    let refresh_hits = Arc::new(AtomicUsize::new(0));
    let indexes = index_hits.clone();
    let refreshes = refresh_hits.clone();
    let tamper_mode = Arc::new(AtomicUsize::new(0));
    let range_hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let tamper_srv = Arc::clone(&tamper_mode);
    let range_srv = Arc::clone(&range_hits);
    let l2_srv = l2_bytes.clone();
    let tr_srv = tr_bytes.clone();
    let manifest_srv = manifest_json.clone();
    let daily_srv = daily_json.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let indexes = indexes.clone();
            let refreshes = refreshes.clone();
            let tamper = Arc::clone(&tamper_srv);
            let rhits = Arc::clone(&range_srv);
            let l2 = l2_srv.clone();
            let tr = tr_srv.clone();
            let man = manifest_srv.clone();
            let day = daily_srv.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let indexes = indexes.clone();
                    let refreshes = refreshes.clone();
                    let tamper = Arc::clone(&tamper);
                    let rhits = Arc::clone(&rhits);
                    let l2 = l2.clone();
                    let tr = tr.clone();
                    let man = man.clone();
                    let day = day.clone();
                    async move {
                        let path = req.uri().path();
                        let range = req
                            .headers()
                            .get(header::RANGE)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        let refresh = req
                            .headers()
                            .get(header::CACHE_CONTROL)
                            .is_some_and(|v| v == "no-cache");
                        let resp = if path == "/v1/manifest.json" {
                            if refresh {
                                refreshes.fetch_add(1, Ordering::SeqCst);
                            }
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(man)))
                                .unwrap()
                        } else if path == "/v1/index/BTC-USD-PERP.HYPERLIQUID/2024-01-01.json" {
                            assert_eq!(req.uri().query(), Some("rev=1"));
                            indexes.fetch_add(1, Ordering::SeqCst);
                            let mut day = day;
                            if tamper.load(Ordering::SeqCst) == 2 {
                                day.push(b' ');
                            }
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(day)))
                                .unwrap()
                        } else if path.ends_with(".parquet") {
                            let mut payload = if path.contains("order_book_depths") {
                                l2
                            } else {
                                tr
                            };
                            if tamper.load(Ordering::SeqCst) == 1 {
                                payload[0] ^= 0xff;
                            }
                            if let Some(r) = range
                                && let Some(start_str) =
                                    r.strip_prefix("bytes=").and_then(|s| s.strip_suffix('-'))
                                && let Ok(start) = start_str.parse::<usize>()
                                && start < payload.len()
                            {
                                rhits.fetch_add(1, Ordering::SeqCst);
                                let slice = payload[start..].to_vec();
                                Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .body(Full::new(Bytes::from(slice)))
                                    .unwrap()
                            } else {
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(payload)))
                                    .unwrap()
                            }
                        } else {
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .unwrap()
                        };
                        Ok::<_, hyper::Error>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    let velo = env!("CARGO_BIN_EXE_velo");
    let source = format!("http://{addr}/v1");

    // 1) `velo data ls --json`
    let ls_out = tokio::task::spawn_blocking({
        let source = source.clone();
        move || {
            Command::new(velo)
                .args(["--json", "data", "ls", "--source", &source])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        ls_out.status.success(),
        "ls failed: {}",
        String::from_utf8_lossy(&ls_out.stderr)
    );
    let ls_json: serde_json::Value = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert!(ls_out.stderr.is_empty());
    assert_eq!(ls_json["command"], "data.ls");
    assert_eq!(ls_json["ok"], true);
    let ls_json = &ls_json["data"];
    assert_eq!(
        ls_json["instruments"][0]["instrument_id"],
        "BTC-USD-PERP.HYPERLIQUID"
    );

    // 2) Pre-seed a half-downloaded `.part` file to verify HTTP 206 `Range` resume!
    let out_dir = tempdir().unwrap();
    let part_dir = out_dir.path().join(".pull_tmp");
    fs::create_dir_all(&part_dir).unwrap();
    fs::write(part_dir.join(format!("{l2_sha}.part")), &l2_bytes[..16]).unwrap();

    let pull1 = tokio::task::spawn_blocking({
        let source = source.clone();
        let out = out_dir.path().to_path_buf();
        move || {
            Command::new(velo)
                .args([
                    "data",
                    "pull",
                    "--source",
                    &source,
                    "--symbols",
                    "BTC",
                    "--out",
                    out.to_str().unwrap(),
                    "--json",
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        pull1.status.success(),
        "pull1 failed: {}",
        String::from_utf8_lossy(&pull1.stderr)
    );
    let rep1: serde_json::Value = serde_json::from_slice(&pull1.stdout).unwrap();
    assert!(pull1.stderr.is_empty());
    assert_eq!(rep1["command"], "data.pull");
    assert_eq!(rep1["ok"], true);
    let rep1 = &rep1["data"];
    assert_eq!(rep1["downloaded_shards"], 2);
    assert_eq!(rep1["cached_shards"], 0);
    assert_eq!(
        range_hits.load(Ordering::SeqCst),
        1,
        "expected Range resume hit"
    );
    assert_eq!(fs::read(out_dir.path().join(l2_rel)).unwrap(), l2_bytes);
    assert_eq!(fs::read(out_dir.path().join(tr_rel)).unwrap(), tr_bytes);

    let cat: serde_json::Value =
        serde_json::from_slice(&fs::read(out_dir.path().join("catalog.json")).unwrap()).unwrap();
    assert_eq!(cat["version"], 1);
    assert_eq!(
        cat["instruments"][0]["instrument_id"],
        "BTC-USD-PERP.HYPERLIQUID"
    );
    assert_eq!(cat["instruments"][0]["specs"][0]["version"], 1);
    assert_eq!(cat["instruments"][0]["shards"].as_array().unwrap().len(), 2);

    // 3) Second `velo data pull` into same directory hits SHA-256 cache (0 re-downloads).
    let pull2 = tokio::task::spawn_blocking({
        let source = source.clone();
        let out = out_dir.path().to_path_buf();
        move || {
            Command::new(velo)
                .args([
                    "data",
                    "pull",
                    "--source",
                    &source,
                    "--symbols",
                    "BTC",
                    "--out",
                    out.to_str().unwrap(),
                    "--json",
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(pull2.status.success());
    let rep2: serde_json::Value = serde_json::from_slice(&pull2.stdout).unwrap();
    assert!(pull2.stderr.is_empty());
    assert_eq!(rep2["command"], "data.pull");
    assert_eq!(rep2["ok"], true);
    let rep2 = &rep2["data"];
    assert_eq!(rep2["downloaded_shards"], 0);
    assert_eq!(rep2["cached_shards"], 2);

    assert_eq!(
        index_hits.load(Ordering::SeqCst),
        1,
        "unchanged sealed day must not request index"
    );
    let pull = || {
        let source = source.clone();
        let out = out_dir.path().to_path_buf();
        tokio::task::spawn_blocking(move || {
            Command::new(velo)
                .args([
                    "data",
                    "pull",
                    "--source",
                    &source,
                    "--symbols",
                    "BTC",
                    "--out",
                ])
                .arg(out)
                .output()
                .unwrap()
        })
    };
    let state_path = out_dir.path().join(".velo-pull-state.json");
    let cat_path = out_dir.path().join("catalog.json");
    let original = fs::read(&cat_path).unwrap();
    let state = fs::read(&state_path).unwrap();
    let mut newer: serde_json::Value = serde_json::from_slice(&state).unwrap();
    newer["sources"][&source]["BTC-USD-PERP.HYPERLIQUID/2024-01-01"]["revision"] = json!(2);
    fs::write(&state_path, serde_json::to_vec(&newer).unwrap()).unwrap();
    let rollback = pull().await.unwrap();
    assert!(!rollback.status.success());
    assert!(String::from_utf8_lossy(&rollback.stderr).contains("rollback"));
    assert_eq!(refresh_hits.load(Ordering::SeqCst), 1);
    assert_eq!(original, fs::read(&cat_path).unwrap());
    fs::write(&state_path, &state).unwrap();
    fs::write(
        out_dir
            .path()
            .join(".pull_cache/index/BTC-USD-PERP.HYPERLIQUID/2024-01-01.json"),
        b"broken",
    )
    .unwrap();
    tamper_mode.store(2, Ordering::SeqCst);
    let corrupt = pull().await.unwrap();
    assert!(!corrupt.status.success());
    assert!(String::from_utf8_lossy(&corrupt.stderr).contains("SHA-256"));
    assert_eq!(refresh_hits.load(Ordering::SeqCst), 2);
    assert_eq!(index_hits.load(Ordering::SeqCst), 3);
    assert_eq!(original, fs::read(&cat_path).unwrap());
    assert_eq!(state, fs::read(&state_path).unwrap());

    // 4) Tampered server bytes must fail SHA-256 verification and never write corrupt shard/catalog.
    tamper_mode.store(1, Ordering::SeqCst);
    let bad_dir = tempdir().unwrap();
    let pull_bad = tokio::task::spawn_blocking({
        let source = source.clone();
        let out = bad_dir.path().to_path_buf();
        move || {
            Command::new(velo)
                .args([
                    "data",
                    "pull",
                    "--source",
                    &source,
                    "--symbols",
                    "BTC",
                    "--out",
                    out.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!pull_bad.status.success());
    assert!(!bad_dir.path().join("catalog.json").exists());
    assert!(!bad_dir.path().join(l2_rel).exists());

    srv.abort();
}
