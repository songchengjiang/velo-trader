//! HFT hot-path SLO & wire v3 performance benchmark suite for `velo-runner`.
//!
//! Run ignored release benchmarks with:
//! `cargo test --release --locked -p velo-runner --test perf_benchmarks -- --ignored --nocapture`

use std::{
    collections::BTreeMap,
    env, fs, io,
    path::PathBuf,
    process::Stdio,
    time::{Duration, Instant},
};

use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::json;
use tokio::{io::AsyncReadExt as _, process::Command, time::timeout};
use velo_command::{
    ipc::{Endpoint, LocalListener},
    protocol::Environment,
    strategy::{StrategyQueryResult, StrategyTrade},
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, MAX_WIRE_FRAME_BYTES, PREFACE, RUNNER_MODE_ENV,
        RUNNER_MODE_STRATEGY_HOST, STRATEGY_ENDPOINT_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV,
        Session, StepBatch, SyncWireReader, SyncWireWriter, WIRE_TOKEN_BYTES, WireContext,
        WireError, WireReply, WireRequest, encode_reply_frame, encode_request_frame,
        encode_token_hex,
    },
};
use velo_engine_core::risk_gate::{ProposedRiskOrder, RiskAdmissionGate};

fn velo_runner_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velo-runner"))
}

fn btc_instrument_id() -> InstrumentId {
    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
}

fn sample_quote(inst: InstrumentId, seq: u64) -> QuoteTick {
    let bid = format!("{:.1}", 50_000.0 + (seq % 100) as f64 * 0.5);
    let ask = format!("{:.1}", 50_000.5 + (seq % 100) as f64 * 0.5);
    let ts = (1_700_000_000_000 + seq) * 1_000_000;
    QuoteTick::new(
        inst,
        Price::from(bid.as_str()),
        Price::from(ask.as_str()),
        Quantity::from("1.50000"),
        Quantity::from("2.00000"),
        ts.into(),
        ts.into(),
    )
}

fn sample_book_deltas(inst: InstrumentId, levels: usize, seq: u64) -> OrderBookDeltas {
    let ts = (1_700_000_000_000 + seq) * 1_000_000;
    let mut deltas = Vec::with_capacity(levels);
    for i in 0..levels {
        deltas.push(OrderBookDelta::new(
            inst,
            BookAction::Update,
            BookOrder::new(
                if i % 2 == 0 {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                },
                Price::from("50000.0"),
                Quantity::from("1.0"),
                i as u64 + 1,
            ),
            if i + 1 == levels {
                RecordFlag::F_LAST as u8
            } else {
                0
            },
            seq,
            ts.into(),
            ts.into(),
        ));
    }
    OrderBookDeltas::new(inst, deltas)
}

fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = (((pct / 100.0) * (sorted_ns.len() as f64)).ceil() as usize)
        .saturating_sub(1)
        .min(sorted_ns.len() - 1);
    (sorted_ns[idx] as f64) / 1_000.0
}

#[test]
fn wire_v3_compact_sizes_and_large_payload_within_4mib_cap() {
    let inst = btc_instrument_id();
    let mut ctx = WireContext::default();
    ctx.install(Session::all(inst), vec![]).unwrap();

    // Empty StepDone is 8B frame header + 4B (u16 trade_count=0 + u16 log_count=0) = 12 bytes.
    let mut empty_reply = Vec::new();
    encode_reply_frame(
        &mut empty_reply,
        &WireReply::StepDone {
            trades: Vec::new(),
            logs: Vec::new(),
        },
        &ctx,
    )
    .unwrap();
    assert_eq!(empty_reply.len(), 12, "Empty StepDone frame must be 12 bytes");

    // > 160 KiB OrderBookDeltas & QueryResult round-trip within 4 MiB frame cap.
    let start_req = WireRequest::Start {
        session: Session::all(inst),
        bar_type: None,
        indicator_bars: BTreeMap::new(),
        bar_type_table: Vec::new(),
        initial_params: BTreeMap::new(),
    };
    let big_book = sample_book_deltas(inst, 2_500, 42);
    let big_query = WireRequest::QueryResult {
        id: 7,
        result: StrategyQueryResult::Ok {
            data: json!({ "payload": "X".repeat(160 * 1024) }),
        },
    };
    let mut wire = Vec::new();
    {
        let mut writer = SyncWireWriter::new(&mut wire);
        writer.write_request(&start_req).unwrap();
        writer
            .write_request(&WireRequest::BookDeltas(Box::new(big_book.clone())))
            .unwrap();
        writer.write_request(&big_query).unwrap();
    }
    assert!(wire.len() > 200 * 1024);
    let mut reader = SyncWireReader::new(io::Cursor::new(&wire));
    assert_eq!(reader.read_request().unwrap(), Some(start_req));
    assert_eq!(
        reader.read_request().unwrap(),
        Some(WireRequest::BookDeltas(Box::new(big_book)))
    );
    assert_eq!(reader.read_request().unwrap(), Some(big_query));

    // Reject payloads above 4 MiB frame cap.
    let mut oversized = Vec::new();
    let err = encode_reply_frame(
        &mut oversized,
        &WireReply::Failed {
            message: "Z".repeat(MAX_WIRE_FRAME_BYTES + 128),
        },
        &ctx,
    )
    .unwrap_err();
    assert!(matches!(err, WireError::FrameTooLarge { .. }));

    // StepBatch encodes compactly without JSON/MessagePack on hot path.
    let mut batch_buf = Vec::new();
    let batch = StepBatch {
        quotes: vec![sample_quote(inst, 1)],
        ..StepBatch::default()
    };
    encode_request_frame(&mut batch_buf, &WireRequest::StepBatch(Box::new(batch)), &mut ctx)
        .unwrap();
    assert!(
        batch_buf.len() < 160,
        "1-quote StepBatch frame should be < 160B, got {}B",
        batch_buf.len()
    );
}

#[test]
#[ignore]
fn bench_risk_gate_admit_p99_under_2us() {
    let gate = RiskAdmissionGate::in_memory_with_config(velo_engine_core::PersistedRiskConfig {
        max_order_notional: Some(Decimal::from(100_000)),
        max_market_exposure: Some(Decimal::from(1_000_000)),
        max_account_exposure: Some(Decimal::from(5_000_000)),
        max_open_orders: Some(500),
        ..Default::default()
    })
    .unwrap();
    let inst = btc_instrument_id();
    let sid = StrategyId::from("VELO-BENCH-RISK");

    const WARMUP: usize = 2_000;
    const SAMPLES: usize = 50_000;

    for i in 0..WARMUP {
        let cid = ClientOrderId::from(format!("W-{i}").as_str());
        let order = ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: inst,
            strategy_id: Some(sid),
            side: OrderSide::Buy,
            price: Price::from("50000.0"),
            quantity: Decimal::new(1, 2),
            reduce_only: false,
            notional: Some(Decimal::from(500)),
            is_resting_limit: true,
        };
        gate.admit(std::slice::from_ref(&order)).unwrap();
        gate.release(&cid);
    }

    let mut samples_ns = Vec::with_capacity(SAMPLES);
    for i in 0..SAMPLES {
        let cid = ClientOrderId::from(format!("B-{i}").as_str());
        let order = ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: inst,
            strategy_id: Some(sid),
            side: OrderSide::Buy,
            price: Price::from("50000.0"),
            quantity: Decimal::new(1, 2),
            reduce_only: false,
            notional: Some(Decimal::from(500)),
            is_resting_limit: true,
        };
        let t0 = Instant::now();
        gate.admit(std::slice::from_ref(&order)).unwrap();
        let dt = t0.elapsed().as_nanos() as u64;
        gate.release(&cid);
        samples_ns.push(dt);
    }

    samples_ns.sort_unstable();
    let p50 = percentile_us(&samples_ns, 50.0);
    let p99 = percentile_us(&samples_ns, 99.0);
    println!("[SLO RiskGate::admit()] samples={SAMPLES} p50={p50:.3} us | p99={p99:.3} us");
    assert!(
        p99 < 2.0,
        "RiskGate::admit() p99={p99:.3} us violated < 2.0 us SLO"
    );
}

#[test]
#[ignore]
fn bench_ts_v8_step_batch_to_step_done_order_slo() {
    let dir = tempfile::tempdir().unwrap();
    let strategy_path = dir.path().join("bench_mm_v3.ts");
    fs::write(
        &strategy_path,
        r#"
export default {
  on_quote(ctx: any, q: any) {
    const px = q.bid_price - 1.0;
    ctx.trade.limit({ side: "buy", amount: 0.01, price: px, tif: "alo", ttl_ms: 5000 });
  },
};
"#,
    )
    .unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let ep = Endpoint::with_namespace(
            Environment::Paper,
            &format!("perf-v3-order-{}", std::process::id()),
        )
        .unwrap();
        let token = [0x77u8; WIRE_TOKEN_BYTES];
        let mut listener = LocalListener::bind(&ep).unwrap();

        let mut cmd = Command::new(velo_runner_bin());
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .env_clear()
            .env(RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST)
            .env(STRATEGY_ENDPOINT_ENV, ep.name())
            .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
            .env(STRATEGY_SOURCE_ENV, &strategy_path)
            .kill_on_drop(true);
        for name in [
            "PATH",
            "SystemRoot",
            "WINDIR",
            "LD_LIBRARY_PATH",
            "DYLD_LIBRARY_PATH",
            #[cfg(unix)]
            "XDG_RUNTIME_DIR",
        ] {
            if let Some(val) = env::var_os(name) {
                cmd.env(name, val);
            }
        }
        #[cfg(windows)]
        cmd.creation_flags(0x0800_0000);
        let mut child = cmd.spawn().unwrap();

        let mut conn = timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("accept timeout")
            .unwrap();
        drop(listener);
        let mut got = [0u8; WIRE_TOKEN_BYTES];
        conn.read_exact(&mut got).await.unwrap();
        assert_eq!(got, token);
        tokio::io::AsyncWriteExt::write_all(&mut conn, &PREFACE)
            .await
            .unwrap();

        let (rh, wh) = tokio::io::split(conn);
        let mut reader = AsyncWireReader::new(rh);
        let mut writer = AsyncWireWriter::new(wh);
        assert!(matches!(
            timeout(Duration::from_secs(5), reader.read_reply())
                .await
                .unwrap()
                .unwrap(),
            Some(WireReply::Ready { .. })
        ));

        let inst = btc_instrument_id();
        writer
            .write_request(&WireRequest::Start {
                session: Session::all(inst),
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: Vec::new(),
                initial_params: BTreeMap::new(),
            })
            .await
            .unwrap();
        reader.sync_context(writer.context());
        assert!(matches!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::StepDone { .. })
        ));

        const WARMUP: usize = 500;
        const SAMPLES: usize = 5_000;

        for i in 0..WARMUP {
            let batch = StepBatch {
                quotes: vec![sample_quote(inst, i as u64)],
                ..StepBatch::default()
            };
            writer
                .write_request(&WireRequest::StepBatch(Box::new(batch)))
                .await
                .unwrap();
            let rep = reader.read_reply().await.unwrap().unwrap();
            assert!(matches!(rep, WireReply::StepDone { ref trades, .. } if trades.len() == 1));
        }

        let mut lat_ns = Vec::with_capacity(SAMPLES);
        for i in 0..SAMPLES {
            let batch = StepBatch {
                quotes: vec![sample_quote(inst, (WARMUP + i) as u64)],
                ..StepBatch::default()
            };
            let t0 = Instant::now();
            writer
                .write_request(&WireRequest::StepBatch(Box::new(batch)))
                .await
                .unwrap();
            let rep = reader.read_reply().await.unwrap().unwrap();
            let dt = t0.elapsed().as_nanos() as u64;
            match rep {
                WireReply::StepDone { trades, .. } => {
                    assert_eq!(trades.len(), 1);
                    assert!(matches!(trades[0].trade, StrategyTrade::Limit { .. }));
                }
                other => panic!("unexpected reply: {other:?}"),
            }
            lat_ns.push(dt);
        }

        lat_ns.sort_unstable();
        let p50 = percentile_us(&lat_ns, 50.0);
        let p95 = percentile_us(&lat_ns, 95.0);
        let p99 = percentile_us(&lat_ns, 99.0);
        println!(
            "[SLO TS/V8 StepBatch->StepDone(order)] samples={SAMPLES} p50={p50:.1} us | p95={p95:.1} us | p99={p99:.1} us"
        );
        assert!(
            p50 < 150.0,
            "StepBatch->StepDone(order) p50={p50:.1} us violated < 150 us SLO"
        );
        assert!(
            p99 < 500.0,
            "StepBatch->StepDone(order) p99={p99:.1} us violated < 500 us SLO"
        );

        writer.write_request(&WireRequest::Stop).await.unwrap();
        let _ = reader.read_reply().await.unwrap();
        writer
            .write_request(&WireRequest::FinishStop)
            .await
            .unwrap();
        let _ = reader.read_reply().await.unwrap();
        let exit = timeout(Duration::from_secs(3), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(exit.success());
    });
}
