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
    assert_eq!(
        empty_reply.len(),
        12,
        "Empty StepDone frame must be 12 bytes"
    );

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
    encode_request_frame(
        &mut batch_buf,
        &WireRequest::StepBatch(Box::new(batch)),
        &mut ctx,
    )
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
    bench_admission::<false>();
}

#[test]
#[ignore]
fn bench_admit_with_price_guard_and_position_p99_under_2us() {
    bench_admission::<true>();
}

fn bench_admission<const MARKED: bool>() {
    use velo_engine_core::risk_gate::{OpeningPriceCheck, OrderBookFreshness};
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

    let check = OpeningPriceCheck {
        instrument_id: inst,
        side: OrderSide::Buy,
        quantity: Decimal::new(1, 2),
        worst_exec_price: Decimal::from(50_000),
        reduce_only: false,
    };
    if MARKED {
        let seed = ProposedRiskOrder {
            client_order_id: ClientOrderId::from("SEED"),
            instrument_id: inst,
            strategy_id: Some(sid),
            side: check.side,
            price: Price::from("50000.0"),
            quantity: check.quantity,
            reduce_only: false,
            notional: Some(Decimal::from(500)),
            is_resting_limit: true,
        };
        gate.admit(std::slice::from_ref(&seed)).unwrap();
        gate.on_order_filled(
            &seed.client_order_id,
            inst,
            seed.side,
            seed.quantity,
            check.worst_exec_price,
            true,
        );
    }
    let admit = |order: &ProposedRiskOrder, seq: usize| {
        let quote = MARKED.then(|| sample_quote(inst, seq as u64));
        let t0 = Instant::now();
        if let Some(q) = quote {
            let book = OrderBookFreshness::healthy(Some(q), q.ts_event.as_u64());
            gate.admit_with_price_guard(
                std::slice::from_ref(order),
                std::slice::from_ref(&check),
                Some(&book),
                1,
            )
            .unwrap();
        } else {
            gate.admit(std::slice::from_ref(order)).unwrap();
        }
        t0.elapsed().as_nanos() as u64
    };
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
        admit(&order, i);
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
        let dt = admit(&order, i + WARMUP);
        gate.release(&cid);
        samples_ns.push(dt);
    }

    samples_ns.sort_unstable();
    let p50 = percentile_us(&samples_ns, 50.0);
    let p99 = percentile_us(&samples_ns, 99.0);
    let method = if MARKED {
        "admit_with_price_guard"
    } else {
        "admit"
    };
    println!("[SLO RiskGate::{method}()] samples={SAMPLES} p50={p50:.3} us | p99={p99:.3} us");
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
            .stderr(Stdio::inherit())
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

fn write_l2_levels_parquet(path: &std::path::Path, frames: usize, depth: usize, t0_ms: i64) {
    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        frames * depth * 2,
    )));
    let mut times = Vec::with_capacity(frames);
    let bid_pxs: Vec<String> = (0..depth)
        .map(|l| format!("{:.1}", 50000.0 - l as f64))
        .collect();
    let ask_pxs: Vec<String> = (0..depth)
        .map(|l| format!("{:.1}", 50001.0 + l as f64))
        .collect();
    for f in 0..frames {
        times.push(t0_ms + (f as i64) * 10);
        let top_sz = if f % 2 == 0 { "1.50000" } else { "2.00000" };
        for (side_idx, pxs) in [&bid_pxs, &ask_pxs].into_iter().enumerate() {
            let sides = levels.values();
            for (lvl, px) in pxs.iter().enumerate() {
                let st = sides.values();
                st.field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(px);
                let sz = if lvl == 0 && side_idx == 0 {
                    top_sz
                } else {
                    "3.00000"
                };
                st.field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value(sz);
                st.field_builder::<Int32Builder>(2).unwrap().append_value(1);
                st.append(true);
            }
            sides.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(times)) as _),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
#[ignore]
fn bench_100k_l2_catalog_backtest_speedup_3x() {
    use nautilus_model::{
        identifiers::{InstrumentId, TraderId},
        types::{Currency, Money},
    };
    use velo_engine_core::backtest_host::{BacktestHostHandle, BacktestRunConfig, BacktestRunMode};
    use velo_replay::{
        HistoricalDataDecoder, HyperliquidL2ParquetDecoder, ReplayReader, StreamingDataBatcher,
        run::Dataset,
    };
    use velo_runner::replay_source::hyperliquid_simulated_venue_spec;

    const FRAMES: usize = 100_000;
    const DEPTH: usize = 20;
    const T0: i64 = 1_704_083_260_000;
    const T1: i64 = T0 + (FRAMES as i64) * 10;

    let dir = tempfile::tempdir().unwrap();
    let pq_path = dir.path().join("btc_l2.parquet");
    write_l2_levels_parquet(&pq_path, FRAMES, DEPTH, T0);

    let sha_hex = "0".repeat(64);
    let catalog_json = json!({
        "version": 1,
        "instruments": [{
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
            "aliases": ["BTC"],
            "specs": [{"version": 1, "from": T0, "to": T1, "szDecimals": 5}],
            "shards": [{
                "source": "l2_book",
                "from": T0,
                "to": T1,
                "path": "btc_l2.parquet",
                "sha256": sha_hex,
                "time_unit": "ms"
            }]
        }]
    });
    fs::write(
        dir.path().join("catalog.json"),
        serde_json::to_vec(&catalog_json).unwrap(),
    )
    .unwrap();

    let strat_path = dir.path().join("noop.ts");
    fs::write(&strat_path, "export default {};\n").unwrap();

    // Baseline: pre-Phase-5 behavior (2x preflight full-clear decode + 1x full-clear BacktestEngine run).
    let base_t0 = Instant::now();
    for _preflight in 0..2 {
        let reader = ReplayReader::open(&pq_path, T0 as u64, T1 as u64).unwrap();
        let decoder = HyperliquidL2ParquetDecoder::perpetual(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            5,
        )
        .unwrap();
        let mut batcher = StreamingDataBatcher::new(reader, decoder, 2048);
        while batcher.next_batch().unwrap().is_some() {}
    }
    {
        let reader = ReplayReader::open(&pq_path, T0 as u64, T1 as u64).unwrap();
        let decoder = HyperliquidL2ParquetDecoder::perpetual(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            5,
        )
        .unwrap();
        let mut batcher = StreamingDataBatcher::new(reader, decoder, 2048);
        let mut batches = Vec::new();
        while let Some(b) = batcher.next_batch().unwrap() {
            batches.push(velo_engine_core::backtest_host::BacktestDataBatch {
                quote_frames: Vec::new(),
                data: b.data,
                first_time_ms: b.first_time_ms,
                last_time_ms: b.last_time_ms,
                frames: b.frames,
            });
        }
        let inst = HyperliquidL2ParquetDecoder::perpetual(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            5,
        )
        .unwrap()
        .instrument()
        .clone();
        let bal = Money::from_decimal_exact(Decimal::from(10_000), Currency::USDC()).unwrap();
        let sim = hyperliquid_simulated_venue_spec(bal).unwrap();
        let cfg = BacktestRunConfig {
            job_id: 1,
            trader_id: TraderId::from("TRADER-BASE"),
            venue: sim.venue,
            parquet_path: pq_path.clone(),
            from_ms: T0 as u64,
            to_ms: T1 as u64,
            initial_balance: bal,
            latency_ms: 0,
            mode: BacktestRunMode::Batch { chunk_frames: 2048 },
            risk_gate: RiskAdmissionGate::in_memory(),
            strategies: Vec::new(),
        };
        let src = velo_engine_core::backtest_host::InMemoryDataSource {
            instruments: vec![inst],
            warmup_batches: std::sync::Arc::new(Vec::new()),
            batches: std::sync::Arc::new(batches),
            funding: None,
            binding_ids: Vec::new(),
            record_ledger: false,
            validator: None,
        };
        let mut handle = BacktestHostHandle::spawn(sim, src, cfg).unwrap();
        let st = handle.wait_blocking();
        assert_eq!(st.frames, FRAMES as u64);
    }
    let baseline_ms = base_t0.elapsed().as_secs_f64() * 1000.0;

    // Optimized Phase 5 path: single-pass Dataset::load (no preflight, no SHA-256) + incremental L2 diff.
    let opt_t0 = Instant::now();
    {
        let run = velo_command::manifest::RunFile {
            funding: velo_command::manifest::FundingMode::Disabled,
            version: 1,
            data_dir: dir.path().to_path_buf(),
            strategy: strat_path.clone(),
            symbols: Some(vec!["BTC".to_owned()]),
            bind: None,
            from: Some(T0 as u64),
            to: Some(T1 as u64),
            warmup_ms: 0,
            latency_ms: 0,
            seed: 0,
            balance: Some(Decimal::from(10_000)),
            max_order_notional: None,
            max_market_exposure: None,
            indicators: None,
            params: Vec::new(),
        };
        let ds = Dataset::load(dir.path(), Some(&run)).unwrap();
        let bal = Money::from_decimal_exact(Decimal::from(10_000), Currency::USDC()).unwrap();
        let sim = hyperliquid_simulated_venue_spec(bal).unwrap();
        let cfg = BacktestRunConfig {
            job_id: 2,
            trader_id: TraderId::from("TRADER-OPT"),
            venue: sim.venue,
            parquet_path: dir.path().to_path_buf(),
            from_ms: ds.from,
            to_ms: ds.to,
            initial_balance: bal,
            latency_ms: 0,
            mode: BacktestRunMode::Batch { chunk_frames: 2048 },
            risk_gate: RiskAdmissionGate::in_memory(),
            strategies: Vec::new(),
        };
        let mut handle = BacktestHostHandle::spawn(sim, ds, cfg).unwrap();
        let st = handle.wait_blocking();
        assert_eq!(st.frames, FRAMES as u64);
    }
    let opt_ms = opt_t0.elapsed().as_secs_f64() * 1000.0;
    let speedup = baseline_ms / opt_ms;
    println!(
        "[SLO 100k L2 Catalog Backtest] baseline={baseline_ms:.1} ms | optimized={opt_ms:.1} ms | speedup={speedup:.2}x"
    );
    assert!(
        speedup >= 3.0,
        "100k L2 Catalog backtest speedup={speedup:.2}x violated >= 3.0x SLO"
    );
}

#[test]
#[ignore]
fn bench_in_process_opt_20_trials_speedup_10x() {
    const FRAMES: usize = 30_000;
    const DEPTH: usize = 20;
    const T0: i64 = 1_704_083_260_000;
    const T1: i64 = T0 + (FRAMES as i64) * 10;
    const TRIALS: usize = 20;

    let funding_catalog = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/replay/tests/fixtures/short-funding");
    let dir = tempfile::tempdir().unwrap();
    let pq_path = dir.path().join("opt_30k.parquet");
    write_l2_levels_parquet(&pq_path, FRAMES, DEPTH, T0);
    let strat_path = dir.path().join("grid_strat.ts");
    fs::write(
        &strat_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
let entered = false;
export default VeloStrategy({
  params: { bias: { type: "integer", default: 1, min: 1, max: 100 } },
  on_quote(ctx, _q) {
    if (entered) return;
    entered = true;
    void ctx.trade.market({ side: "BUY", amount: ((ctx.params.bias as number) * 0.001).toFixed(5) });
  },
});
"#,
    )
    .unwrap();

    // Export exactly the workload timed below for paired runs of two runner builds.
    if let Some(dir) = std::env::var_os("VELO_BENCH_FIXTURES") {
        let dir = PathBuf::from(dir);
        fs::create_dir_all(&dir).unwrap();
        fs::copy(&pq_path, dir.join("opt_30k.parquet")).unwrap();
        fs::copy(&strat_path, dir.join("grid_strat.ts")).unwrap();
    }
    // Baseline: old per-process CLI opt pattern (20 separate `velo-runner run` subprocesses).
    let base_t0 = Instant::now();
    for trial in 1..=TRIALS {
        let out = std::process::Command::new(velo_runner_bin())
            .args([
                "run",
                "--funding-catalog",
                funding_catalog.to_str().unwrap(),
                "--parquet",
                pq_path.to_str().unwrap(),
                "--from",
                &T0.to_string(),
                "--to",
                &T1.to_string(),
                "--strategy",
                strat_path.to_str().unwrap(),
                "--param",
                &format!("bias={trial}"),
                "--return-bucket-ms",
                "1000",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "baseline subprocess trial {trial} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let baseline_ms = base_t0.elapsed().as_secs_f64() * 1000.0;

    // Optimized Phase 5 path: single-process shared-memory `velo-runner opt` (decode once, N-thread fan-out).
    let opt_t0 = Instant::now();
    let out = std::process::Command::new(velo_runner_bin())
        .args([
            "opt",
            "--funding-catalog",
            funding_catalog.to_str().unwrap(),
            "--parquet",
            pq_path.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &T1.to_string(),
            "--strategy",
            strat_path.to_str().unwrap(),
            "--param",
            &format!("bias=1..{TRIALS}:1"),
            "--return-bucket-ms",
            "1000",
            "--json",
        ])
        .output()
        .unwrap();
    let opt_ms = opt_t0.elapsed().as_secs_f64() * 1000.0;
    assert!(
        out.status.success(),
        "in-process opt failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["completed_trials"], TRIALS);

    let speedup = baseline_ms / opt_ms;
    println!(
        "[SLO velo-runner opt (20 trials)] baseline={baseline_ms:.1} ms | optimized={opt_ms:.1} ms | speedup={speedup:.2}x"
    );
    assert!(
        speedup >= 10.0,
        "velo-runner opt 20-trial speedup={speedup:.2}x violated >= 10.0x SLO"
    );
}
