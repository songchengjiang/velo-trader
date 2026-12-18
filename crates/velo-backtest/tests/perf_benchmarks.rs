//! HFT hot-path SLO & strategy thread performance benchmark suite for `velo-backtest`.
//!
//! Run ignored release benchmarks with:
//! `cargo test --release --locked -p velo-backtest --test perf_benchmarks -- --ignored --nocapture`

use std::{collections::BTreeMap, fs, path::PathBuf, time::Instant};

use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::json;
use velo_command::{
    strategy::StrategyTrade,
    strategy_step::{Session, StepBatch, StepReply, StepRequest},
};
use velo_engine_core::risk_guard::{ProposedRiskOrder, VeloRiskGuard};

fn bt_command() -> std::process::Command {
    let cli = std::env::current_exe()
        .unwrap()
        .ancestors()
        .find(|dir| {
            matches!(
                dir.file_name().and_then(|name| name.to_str()),
                Some("debug" | "release")
            )
        })
        .expect("Cargo profile directory")
        .join(format!("velo{}", std::env::consts::EXE_SUFFIX));
    let mut cmd = std::process::Command::new(cli);
    cmd.arg("bt");
    cmd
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
#[ignore]
fn bench_risk_gate_admit_p99_under_1us() {
    bench_admission::<false>();
}

#[test]
#[ignore]
fn bench_admit_with_price_guard_and_position_p99_under_1us() {
    bench_admission::<true>();
}

fn bench_admission<const MARKED: bool>() {
    use velo_engine_core::risk_guard::{OpeningPriceCheck, OrderBookFreshness};
    let gate = VeloRiskGuard::in_memory_with_config(velo_engine_core::PersistedRiskConfig {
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
        gate.sync_from_snapshot(&[(inst, check.quantity, check.worst_exec_price)], &[]);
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
    let p999 = percentile_us(&samples_ns, 99.9);
    let max = percentile_us(&samples_ns, 100.0);
    println!(
        "[SLO VeloRiskGuard::{method}()] samples={SAMPLES} p50={p50:.3} us | p99={p99:.3} us | p99.9={p999:.3} us | max={max:.3} us"
    );
    assert!(
        p99 < 1.0,
        "VeloRiskGuard::admit() p99={p99:.3} us violated < 1.0 us SLO"
    );
}

#[derive(Default)]
struct CapturedOrders(Vec<velo_command::strategy_step::StrategyTradeAction>);

impl velo_ts_runtime::StrategyHostChannel for CapturedOrders {
    fn query(
        &mut self,
        _: velo_command::strategy::StrategyQuery,
    ) -> std::io::Result<velo_command::strategy::StrategyQueryResult> {
        panic!("unexpected cold query in quote benchmark")
    }
    fn push_trade(
        &mut self,
        order: velo_command::strategy_step::StrategyTradeAction,
    ) -> std::io::Result<()> {
        self.0.push(order);
        Ok(())
    }
}

#[test]
fn same_quotes_emit_identical_direct_and_thread_orders() {
    compare_quote_drivers(0, 64, false);
}

#[test]
#[ignore]
fn bench_ts_v8_step_batch_to_step_done_order_slo() {
    compare_quote_drivers(500, 5_000, true);
}

fn compare_quote_drivers(warmup: usize, samples: usize, measure: bool) {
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

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(run_quote_drivers(&strategy_path, warmup, samples, measure));
}

async fn run_quote_drivers(
    strategy_path: &std::path::Path,
    warmup: usize,
    samples: usize,
    measure: bool,
) {
    use std::{cell::RefCell, rc::Rc};
    let inst = btc_instrument_id();
    let session = Session::all(inst);
    let frame = |i: usize| StepBatch {
        quotes: vec![sample_quote(inst, i as u64)],
        ..Default::default()
    };
    let orders = Rc::new(RefCell::new(CapturedOrders::default()));
    let mut direct_ns = Vec::with_capacity(samples);
    {
        let (mut core, _, _) = velo_ts_runtime::TsStrategyCore::new(
            strategy_path,
            &fs::read_to_string(strategy_path).unwrap(),
            Some(orders.clone()),
            None,
        )
        .await
        .unwrap();
        core.start_session(
            session.clone(),
            None,
            BTreeMap::new(),
            vec![],
            BTreeMap::new(),
        )
        .await
        .unwrap();
        for i in 0..(warmup + samples) {
            let batch = frame(i);
            let start = Instant::now();
            core.process_step_batch(&batch, false).await.unwrap();
            let elapsed = start.elapsed();
            assert_eq!(orders.borrow().0.len(), i + 1);
            if i >= warmup {
                direct_ns.push(elapsed.as_nanos() as u64);
            }
        }
    }
    let mut driver = velo_ts_runtime::driver::spawn_strategy(strategy_path, None, 128)
        .await
        .unwrap()
        .driver;
    driver
        .send(
            StepRequest::Start {
                market: Box::default(),
                session,
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: vec![],
                initial_params: BTreeMap::new(),
            },
            1,
            0,
        )
        .unwrap();
    assert!(matches!(
        driver.receive().await.unwrap(),
        StepReply::StepDone { .. }
    ));
    let mut isolated_ns = Vec::with_capacity(samples);
    for i in 0..(warmup + samples) {
        let batch = frame(i);
        let start = Instant::now();
        driver
            .send(StepRequest::StepBatch(Box::new(batch)), 1, 0)
            .unwrap();
        let reply = driver.receive().await.unwrap();
        let elapsed = start.elapsed();
        let StepReply::StepDone { trades, .. } = reply else {
            panic!("unexpected reply {reply:?}")
        };
        assert_eq!(trades.len(), 1);
        assert!(matches!(trades[0].trade, StrategyTrade::Limit { .. }));
        assert_eq!(trades[0], orders.borrow().0[i], "order {i}");
        if i >= warmup {
            isolated_ns.push(elapsed.as_nanos() as u64);
        }
    }
    for request in [StepRequest::Stop, StepRequest::FinishStop] {
        driver.send(request, 1, 0).unwrap();
        let _ = driver.receive().await.unwrap();
    }
    driver.exit.await.unwrap().unwrap();
    if measure {
        for (name, mut ns, limit50, limit99) in [
            ("direct", direct_ns, 25.0, 80.0),
            ("isolated", isolated_ns, 40.0, 120.0),
        ] {
            ns.sort_unstable();
            let [p50, p99, p999, max] = [50.0, 99.0, 99.9, 100.0].map(|p| percentile_us(&ns, p));
            println!(
                "[SLO TS/V8 {name} quote -> limit] samples={samples} p50={p50:.1} us | p99={p99:.1} us | p99.9={p999:.1} us | max={max:.1} us"
            );
            assert!(
                p50 < limit50 && p99 < limit99,
                "{name} exceeded p50/p99 limit {limit50}/{limit99} us"
            );
        }
    }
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
fn bench_100k_l2_catalog_backtest_speedup_4x() {
    use nautilus_model::{
        identifiers::{InstrumentId, TraderId},
        types::{Currency, Money},
    };
    use velo_backtest::replay_source::hyperliquid_simulated_venue_spec;
    use velo_engine_core::backtest_host::{BacktestHostHandle, BacktestRunConfig, BacktestRunMode};
    use velo_replay::{
        HistoricalDataDecoder, HyperliquidL2ParquetDecoder, ReplayReader, StreamingDataBatcher,
        run::Dataset,
    };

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
            risk_gate: VeloRiskGuard::in_memory(),
            strategies: Vec::new(),
        };
        let src = velo_engine_core::backtest_host::InMemoryDataSource {
            market_streams: None,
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
            market_data: Vec::new(),
            bars: Vec::new(),
            bar_source: velo_command::manifest::BarSource::Auto,
            strategy: strat_path.clone(),
            symbols: Some(vec!["BTC".to_owned()]),
            bind: None,
            from: Some(T0 as u64),
            to: Some(T1 as u64),
            warmup_ms: 0,
            latency_ms: 0,
            queue_position: false,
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
            risk_gate: VeloRiskGuard::in_memory(),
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
        speedup >= 4.0,
        "100k L2 Catalog backtest speedup={speedup:.2}x violated >= 4.0x SLO"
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
    // Use the actual archived runner when available. The fallback measures serial C/S only.
    let baseline = std::env::var_os("VELO_BENCH_BASE_RUNNER");
    println!(
        "serial baseline: {}",
        if baseline.is_some() {
            "archived runner"
        } else {
            "current CLI"
        }
    );
    let base_t0 = Instant::now();
    for trial in 1..=TRIALS {
        let mut command = baseline
            .as_ref()
            .map_or_else(bt_command, std::process::Command::new);
        let out = command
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

    let run = || {
        let opt_t0 = Instant::now();
        let out = bt_command()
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
        (opt_ms, report)
    };
    let (opt_ms, first) = run();
    let mut warm = Vec::new();
    for _ in 0..5 {
        let (ms, report) = run();
        for key in ["windows", "trials", "top_trials"] {
            assert_eq!(first[key], report[key], "warm {key}");
        }
        warm.push(ms);
    }
    warm.sort_by(f64::total_cmp);
    let hot_ms = warm[2];
    println!(
        "Opt jobs={}, first={opt_ms:.1} ms, warm median={hot_ms:.1} ms (5 runs), warm speedup={:.2}x",
        first["jobs"],
        baseline_ms / hot_ms
    );

    let speedup = baseline_ms / opt_ms;
    println!(
        "[SLO velo bt opt (20 trials)] baseline={baseline_ms:.1} ms | optimized={opt_ms:.1} ms | speedup={speedup:.2}x"
    );
    assert!(
        speedup >= 10.0,
        "velo bt opt 20-trial speedup={speedup:.2}x violated >= 10.0x SLO"
    );
}

#[test]
fn opt_revalidates_replaced_parquet_with_unchanged_size_and_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.parquet");
    let from = 1_704_083_260_000i64;
    write_l2_levels_parquet(&path, 64, 20, from);
    let strategy = dir.path().join("idle.ts");
    fs::write(
        &strategy,
        r#"import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
 params: { bias: {type:"integer",default:1,min:1,max:2} }, on_quote() {}
});"#,
    )
    .unwrap();
    let catalog =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../replay/tests/fixtures/short-funding");
    let run = || {
        bt_command()
            .arg("opt")
            .arg("--funding-catalog")
            .arg(&catalog)
            .arg("--parquet")
            .arg(&path)
            .arg("--strategy")
            .arg(&strategy)
            .args([
                "--param",
                "bias=1..2:1",
                "--from",
                &from.to_string(),
                "--to",
                &(from + 640).to_string(),
                "--json",
            ])
            .output()
            .unwrap()
    };
    let a = run();
    assert!(a.status.success(), "{}", String::from_utf8_lossy(&a.stderr));
    let modified = path.metadata().unwrap().modified().unwrap();
    let mut buf = fs::read(&path).unwrap();
    *buf.last_mut().unwrap() ^= 1;
    fs::write(&path, buf).unwrap();
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    assert_eq!(path.metadata().unwrap().modified().unwrap(), modified);
    let b = run();
    assert!(!b.status.success());
    assert!(
        String::from_utf8_lossy(&b.stderr).contains("history.parquet"),
        "{}",
        String::from_utf8_lossy(&b.stderr)
    );
}
