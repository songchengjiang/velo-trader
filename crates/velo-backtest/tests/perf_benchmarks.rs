//! HFT hot-path SLO & strategy thread performance benchmark suite for `velo-backtest`.
//!
//! Run ignored release benchmarks with:
//! `cargo build --release --locked -p velo-cli -p velod --bins`
//! `cargo test --release --locked -p velo-backtest --test perf_benchmarks -- --ignored --nocapture --test-threads=1`
//! Set VELO_BENCH_BASE_RUNNER to the old velo-runner executable to test
//! the fixed 10x SLO. Without it we test same-build CLI efficiency only.

use std::{collections::BTreeMap, fs, path::PathBuf, time::Instant};

use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::json;
use velo_engine_core::risk_guard::{ProposedRiskOrder, VeloRiskGuard};
use velo_strategy_step::{Session, StepBatch, StepReply, StepRequest, StrategyTrade};

fn cli_path() -> PathBuf {
    std::env::current_exe()
        .unwrap()
        .ancestors()
        .find(|dir| {
            matches!(
                dir.file_name().and_then(|name| name.to_str()),
                Some("debug" | "release")
            )
        })
        .expect("Cargo profile directory")
        .join(format!("velo{}", std::env::consts::EXE_SUFFIX))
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
        gate.on_order_filled(
            &ClientOrderId::from("INITIAL"),
            inst,
            OrderSide::Buy,
            check.quantity,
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
struct CapturedOrders(Vec<velo_strategy_step::StrategyTradeAction>);

impl velo_ts_runtime::StrategyHostChannel for CapturedOrders {
    fn query(
        &mut self,
        _: velo_strategy_step::StrategyQuery,
    ) -> std::io::Result<velo_command::strategy::StrategyQueryResult> {
        panic!("unexpected cold query in quote benchmark")
    }
    fn push_trade(
        &mut self,
        order: velo_strategy_step::StrategyTradeAction,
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
    let strategy_path = dir.path().join("bench_mm_v3");
    velo_command::test_project::write_test_strategy_project(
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
        .block_on(run_quote_drivers(
            &velo_command::test_project::bundle(&strategy_path).path,
            warmup,
            samples,
            measure,
        ));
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
    use velo_backtest::execution::host::{BacktestHostHandle, BacktestRunConfig};
    use velo_backtest::replay::hyperliquid_simulated_venue_spec;
    use velo_backtest::{
        data::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder, ReplayReader},
        replay::{Dataset, StreamingDataBatcher},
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

    let strat_path = dir.path().join("noop");
    velo_command::test_project::write_test_strategy_project(&strat_path, "export default {};\n")
        .unwrap();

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
            batches.push(b);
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
            chunk_frames: 2048,
            risk_gate: VeloRiskGuard::in_memory(),
            strategies: Vec::new(),
        };
        let src = velo_backtest::replay::InMemoryDataSource {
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
            chunk_frames: 2048,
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

// A content-addressed window may survive a new CLI process and a fresh
// temporary file. Use a private daemon so "cold" includes service startup
// and exactly one window miss. We do not evict OS file pages.
struct BenchService(tempfile::TempDir);

impl BenchService {
    fn new() -> Self {
        Self(tempfile::Builder::new().prefix("opt-").tempdir().unwrap())
    }

    fn cli(&self) -> std::process::Command {
        let mut cmd = std::process::Command::new(cli_path());
        cmd.env("VELO_IPC_NAMESPACE", self.0.path().file_name().unwrap())
            .env("VELO_DATA_DIR", self.0.path())
            .env(
                "VELO_DAEMON_BIN",
                cli_path().with_file_name(format!("velod{}", std::env::consts::EXE_SUFFIX)),
            );
        cmd
    }
}

impl Drop for BenchService {
    fn drop(&mut self) {
        let _ = self
            .cli()
            .args(["stop", "--environment", "backtest"])
            .output();
    }
}

const TRIALS: usize = 20;

// The archived runner has a fixed product SLO. For the current CLI, count
// physical cores, respect the actual lane lease and price in a partial last
// wave. A cold job also pays for the decoder before workers can start.
fn opt_targets(archived: bool, jobs: usize, cores: usize) -> (f64, f64) {
    if archived {
        return (10., 10.);
    }
    let capacity = (TRIALS as f64 / TRIALS.div_ceil(jobs) as f64).min(cores as f64);
    (capacity * 0.80, capacity * 0.90)
}

#[test]
fn opt_targets_distinguish_runner_cpu_and_lane_limits() {
    assert_eq!(opt_targets(true, 1, 1), (10., 10.));
    assert_eq!(opt_targets(false, 1, 6), (0.8, 0.9));
    assert_eq!(opt_targets(false, 10, 6), (6. * 0.8, 6. * 0.9));
    assert_eq!(opt_targets(false, 4, 12), (3.2, 3.6));
    assert_eq!(opt_targets(false, 16, 16), (8., 9.));
    assert_eq!(opt_targets(false, 20, 32), (16., 18.));
}

struct OptSample {
    wall: f64,
    ipc: f64,
    report: serde_json::Value,
}

impl OptSample {
    fn print(&self, label: &str) {
        let p = &self.report["profile"];
        let ms = |key: &str| p[key].as_u64().unwrap() as f64 / 1e6;
        let stage = |t: f64, total: f64| format!("{t:.3}ms ({:.2}%)", 100. * t / total);
        let wall = self.wall;
        let worker = ms("worker_ns");
        let compile = ms("compile_ns");
        let decode = ms("decode_window_ns");
        let join = ms("cpu_join_ns");
        let lanes = ms("lanes_ns");
        let isolate = ms("isolate_ns");
        let replay = ms("replay_ns");
        println!(
            "[{label}] wall={wall:.3}ms | IPC connect+submit={} | TS compile={} | decode_window={} | CPU probe (overlapping)={:.3}ms, join={} | lanes={} | CLI/report/other={} | worker sum={worker:.3}ms | JsRuntime::try_new x{}={} | replay={} | worker other={}",
            stage(self.ipc, wall),
            stage(compile, wall),
            stage(decode, wall),
            ms("cpu_probe_ns"),
            stage(join, wall),
            stage(lanes, wall),
            stage(wall - self.ipc - compile - decode - join - lanes, wall),
            p["isolates"],
            stage(isolate, worker),
            stage(replay, worker),
            stage(worker - isolate - replay, worker)
        );
    }
}

#[test]
#[ignore]
fn bench_in_process_opt_20_trials_speedup_10x() {
    const FRAMES: usize = 30_000;
    const DEPTH: usize = 20;
    const T0: i64 = 1_704_083_260_000;
    const T1: i64 = T0 + (FRAMES as i64) * 10;

    let funding_catalog =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/short-funding");
    let dir = tempfile::tempdir().unwrap();
    let pq_path = dir.path().join("opt_30k.parquet");
    write_l2_levels_parquet(&pq_path, FRAMES, DEPTH, T0);
    let strat_path = dir.path().join("grid_strat");
    velo_command::test_project::write_test_strategy_project(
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
        velo_command::test_project::write_test_strategy_project(
            dir.join("grid_strat"),
            fs::read(strat_path.join("src/index.ts")).unwrap(),
        )
        .unwrap();
    }
    // Use a project-capable baseline velo CLI when available. The fallback measures serial C/S only.
    let baseline = std::env::var_os("VELO_BENCH_BASE_RUNNER");
    println!(
        "serial baseline: {}",
        if baseline.is_some() {
            "archived runner"
        } else {
            "current CLI"
        }
    );
    let serial = baseline.is_none().then(BenchService::new);
    let mut outputs = Vec::with_capacity(TRIALS);
    let base_t0 = Instant::now();
    for trial in 1..=TRIALS {
        let mut command = if let Some(service) = &serial {
            service.cli()
        } else {
            std::process::Command::new(baseline.as_ref().unwrap())
        };
        let out = command
            .args([
                "strat",
                "bt",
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
        outputs.push(out);
    }
    let baseline_ms = base_t0.elapsed().as_secs_f64() * 1000.0;
    drop(serial);
    // Verify equal work outside the timed section, including external runners.
    for out in outputs {
        let row = if baseline.is_some() {
            // An archived pre-envelope binary is a valid serial reference.
            let mut legacy: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            if legacy.get("ok").is_some() {
                assert_eq!(legacy["ok"], true);
                legacy["data"].take()
            } else {
                legacy
            }
        } else {
            velo_command::test_project::bt_report(&out)
        };
        assert_eq!(row["status"], "completed");
        assert_eq!(row["summary"]["frames"], FRAMES);
        assert_eq!(row["summary"]["fill_count"], 1);
    }
    let service = BenchService::new();
    let run = || {
        let opt_t0 = Instant::now();
        let out = service
            .cli()
            .env("VELO_BENCH_IPC", "1")
            .args([
                "strat",
                "bt",
                "opt",
                "--profile",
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
        let mut envelope = velo_command::test_project::bt_envelope(&out);
        let report = envelope["data"].take();
        assert_eq!(report["completed_trials"], TRIALS);
        assert_eq!(report["profile"]["isolates"], TRIALS);
        let trials = report["trials"].as_array().unwrap();
        assert_eq!(trials.len(), TRIALS);
        for trial in trials {
            assert_eq!(trial["train"]["frames"], FRAMES);
            assert_eq!(trial["train"]["trades"], 1);
        }
        let ipc = envelope["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|w| w.as_str())
            .find_map(|line| line.strip_prefix("bench_ipc_submit_ns="))
            .expect("missing IPC timing, rebuild velo")
            .parse::<u64>()
            .unwrap() as f64
            / 1e6;
        OptSample {
            wall: opt_ms,
            ipc,
            report,
        }
    };
    let first = run();
    assert_eq!(first.report["profile"]["parquet_decodes"], 1);
    let mut warm = Vec::new();
    for _ in 0..5 {
        let sample = run();
        assert_eq!(
            sample.report["profile"]["parquet_decodes"], 0,
            "warm run missed cache"
        );
        for key in ["jobs", "windows", "trials", "top_trials"] {
            assert_eq!(first.report[key], sample.report[key], "warm {key}");
        }
        warm.push(sample);
    }
    warm.sort_by(|a, b| a.wall.total_cmp(&b.wall));
    let hot = &warm[2];
    first.print("cold");
    hot.print("warm median of 5");
    let jobs = first.report["jobs"].as_u64().unwrap() as usize;
    let cores = sysinfo::System::physical_core_count().unwrap_or(jobs);
    let (cold_target, hot_target) = opt_targets(baseline.is_some(), jobs, cores);
    let cold_speedup = baseline_ms / first.wall;
    let hot_speedup = baseline_ms / hot.wall;
    println!(
        "[SLO velo strat bt opt ({TRIALS} trials)] jobs={jobs}, cores={cores}, serial={baseline_ms:.1}ms, cold={cold_speedup:.2}x (>= {cold_target:.2}x), warm={hot_speedup:.2}x (>= {hot_target:.2}x)"
    );
    assert!(
        cold_speedup >= cold_target && hot_speedup >= hot_target,
        "20-trial speedup below SLO"
    );
}

#[test]
fn opt_revalidates_replaced_parquet_with_unchanged_size_and_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.parquet");
    let from = 1_704_083_260_000i64;
    write_l2_levels_parquet(&path, 64, 20, from);
    let strategy = dir.path().join("idle");
    velo_command::test_project::write_test_strategy_project(
        &strategy,
        r#"import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
 params: { bias: {type:"integer",default:1,min:1,max:2} }, on_quote() {}
});"#,
    )
    .unwrap();
    let catalog = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/short-funding");
    let service = BenchService::new();
    let run = || {
        service
            .cli()
            .args(["strat", "bt", "opt"])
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
        velo_command::test_project::bt_error(&b).contains("history.parquet"),
        "{}",
        velo_command::test_project::bt_error(&b)
    );
}
