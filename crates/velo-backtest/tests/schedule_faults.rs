#![cfg(feature = "ts")]

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use nautilus_model::{
    data::{Data, QuoteTick},
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::Instrument,
    types::{Currency, Money, Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process::Command,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::watch;
use velo_backtest::{
    data::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder},
    execution::host::{
        BacktestHostHandle, BacktestRunConfig, MountedBacktestStrategy, MountedHandler,
    },
    in_process_ts::SyncDirectDriverFactory,
    replay::{DataBatch, HistoricalInputs, InMemoryDataSource, hyperliquid_simulated_venue_spec},
};
use velo_command::{
    protocol::BacktestState,
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine_core::{
    bridge::BridgeTelemetry, risk_guard::VeloRiskGuard, strategy_staging::stage_strategy_file,
};

fn l2(path: &Path) {
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        1030,
    )));
    let times = (60000i64..60515).collect::<Vec<_>>();
    for _ in &times {
        for px in ["100.0", "100.5"] {
            let side = levels.values();
            let level = side.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(px);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("2.00000");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(1);
            level.append(true);
            side.append(true);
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
fn cli_reports_overflow_and_excludes_failed_trials() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    l2(&root.join("bt.parquet"));
    fs::write(
        root.join("bt.ts"),
        r#"
        let n = 0;
        export default {
            params: { extra: { type:"integer", default:0 } },
            on_quote(c) {
                const count = ++n <= 512 ? 8 : (n === 513 ? c.params.extra : 0);
                for(let i=0; i<count; ++i)
                    c.trade.limit({side:"BUY",amount:"0.01",price:"100"});
            }
        }
    "#,
    )
    .unwrap();
    // Bind each invocation to this build's CLI and a dedicated daemon namespace.
    let exe = std::env::current_exe().unwrap();
    let bin = exe
        .ancestors()
        .find(|p| {
            matches!(
                p.file_name().and_then(|s| s.to_str()),
                Some("debug" | "release")
            )
        })
        .unwrap()
        .join(format!("velo{}", std::env::consts::EXE_SUFFIX));
    let command = || {
        let mut cmd = Command::new(&bin);
        cmd.current_dir(root).env(
            "VELO_IPC_NAMESPACE",
            format!("schedule-{}", std::process::id()),
        );
        cmd
    };
    let invoke = |mode: &str, param: &str| {
        let out = command()
            .args([
                "bt",
                mode,
                "--parquet",
                "bt.parquet",
                "--strategy",
                "bt.ts",
                "--from",
                "60000",
                "--to",
                "60515",
                "--chunk-frames",
                "64",
                "--submit-latency-ms",
                "1000",
                "--param",
                param,
                "--json",
            ])
            .output()
            .unwrap();
        let report: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|_| {
            let _ = command()
                .args(["stop", "--environment", "backtest"])
                .output();
            panic!("{out:?}")
        });
        eprintln!(
            "{mode} {param} exit={} status={} frames={} pending={} state={} error={} completed={} failed={}",
            out.status,
            report["status"],
            report["strategies"][0]["quotes_processed"],
            report["summary"]["pending_unsubmitted_commands"],
            report["strategies"][0]["state"],
            report["strategies"][0]["last_error"],
            report["completed_trials"],
            report["failed_trials"]
        );
        (out.status.success(), report)
    };
    let (ok, control) = invoke("run", "extra=0");
    let (bad, overflow) = invoke("run", "extra=1");
    let (all, failures) = invoke("opt", "extra=1,2,3");
    let (mixed, trials) = invoke("opt", "extra=0,1,2");
    let _ = command()
        .args(["stop", "--environment", "backtest"])
        .output()
        .unwrap();
    assert!(ok, "{control}");
    assert_eq!(control["strategies"][0]["quotes_processed"], 515);
    assert_eq!(control["summary"]["pending_unsubmitted_commands"], 4096);
    assert!(!bad, "{overflow}");
    assert_eq!(overflow["status"], "failed");
    assert_eq!(overflow["strategies"][0]["state"], "faulted");
    assert_eq!(overflow["strategies"][0]["quotes_processed"], 513);
    assert_eq!(overflow["summary"]["pending_unsubmitted_commands"], 0);
    assert!(
        overflow["strategies"][0]["last_error"]
            .as_str()
            .unwrap()
            .contains("4096")
    );
    assert!(!all);
    assert_eq!(failures["failed_trials"], 3);
    assert!(failures["top_trials"].as_array().unwrap().is_empty());
    assert!(mixed);
    assert_eq!(trials["completed_trials"], 1);
    assert_eq!(trials["failed_trials"], 2);
    assert_eq!(trials["top_trials"].as_array().unwrap().len(), 1);
    assert_eq!(trials["top_trials"][0]["params"]["extra"], "0");
    for report in [&failures, &trials] {
        for t in report["trials"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| t["status"] == "failed")
        {
            assert!(t["error"].as_str().unwrap().contains("4096"));
            assert!(t["train"].is_null());
        }
    }
}

fn initial(id: InstrumentId, version: String) -> StrategyStatus {
    StrategyStatus {
        metrics: None,
        name: "test".into(),
        instrument_id: Some(id),
        run_id: "test".into(),
        version,
        state: StrategyState::Starting,
        quotes_processed: 0,
        trades_processed: 0,
        book_updates_processed: 0,
        bars_processed: 0,
        market_events_dropped: 0,
        conflated_quotes: 0,
        bars_dropped: 0,
        candle_interval: None,
        recent_logs: Vec::new(),
        last_error: None,
        param_version: 1,
        params: BTreeMap::new(),
        param_schema: BTreeMap::new(),
        run_epoch: 1,
    }
}

fn reentrant(extra: usize, second_price: u64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lease.ts");
    fs::write(
        &path,
        r#"
        let btc=0, eth=0, denied=false;
        function buy(c,instrument,price) {
            c.trade.limit({instrument,side:"BUY",amount:"0.01",price:String(price)});
        }
        export default {
            roles:[{name:"btc",permission:"trade",inputs:["quote"]},
                   {name:"eth",permission:"trade",inputs:["quote"]}],
            on_quote(c,q) {
                if(q.instrument_id === c.roles.btc) {
                    if(++btc <= 2) buy(c,"btc",btc===1?101:SECOND);
                } else {
                    for(let i=0; i<8 && eth<4094; ++i,++eth) buy(c,"eth",99);
                }
            },
            on_order_event(c,e) {
                if (e.type==="OrderDenied" && !denied) {
                    denied=true;
                    c.log(e.reason);
                    for(let i=0;i<EXTRA;++i) buy(c,"eth",99);
                }
            }
        }
    "#
        .replace("SECOND", &second_price.to_string())
        .replace("EXTRA", &extra.to_string()),
    )
    .unwrap();
    let (staged, hash) = stage_strategy_file(&path, None).unwrap();
    let [btc, eth] = ["BTC-USD-PERP.HYPERLIQUID", "ETH-USD-PERP.HYPERLIQUID"].map(|s| {
        HyperliquidL2ParquetDecoder::perpetual(InstrumentId::from(s), 5)
            .unwrap()
            .instrument()
            .clone()
    });
    let (tx, rx) = watch::channel(initial(btc.id(), hash));
    let strategy_id = StrategyId::from("LEASE-001");
    let factory = SyncDirectDriverFactory::new_multi(
        staged,
        strategy_id,
        vec![("btc".into(), btc.clone()), ("eth".into(), eth.clone())],
        None,
        BTreeMap::new(),
        Default::default(),
        tx,
    );
    let quote = |id, ms: u64| {
        let ns = ms * 1_000_000;
        Data::Quote(QuoteTick::new(
            id,
            Price::from("100.0"),
            Price::from("100.5"),
            Quantity::from("2.00000"),
            Quantity::from("2.00000"),
            ns.into(),
            ns.into(),
        ))
    };
    let mut data = vec![quote(btc.id(), 60000), quote(btc.id(), 60001)];
    data.extend((64400..=64911).map(|ms| quote(eth.id(), ms)));
    data.push(quote(btc.id(), 65000));
    let source = InMemoryDataSource {
        market_streams: Some(
            [btc.id(), eth.id()]
                .into_iter()
                .map(|id| {
                    (
                        id,
                        HistoricalInputs {
                            quotes: true,
                            ..Default::default()
                        },
                    )
                })
                .collect(),
        ),
        instruments: vec![btc, eth],
        warmup_batches: Arc::default(),
        batches: Arc::new(vec![DataBatch {
            frames: data.len() as u64,
            first_time_ms: 60000,
            last_time_ms: 65000,
            data,
            ..Default::default()
        }]),
        funding: None,
        binding_ids: vec![],
        record_ledger: true,
        validator: None,
    };
    let risk = VeloRiskGuard::in_memory();
    let telemetry = BridgeTelemetry::default();
    let initial_balance = Money::new(10000.0, Currency::USDC());
    let mut venue = hyperliquid_simulated_venue_spec(initial_balance).unwrap();
    venue.latency_insert_ms = 1000;
    let cfg = BacktestRunConfig {
        job_id: 1,
        trader_id: TraderId::from("TRADER-BT"),
        venue: venue.venue,
        parquet_path: Default::default(),
        from_ms: 60000,
        to_ms: 65001,
        initial_balance,
        latency_ms: 0,
        chunk_frames: 64,
        risk_gate: risk.clone(),
        strategies: vec![MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Factory(Box::new(factory)),
            telemetry: telemetry.clone(),
        }],
    };
    let (status, snapshot) = BacktestHostHandle::spawn(venue, source, cfg)
        .unwrap()
        .finish();
    let st = rx.borrow();
    let gate = risk.status();
    let fault = telemetry.fault.lock().unwrap().clone();
    eprintln!(
        "extra={extra} price={second_price} host={:?} error={:?} state={:?} last={:?} logs={:?} fault={fault:?} pending={} reserved={} notional={} ledger={:?}",
        status.state,
        status.error,
        st.state,
        st.last_error,
        st.recent_logs,
        snapshot.summary.pending_unsubmitted_commands,
        gate.open_orders_count,
        gate.total_open_notional,
        snapshot.ledger
    );
    assert!(
        st.recent_logs
            .iter()
            .any(|s| s.contains("stale_dependency")),
        "{st:?}"
    );
    if extra == 2 {
        assert_eq!(status.state, BacktestState::Completed);
        assert_eq!(snapshot.summary.pending_unsubmitted_commands, 4096);
        assert_eq!(snapshot.fills.len(), 1);
        assert!(fault.is_none());
    } else {
        assert!(fault.unwrap().contains("4096"));
        assert!(snapshot.ledger.is_empty());
        assert!(snapshot.orders.is_empty() && snapshot.fills.is_empty());
        assert_eq!(snapshot.summary.pending_unsubmitted_commands, 0);
        assert_eq!(
            telemetry
                .pending_unsubmitted_commands
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(status.state, BacktestState::Failed);
        assert!(status.error.unwrap().contains("4096"));
        assert_eq!(st.state, StrategyState::Faulted);
        assert!(st.last_error.as_deref().unwrap().contains("4096"));
    }
    assert_eq!(gate.open_orders_count, 0);
    assert!(gate.total_open_notional.is_zero());
}

#[test]
fn reentrant_denial_at_capacity_dispatches_the_second_order() {
    reentrant(2, 101);
}
#[test]
fn reentrant_overflow_prevents_fill() {
    reentrant(3, 101);
}
#[test]
fn reentrant_overflow_prevents_resting_order() {
    reentrant(3, 98);
}
