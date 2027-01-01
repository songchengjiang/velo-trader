// SPDX-License-Identifier: LGPL-3.0-or-later
#![cfg(feature = "ts")]

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use nautilus_model::{
    data::{Data, QuoteTick},
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use parquet::arrow::ArrowWriter;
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
    replay::{
        BacktestDataSource, BacktestDataStream, DataBatch, HistoricalInputs, InMemoryDataSource,
        MarketStreams, hyperliquid_simulated_venue_spec,
    },
};
use velo_command::{
    protocol::BacktestState,
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine_core::{
    bridge::BridgeTelemetry, risk_guard::VeloRiskGuard, strategy_staging::stage,
};

fn l2(path: &Path, invalid: Option<usize>) {
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        1030,
    )));
    let times = (60000i64..60000 + invalid.unwrap_or(515) as i64).collect::<Vec<_>>();
    for row in 1..=times.len() {
        let bid = if invalid == Some(row) { "zzz" } else { "100.0" };
        for px in [bid, "100.5"] {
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
    l2(&root.join("bt.parquet"), None);
    velo_command::test_project::write_test_strategy_project(
        root.join("bt"),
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
    struct Shutdown(Command);
    impl Drop for Shutdown {
        fn drop(&mut self) {
            let _ = self.0.args(["stop", "--environment", "backtest"]).output();
        }
    }
    let shutdown = Shutdown(command());
    let invoke = |mode: &str, param: &str, chunk: &str, row: Option<usize>, jobs: &str| {
        let mut cmd = command();
        let parquet = row.map_or_else(
            || "bt.parquet".to_owned(),
            |r| {
                let name = format!("bad-{r}.parquet");
                l2(&root.join(&name), Some(r));
                name
            },
        );
        let to = (60000 + row.unwrap_or(515)).to_string();
        cmd.args([
            "strat",
            "bt",
            mode,
            "--parquet",
            &parquet,
            "--strategy",
            "bt",
            "--from",
            "60000",
            "--to",
            &to,
            "--chunk-frames",
            chunk,
            "--submit-latency-ms",
            "1000",
            "--param",
            param,
            "--json",
        ]);
        if mode == "opt" {
            cmd.args(["--jobs", jobs]);
        }
        let out = cmd.output().unwrap();
        let mut envelope = velo_command::test_project::bt_envelope(&out);
        let report = envelope["data"].take();
        eprintln!(
            "{mode} {param} jobs={jobs} exit={} status={} frames={} pending={} state={} error={} completed={} failed={}",
            out.status,
            report["status"],
            report["strategies"][0]["quotes_processed"],
            report["summary"]["pending_unsubmitted_commands"],
            report["strategies"][0]["state"],
            report["strategies"][0]["last_error"],
            report["completed_trials"],
            report["failed_trials"]
        );
        let error = envelope["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if row.is_some() {
            eprintln!("chunk={chunk} bad_row={row:?} error={error}");
        }
        (out.status.success(), report, error)
    };
    let (ok, control, _) = invoke("run", "extra=0", "64", None, "");
    let (bad, overflow, _) = invoke("run", "extra=1", "64", None, "");
    let optimizations = ["1", "2"].map(|jobs| {
        (
            invoke("opt", "extra=1,2,3", "64", None, jobs),
            invoke("opt", "extra=0,1,2", "64", None, jobs),
        )
    });
    let late = [("1", 514), ("64", 577)]
        .map(|(chunk, row)| invoke("run", "extra=1", chunk, Some(row), ""));
    let (early_ok, early, early_error) = invoke("run", "extra=1", "1", Some(513), "");
    drop(shutdown);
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
    assert!(
        !early_ok && early_error.contains("invalid replay row"),
        "{early_error}"
    );
    assert_eq!(early["strategies"][0]["quotes_processed"], 512);
    assert!(early["strategies"][0]["last_error"].is_null());
    for ((all, failures, _), (mixed, trials, _)) in optimizations {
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
    for (ok, report, err) in late {
        assert!(!ok);
        assert_eq!(report["status"], "failed");
        assert_eq!(report["summary"]["pending_unsubmitted_commands"], 0);
        let strategy = &report["strategies"][0];
        assert_eq!(strategy["quotes_processed"], 513);
        assert_eq!(strategy["state"], "faulted");
        let error = strategy["last_error"].as_str().unwrap();
        assert!(error.contains("4096") && err.contains(error), "{err}");
    }
}

fn initial(id: InstrumentId, version: String) -> StrategyStatus {
    StrategyStatus {
        metrics: None,
        name: "test".into(),
        instrument_id: Some(id.to_string()),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tail {
    EarlyError,
    LateError,
    TakeFault,
    Eof,
}

struct Quotes {
    btc: InstrumentAny,
    batch: Option<DataBatch>,
    tail: Tail,
    telemetry: BridgeTelemetry,
    watch: watch::Receiver<StrategyStatus>,
}

impl BacktestDataSource for Quotes {
    fn instrument(&self) -> &InstrumentAny {
        &self.btc
    }
    fn market_streams(&self) -> anyhow::Result<Option<MarketStreams>> {
        Ok(Some(
            [(
                self.btc.id(),
                HistoricalInputs {
                    quotes: true,
                    ..Default::default()
                },
            )]
            .into(),
        ))
    }
    fn funding(&self) -> anyhow::Result<Option<velo_venues_core::funding::FundingPlan>> {
        Ok(None)
    }
    fn open_stream(
        self: Box<Self>,
        _: &Path,
        _: u64,
        _: u64,
        _: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
        Ok(self)
    }
}

impl BacktestDataStream for Quotes {
    fn next_batch(&mut self) -> anyhow::Result<Option<DataBatch>> {
        if let Some(batch) = self.batch.take() {
            return Ok(Some(batch));
        }
        let state = self.watch.borrow();
        match self.tail {
            Tail::EarlyError => {
                assert_eq!(state.quotes_processed, 512);
                assert!(state.last_error.is_none());
                anyhow::bail!("earlier stream error");
            }
            Tail::LateError | Tail::TakeFault => {
                assert_eq!(state.quotes_processed, 513);
                assert_eq!(state.state, StrategyState::Faulted);
                assert!(state.last_error.as_deref().unwrap().contains("4096"));
                if self.tail == Tail::LateError {
                    anyhow::bail!("later stream error");
                }
                assert_eq!(
                    self.telemetry.fault.lock().unwrap().take(),
                    state.last_error
                );
            }
            Tail::Eof => {}
        }
        Ok(None)
    }
}

fn direct(
    telemetry: BridgeTelemetry,
    overflow: bool,
    tail: Tail,
    peer_first: Option<bool>,
) -> (u64, usize) {
    let btc = HyperliquidL2ParquetDecoder::default_btc_perp()
        .unwrap()
        .instrument()
        .clone();
    let dir = tempfile::tempdir().unwrap();
    let mount = |bad: bool, telemetry: BridgeTelemetry| {
        let strategy_id = StrategyId::from(if bad { "BAD-001" } else { "GOOD-002" });
        let path = dir.path().join(strategy_id.to_string());
        let script = if bad {
            r#"let n=0; export default {on_quote(c){
                const count = ++n <= 512 ? 8 : 1;
                for(let i=0;i<count;i++) c.trade.limit({side:"BUY",amount:"0.01",price:"100"});
            }}"#
        } else {
            r#"let n=0; export default {on_quote(c){
                if (++n === 1) c.trade.limit({side:"BUY",amount:"0.01",price:"101"});
            }}"#
        };
        velo_command::test_project::write_test_strategy_project(&path, script).unwrap();
        let (staged, hash) = stage_project(&path);
        let (tx, rx) = watch::channel(initial(btc.id(), hash));
        let factory = SyncDirectDriverFactory::new(
            staged,
            strategy_id,
            btc.clone(),
            None,
            BTreeMap::new(),
            Default::default(),
            tx,
        );
        (
            MountedBacktestStrategy {
                strategy_id,
                handler: MountedHandler::Factory(Box::new(factory)),
                telemetry,
            },
            rx,
        )
    };
    let (primary, rx) = mount(overflow, telemetry.clone());
    let mut strategies = vec![primary];
    let peer = peer_first.map(|first| {
        let (peer, rx) = mount(
            false,
            BridgeTelemetry {
                fault: telemetry.fault.clone(),
                ..Default::default()
            },
        );
        strategies.insert(usize::from(!first), peer);
        rx
    });
    let last = if tail == Tail::EarlyError {
        60511
    } else if tail == Tail::Eof {
        61000
    } else {
        60512
    };
    let data: Vec<_> = (60000u64..=last)
        .filter(|&ms| ms < 60515 || ms == 61000)
        .map(|ms| {
            let ts = (ms * 1_000_000).into();
            Data::Quote(QuoteTick::new(
                btc.id(),
                Price::from("100.0"),
                Price::from("100.5"),
                Quantity::from("2.00000"),
                Quantity::from("2.00000"),
                ts,
                ts,
            ))
        })
        .collect();
    let source = Quotes {
        btc,
        batch: Some(DataBatch {
            frames: data.len() as u64,
            first_time_ms: 60000,
            last_time_ms: last,
            data,
            ..Default::default()
        }),
        tail,
        telemetry: telemetry.clone(),
        watch: rx.clone(),
    };
    let initial_balance = Money::new(10000.0, Currency::USDC());
    let mut venue = hyperliquid_simulated_venue_spec(initial_balance).unwrap();
    venue.latency_insert_ms = 1000;
    let cfg = BacktestRunConfig {
        job_id: 1,
        trader_id: TraderId::from("TRADER-BT"),
        venue: venue.venue,
        parquet_path: Default::default(),
        from_ms: 60000,
        to_ms: 61001,
        initial_balance,
        latency_ms: 0,
        chunk_frames: 64,
        risk_gate: VeloRiskGuard::in_memory(),
        strategies,
    };
    let host = BacktestHostHandle::spawn(venue, source, cfg).unwrap();
    let subscriber = host.subscribe_status();
    let (status, snapshot) = host.finish();
    let state = rx.borrow();
    let callbacks = peer.as_ref().unwrap_or(&rx).borrow().quotes_processed;
    eprintln!(
        "tail={tail:?} overflow={overflow} peer_first={peer_first:?} host={:?} subscriber={:?} error={:?} primary={:?} last={:?} callbacks={callbacks} fills={}",
        status.state,
        subscriber.borrow().state,
        status.error,
        state.state,
        state.last_error,
        snapshot.fills.len()
    );
    assert_eq!(subscriber.borrow().state, status.state);
    assert_eq!(subscriber.borrow().error, status.error);
    if tail == Tail::EarlyError {
        assert_eq!(status.state, BacktestState::Failed);
        assert_eq!(status.error.as_deref(), Some("earlier stream error"));
        assert_eq!(state.state, StrategyState::Stopped);
        assert!(state.last_error.is_none());
    } else if overflow {
        assert_eq!(state.state, StrategyState::Faulted);
        assert_eq!(state.quotes_processed, 513);
        assert!(state.last_error.as_deref().unwrap().contains("4096"));
        assert_eq!(status.state, BacktestState::Failed);
        assert_eq!(status.error, state.last_error);
    } else {
        assert_eq!(status.state, BacktestState::Completed);
        assert_eq!(state.state, StrategyState::Stopped);
    }
    if let Some(peer) = peer {
        assert_eq!(peer.borrow().state, StrategyState::Stopped);
        assert!(peer.borrow().last_error.is_none());
    }
    (callbacks, snapshot.fills.len())
}

#[test]
fn earlier_stream_error_is_preserved() {
    direct(Default::default(), true, Tail::EarlyError, None);
}
#[test]
fn overflow_survives_later_stream_error() {
    direct(Default::default(), true, Tail::LateError, None);
}
#[test]
fn the_public_fault_is_not_the_source_of_the_strategy_error() {
    let telemetry = BridgeTelemetry::default();
    *telemetry.fault.lock().unwrap() = Some("another binding".into());
    direct(telemetry, true, Tail::LateError, None);
}
#[test]
fn overflow_survives_consuming_public_telemetry_at_eof() {
    direct(Default::default(), true, Tail::TakeFault, None);
}
#[test]
fn next_ts_run_ignores_a_previous_overflow() {
    let telemetry = BridgeTelemetry::default();
    let control = direct(Default::default(), false, Tail::Eof, None);
    assert_eq!(control, (516, 1));
    direct(telemetry.clone(), true, Tail::Eof, None);
    let original = telemetry.fault.lock().unwrap().clone();
    assert!(original.is_some());
    let reused = direct(telemetry.clone(), false, Tail::Eof, None);
    assert_eq!(telemetry.fault.lock().unwrap().clone(), original);
    assert_eq!(reused, control);
}
#[test]
fn healthy_ts_peer_sharing_fault_is_independent_of_mount_order() {
    let outcomes =
        [false, true].map(|first| direct(Default::default(), true, Tail::Eof, Some(first)));
    assert_eq!(outcomes, [(516, 1); 2]);
}

fn reentrant(extra: usize, second_price: u64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lease");
    velo_command::test_project::write_test_strategy_project(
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
    let (staged, hash) = stage_project(&path);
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

fn stage_project(
    root: &std::path::Path,
) -> (velo_engine_core::strategy_staging::StagedStrategy, String) {
    let bundle = velo_command::test_project::bundle(root);
    (stage(&bundle).unwrap(), bundle.expected_sha256)
}
