use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::mpsc,
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use nautilus_model::{identifiers::StrategyId, instruments::Instrument};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use tokio::{sync::oneshot, task::LocalSet};
use velo_command::{
    dsl::compile,
    ipc::{Endpoint, connect},
    protocol::ReplayState,
};
use velo_venues::VenueRegistry;
use velod::{
    backtest_host::{MountedBacktestStrategy, MountedHandler},
    bridge::{
        BacktestStepHandler, BacktestStepInput, BacktestStepOutput, BridgeSubscriptions,
        BridgeTelemetry, BufferedStrategyCommand,
    },
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
};

use super::*;
use crate::reporting::Reporter;

fn replay_request(expression: impl Into<String>) -> Request {
    Request {
        expression: expression.into(),
        instrument: None,
        workdir: None,
    }
}

fn write_replay_fixture(path: &Path) {
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        6,
    )));
    for _ in 0..3 {
        for price in ["50000.0", "50001.0"] {
            let side = levels.values();
            let level = side.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(price);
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
        (
            "time",
            Arc::new(Int64Array::from(vec![1000, 1001, 60_000])) as _,
        ),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

struct ReplayStopFixture {
    instrument: InstrumentAny,
    entry: Option<CompiledCommand>,
    on_stop: Option<oneshot::Sender<()>>,
    complete_stop: mpsc::Receiver<()>,
}

impl BacktestStepHandler for ReplayStopFixture {
    fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
        let Some(entry) = self.entry.take() else {
            return BacktestStepOutput::default();
        };
        let ctx = PlanContext {
            trader_id: "TRADER-REPLAY".into(),
            strategy_id: "REPLAY-STOP-TEST".into(),
            instrument: &self.instrument,
            quote: input.quote,
            mark_price: None,
            available_quote_balance: Some(Decimal::from(10_000)),
            open_position_qty: None,
            ts_init: input.ts_event_ns.into(),
        };
        let PlannedSubmission::Single {
            order,
            params,
            risk,
        } = OrderPlanner::plan(&entry, &ctx).unwrap()
        else {
            panic!("expected a single simulated market order");
        };
        BacktestStepOutput {
            commands: vec![BufferedStrategyCommand::SubmitOrder {
                order,
                position_id: None,
                params,
                risk,
            }],
            faulted: None,
        }
    }

    fn on_finish(&mut self, _events: Vec<velo_command::strategy::StrategyExecutionEvent>) {
        self.on_stop.take().unwrap().send(()).unwrap();
        self.complete_stop.recv_timeout(FRAME_TIMEOUT).unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn replay_stop_reply_cannot_restore_a_job_after_input_changes() {
    LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let original = dir.path().join("original.parquet");
            let replacement = dir.path().join("replacement.parquet");
            write_replay_fixture(&original);
            std::fs::copy(&original, &replacement).unwrap();

            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let registry = Arc::new(VenueRegistry::with_defaults());
            let environment = Environment::Replay;
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reports.clone(), None, None).unwrap());
            let backend = LocalBackend::Historical(jobs.clone());
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment,
                jobs: jobs.clone(),
            }));
            let smart_orders = Rc::new(SmartOrderManager::new());
            let instrument = jobs.resolve_instrument("BTC").unwrap();
            let input_command = |path: &Path| {
                format!(
                    "replay input \"{}\" from 1000 to 61000 speed 1",
                    path.display()
                )
            };
            let dispatch_permits = Semaphore::new(MAX_CONNECTIONS);
            let dispatch_info = RefCell::new(DaemonInfo {
                pid: std::process::id(),
                environment,
                execute_enabled: false,
                offline: false,
                book_feed: "l2Book".into(),
                log_path: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
                ws_action_inflight: None,
                db_health: None,
            });
            let (_dispatch_accepting, dispatch_stop_rx) = watch::channel(());
            let dispatch = |expression: String| {
                let mut stop_rx = dispatch_stop_rx.clone();
                let reports_ref = &reports;
                let backend_ref = &backend;
                let supervisor_ref = &supervisor;
                let smart_orders_ref = &smart_orders;
                let permits_ref = &dispatch_permits;
                let info_ref = &dispatch_info;
                async move {
                    dispatch_request(
                        replay_request(expression),
                        None,
                        environment,
                        backend_ref,
                        supervisor_ref,
                        smart_orders_ref,
                        permits_ref,
                        info_ref,
                        reports_ref,
                        &mut stop_rx,
                        None,
                    )
                    .await
                }
            };
            let (at_stop, entered_stop) = oneshot::channel();
            let (complete_stop, finish_signal) = mpsc::channel();
            jobs.mount_strategy(MountedBacktestStrategy {
                strategy_id: StrategyId::from("REPLAY-STOP-TEST"),
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id: instrument.id(),
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                    handler: Box::new(ReplayStopFixture {
                        instrument,
                        entry: Some(compile("buy 0.1").unwrap()),
                        on_stop: Some(at_stop),
                        complete_stop: finish_signal,
                    }),
                },
                telemetry: BridgeTelemetry::default(),
                activation_gate: velod::bridge::MountActivationGate::committed(),
            })
            .await
            .unwrap();
            dispatch(input_command(&original)).await.unwrap();
            dispatch("replay start".to_owned()).await.unwrap();
            timeout(FRAME_TIMEOUT, async {
                loop {
                    if jobs.latest_snapshot().await.positions.len() == 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                jobs.latest_snapshot().await.positions[0]
                    .quantity
                    .as_decimal(),
                Decimal::new(1, 1)
            );

            let endpoint = Endpoint::with_namespace(
                environment,
                &format!("replay-switch-{}", std::process::id()),
            )
            .unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let (_accepting, stop_accepting) = watch::channel(());
            let (ipc_shutdown_tx, _ipc_shutdown_rx) = watch::channel(false);
            let test_info = RefCell::new(DaemonInfo {
                pid: std::process::id(),
                environment,
                execute_enabled: true,
                offline: false,
                book_feed: "l2Book".into(),
                log_path: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
                ws_action_inflight: None,
                db_health: None,
            });
            let smart_orders = Rc::new(SmartOrderManager::new());
            let command_permits = Semaphore::new(MAX_CONNECTIONS);
            let (stop_client, stop_server) = tokio::join!(connect(&endpoint), listener.accept());
            let mut stop_client = stop_client.unwrap();
            write_frame(&mut stop_client, &replay_request("replay stop"))
                .await
                .unwrap();
            let stop = serve(
                stop_server.unwrap(),
                environment,
                &backend,
                &reports,
                &supervisor,
                &smart_orders,
                &test_info,
                &command_permits,
                ipc_shutdown_tx.clone(),
                stop_accepting.clone(),
            );
            tokio::pin!(stop);
            tokio::select! {
                () = &mut stop => panic!("stop completed before its strategy finished"),
                result = timeout(FRAME_TIMEOUT, entered_stop) => result.unwrap().unwrap(),
            }
            complete_stop.send(()).unwrap();

            // Let the engine publish its terminal status while the old IPC request is suspended.
            let old_job_id = timeout(FRAME_TIMEOUT, async {
                loop {
                    let (_, result) = dispatch("replay status".to_owned()).await.unwrap();
                    if let Some(ExchangeResult::ReplayStatus(status)) = result.exchange
                        && status.state == ReplayState::Stopped
                    {
                        break status.job_id.unwrap();
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();

            let (input_client, input_server) = tokio::join!(connect(&endpoint), listener.accept());
            let mut input_client = input_client.unwrap();
            let input = serve(
                input_server.unwrap(),
                environment,
                &backend,
                &reports,
                &supervisor,
                &smart_orders,
                &test_info,
                &command_permits,
                ipc_shutdown_tx,
                stop_accepting,
            );
            let ((), changed) = tokio::join!(input, async {
                write_frame(
                    &mut input_client,
                    &replay_request(input_command(&replacement)),
                )
                .await
                .unwrap();
                read_frame::<_, Reply>(&mut input_client)
                    .await
                    .unwrap()
                    .unwrap()
            });
            let Reply::CommandResult { result, .. } = changed else {
                panic!("{changed:?}")
            };
            let Some(ExchangeResult::ReplayStatus(status)) = result.exchange else {
                panic!("{result:?}")
            };
            assert_eq!(status.state, ReplayState::Ready);

            stop.await;
            let stopped: Reply = read_frame(&mut stop_client).await.unwrap().unwrap();
            let Reply::CommandResult { result, .. } = stopped else {
                panic!("{stopped:?}")
            };
            let Some(ExchangeResult::ReplayStatus(status)) = result.exchange else {
                panic!("{result:?}")
            };
            assert_eq!(status.state, ReplayState::Stopped);
            assert_eq!(status.job_id, Some(old_job_id));

            let (_, status) = dispatch("replay status".to_owned()).await.unwrap();
            let (_, positions) = dispatch("query positions".to_owned()).await.unwrap();
            let Some(ExchangeResult::ReplayStatus(status)) = status.exchange else {
                panic!("{status:?}")
            };
            let Some(ExchangeResult::Positions(positions)) = positions.exchange else {
                panic!("{positions:?}")
            };
            assert_eq!(
                (status.state, status.job_id, positions.len()),
                (ReplayState::Ready, None, 0)
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn daemon_info_and_shutdown_succeed_under_32_in_flight_dsl_commands_without_starvation() {
    LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let fixture_path = dir.path().join("saturate.parquet");
            write_replay_fixture(&fixture_path);

            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let registry = Arc::new(VenueRegistry::with_defaults());
            let environment = Environment::Replay;
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reports.clone(), None, None).unwrap());
            let instrument = jobs.resolve_instrument("BTC").unwrap();
            let (at_stop, entered_stop) = oneshot::channel();
            let (complete_stop, finish_signal) = mpsc::channel();
            jobs.mount_strategy(MountedBacktestStrategy {
                strategy_id: StrategyId::from("REPLAY-SATURATE-TEST"),
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id: instrument.id(),
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                    handler: Box::new(ReplayStopFixture {
                        instrument,
                        entry: Some(compile("buy 0.1").unwrap()),
                        on_stop: Some(at_stop),
                        complete_stop: finish_signal,
                    }),
                },
                telemetry: BridgeTelemetry::default(),
                activation_gate: velod::bridge::MountActivationGate::committed(),
            })
            .await
            .unwrap();

            let backend = LocalBackend::Historical(Arc::clone(&jobs));
            let endpoint = Endpoint::with_namespace(
                environment,
                &format!("local-saturate-32-{}", std::process::id()),
            )
            .unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let expected_info = DaemonInfo {
                pid: std::process::id(),
                environment,
                execute_enabled: false,
                offline: false,
                book_feed: "l2Book".into(),
                log_path: Some("velod-replay.log".into()),
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                max_order_submit_rate: Some("100/00:00:01".into()),
                max_order_modify_rate: Some("100/00:00:01".into()),
                ws_action_inflight: None,
                db_health: None,
            };

            let server = tokio::task::spawn_local({
                let info = expected_info.clone();
                let backend = backend.clone();
                async move {
                    run(
                        &mut listener,
                        environment,
                        std::future::pending(),
                        backend,
                        reports,
                        info,
                    )
                    .await
                }
            });

            // Start the replay job and wait until the strategy opens its position so `replay stop`
            // blocks inside `ReplayStopFixture::on_finish`.
            for expr in [
                format!(
                    "replay input \"{}\" from 1000 to 61000 speed 1",
                    fixture_path.display()
                ),
                "replay start".to_owned(),
            ] {
                let mut client = connect(&endpoint).await.unwrap();
                write_frame(&mut client, &replay_request(expr))
                    .await
                    .unwrap();
                let reply: Reply = timeout(FRAME_TIMEOUT, read_frame(&mut client))
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(matches!(reply, Reply::CommandResult { .. }), "{reply:?}");
            }
            timeout(FRAME_TIMEOUT, async {
                loop {
                    if jobs.latest_snapshot().await.positions.len() == 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();

            // Saturate ALL 32 DSL `command_permits` with 32 real in-flight `replay stop` requests.
            let mut in_flight = Vec::with_capacity(MAX_CONNECTIONS);
            for _ in 0..MAX_CONNECTIONS {
                let mut client = connect(&endpoint).await.unwrap();
                write_frame(&mut client, &replay_request("replay stop"))
                    .await
                    .unwrap();
                in_flight.push(client);
            }
            timeout(FRAME_TIMEOUT, entered_stop).await.unwrap().unwrap();
            // Let all 32 spawned local tasks read their frame and acquire all 32 command permits.
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }

            // Overflow DSL requests (more than the 8 reserved control slots) must fail fast with
            // `too_many_requests` rather than occupying reserved control slots.
            for _ in 0..(MAX_CONTROL_CONNECTIONS + 4) {
                let mut overflow = connect(&endpoint).await.unwrap();
                write_frame(&mut overflow, &replay_request("query instruments"))
                    .await
                    .unwrap();
                let reply: Reply = timeout(FRAME_TIMEOUT, read_frame(&mut overflow))
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let Reply::CommandError { error } = reply else {
                    panic!("expected too_many_requests under 32 occupied permits, got {reply:?}");
                };
                assert_eq!(error.code, "too_many_requests");
            }

            // DaemonInfo must still succeed promptly while all 32 DSL permits remain occupied.
            let mut info_client = connect(&endpoint).await.unwrap();
            write_frame(
                &mut info_client,
                &IpcRequest::Control(ControlRequest::DaemonInfo),
            )
            .await
            .unwrap();
            let info_reply: Reply = timeout(FRAME_TIMEOUT, read_frame(&mut info_client))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Reply::DaemonInfo { info } = info_reply else {
                panic!("expected daemon_info reply, got {info_reply:?}");
            };
            assert_eq!(info, expected_info);

            // Shutdown must also be admitted and acknowledge immediately while all 32 DSL permits
            // are occupied.
            let mut shutdown_client = connect(&endpoint).await.unwrap();
            write_frame(
                &mut shutdown_client,
                &IpcRequest::Control(ControlRequest::Shutdown),
            )
            .await
            .unwrap();
            let ack: Reply = timeout(FRAME_TIMEOUT, read_frame(&mut shutdown_client))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(ack, Reply::ShutdownAck));

            // Release the blocked strategy finish so the 32 in-flight commands complete and drain.
            complete_stop.send(()).unwrap();
            let run_result = timeout(FRAME_TIMEOUT, server).await.unwrap().unwrap();
            assert!(run_result.is_ok(), "{run_result:?}");
            drop((in_flight, info_client, shutdown_client));
        })
        .await;
}

#[test]
fn effective_daemon_info_reads_live_risk_gate_settings() {
    let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let registry = VenueRegistry::with_defaults();
    let venue = registry.default_venue();
    let host = velod::live_host::LiveNodeHost::build_paper_with_rates(
        &registry,
        nautilus_model::identifiers::TraderId::from("TRADER-PAPER"),
        venue,
        nautilus_model::types::Money::from("100000 USDC"),
        true,
        None,
        Some(Decimal::from(2500)),
        Some(Decimal::from(10_000)),
        Some("100/00:00:01"),
        Some("100/00:00:01"),
    )
    .unwrap();
    let base = RefCell::new(DaemonInfo {
        pid: 123,
        environment: Environment::Paper,
        execute_enabled: false,
        offline: true,
        book_feed: "l2Book".into(),
        log_path: None,
        // Deliberately unset in static base to verify dynamic RiskAdmissionGate lookup.
        max_order_notional: None,
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        max_order_submit_rate: Some("100/00:00:01".into()),
        max_order_modify_rate: Some("100/00:00:01".into()),
        ws_action_inflight: None,
        db_health: None,
    });
    let effective = effective_daemon_info(
        &base,
        &LocalBackend::Live {
            state: new_shared_live_state(host.ctx.clone(), true, Some(24)),
            hot_swap: None,
        },
    );
    assert!(!effective.execute_enabled);
    assert_eq!(effective.ws_action_inflight, None);
    assert_eq!(
        effective.execution_mode(),
        velo_command::protocol::DaemonExecutionMode::Simulated
    );
    assert_eq!(effective.max_order_notional, Some(Decimal::from(2500)));
    assert_eq!(effective.max_market_exposure, Some(Decimal::from(10_000)));
    assert_eq!(effective.db_health, None);
}

#[test]
fn readonly_instrument_query_prefers_its_symbol_to_session_selection() {
    use nautilus_model::identifiers::{AccountId, TraderId};

    let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&runtime, async {
        let registry = VenueRegistry::with_defaults();
        let host = velod::live_host::LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-TESTNET"),
            registry.default_venue(),
            AccountId::from("HYPERLIQUID-001"),
            false,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(5))
            .await
            .unwrap();

        for (expr, selected, expected) in [
            ("query instrument BTC", None, Ok("BTC")),
            ("query instrument btc", None, Ok("BTC")),
            ("query instrument BTC", Some("ETH"), Ok("BTC")),
            ("query instrument", Some("ETH"), Ok("ETH")),
            ("query instrument", None, Err("instrument_required")),
            ("query quote", None, Err("instrument_required")),
            ("query instrument missing", None, Err("unknown_instrument")),
            (
                "query instrument missing",
                Some("ETH"),
                Err("unknown_instrument"),
            ),
        ] {
            let command = crate::command::compile_result(expr).unwrap();
            let reply = dispatch_readonly_live(&ctx, command, Environment::Testnet, selected).await;
            match expected {
                Ok(symbol) => {
                    let (false, result) = reply.unwrap() else {
                        panic!("{expr} must be a read-only query");
                    };
                    let Some(ExchangeResult::Instrument(info)) = result.exchange else {
                        panic!("{expr} must return instrument data");
                    };
                    assert_eq!(info.symbol, symbol, "{expr}");
                    assert_eq!(
                        info.instrument.to_string(),
                        format!("{symbol}-USD-PERP.HYPERLIQUID"),
                        "{expr}"
                    );
                }
                Err(code) => assert_eq!(reply.unwrap_err().code, code, "{expr}"),
            }
        }
        hosted.stop_and_dispose().await.unwrap();
    });
}

// =========================================================================
// Dedicated LocalSet Hot-Swap Test Suite (PR UX-1)
// =========================================================================

mod hot_swap_tests {
    use std::{
        collections::VecDeque,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use nautilus_model::{
        data::QuoteTick,
        identifiers::{AccountId, TraderId, Venue},
        types::{Price, Quantity},
    };
    use velo_command::{
        protocol::{DEFAULT_ORDER_RATE_LIMIT, ExchangeResult},
        strategy::StrategyState,
    };
    use velo_venues::{
        BookFeedMode, VenueCredentials, VenueEnvironment, VenueError, VenueExtension,
        VenueLiveOptions, VenueRegistry, VenueResult,
    };
    use velod::{
        intent_db::VeloIntentDatabase,
        live_host::{LiveNodeHost, LiveNodeHostConfig},
    };

    use super::*;

    static NEXT_HOT_SWAP_NS: AtomicUsize = AtomicUsize::new(0);

    fn next_ns(prefix: &str) -> String {
        format!(
            "ux1-{prefix}-{}-{}",
            std::process::id(),
            NEXT_HOT_SWAP_NS.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn test_credentials() -> VenueCredentials {
        VenueCredentials {
            api_key: None,
            api_secret: format!("0x{}", "1".repeat(64)),
            account_address: Some("0x0000000000000000000000000000000000000001".to_owned()),
            vault_address: None,
        }
    }

    struct TestFactoryControls {
        creds_available: AtomicBool,
        db_guard_fail: AtomicBool,
        fail_exec_startup: AtomicBool,
        early_exit_exec: AtomicBool,
        fail_ro_build: AtomicBool,
        exec_build_count: AtomicUsize,
        ro_build_count: AtomicUsize,
        startup_timeout_ms: std::sync::atomic::AtomicU64,
    }

    impl Default for TestFactoryControls {
        fn default() -> Self {
            Self {
                creds_available: AtomicBool::new(true),
                db_guard_fail: AtomicBool::new(false),
                fail_exec_startup: AtomicBool::new(false),
                early_exit_exec: AtomicBool::new(false),
                fail_ro_build: AtomicBool::new(false),
                exec_build_count: AtomicUsize::new(0),
                ro_build_count: AtomicUsize::new(0),
                startup_timeout_ms: std::sync::atomic::AtomicU64::new(5_000),
            }
        }
    }

    struct TestLiveHostFactory {
        registry: Arc<VenueRegistry>,
        db_path: PathBuf,
        controls: Arc<TestFactoryControls>,
    }

    impl LiveHostFactory for TestLiveHostFactory {
        fn load_credentials(
            &self,
            environment: Environment,
        ) -> Result<VenueCredentials, CommandError> {
            if !self.controls.creds_available.load(Ordering::Acquire) {
                let code = match environment {
                    Environment::Mainnet => "mainnet_execution_init_failed",
                    _ => "testnet_execution_init_failed",
                };
                return Err(CommandError::new(
                    code,
                    "Set HYPERLIQUID_TESTNET_PK before connecting",
                ));
            }
            Ok(test_credentials())
        }

        fn open_intent_db(
            &self,
            _environment: Environment,
        ) -> Result<Option<VeloIntentDatabase>, CommandError> {
            if self.controls.db_guard_fail.load(Ordering::Acquire) {
                return Err(CommandError::new(
                    "legacy_intent_db_migration_required",
                    "found legacy testnet intent database",
                ));
            }
            let venue = self.registry.default_venue();
            let account_id = AccountId::from(format!("{venue}-001").as_str());
            let db = VeloIntentDatabase::open(&self.db_path, Environment::Testnet, account_id)
                .map_err(|err| CommandError::new(err.code(), err.to_string()))?;
            Ok(Some(db))
        }

        fn build_host(&self, req: LiveHostBuildRequest) -> Result<LiveNodeHost, CommandError> {
            let venue = self.registry.default_venue();
            let trader_id = TraderId::from(match req.environment {
                Environment::Mainnet => "TRADER-MAINNET",
                _ => "TRADER-TESTNET",
            });
            let account_id = AccountId::from(format!("{venue}-001").as_str());

            if req.connect_execution {
                self.controls
                    .exec_build_count
                    .fetch_add(1, Ordering::AcqRel);
                if self.controls.early_exit_exec.load(Ordering::Acquire) {
                    return LiveNodeHost::build_early_exit_live_for_test(
                        &self.registry,
                        trader_id,
                        venue,
                        account_id,
                        true,
                        None,
                        req.preopened_intent_db,
                        req.max_order_notional,
                        req.max_market_exposure,
                        req.clear_risk_limits,
                        req.defer_risk_limit_commit,
                        Some(&req.max_order_submit_rate),
                        Some(&req.max_order_modify_rate),
                        "injected early auth failure".to_owned(),
                    )
                    .map_err(|e| {
                        CommandError::new("testnet_execution_init_failed", e.to_string())
                    });
                }
                if self.controls.fail_exec_startup.load(Ordering::Acquire) {
                    // Build a real execution host backed by SQLite + DbFileLock pointing at an
                    // unreachable loopback port so `wait_until_ready` stalls/times out or aborts on
                    // shutdown, exercising real rollback & DbFileLock release.
                    let venue_env = match req.environment {
                        Environment::Mainnet => VenueEnvironment::Mainnet,
                        _ => VenueEnvironment::Testnet,
                    };
                    let cfg = LiveNodeHostConfig {
                        trader_id,
                        venue,
                        venue_env,
                        account_id,
                        credentials: req.credentials,
                        live_options: VenueLiveOptions {
                            environment: venue_env,
                            account_id: Some(account_id),
                            connect_execution: true,
                            ws_action_limit: req.ws_action_inflight,
                            book_feed: req.book_feed,
                            base_url_http: Some("http://127.0.0.1:1".to_owned()),
                            base_url_ws: Some("ws://127.0.0.1:1".to_owned()),
                            ..VenueLiveOptions::default()
                        },
                        intent_db_path: None,
                        preopened_intent_db: req.preopened_intent_db,
                        max_order_notional: req.max_order_notional,
                        max_market_exposure: req.max_market_exposure,
                        max_account_exposure: req.max_account_exposure,
                        max_adverse_price_bps: req.max_adverse_price_bps,
                        max_spread_bps: req.max_spread_bps,
                        clear_risk_limits: req.clear_risk_limits,
                        defer_risk_limit_commit: req.defer_risk_limit_commit,
                        max_order_submit_rate: Some(req.max_order_submit_rate),
                        max_order_modify_rate: Some(req.max_order_modify_rate),
                    };
                    return LiveNodeHost::build(&self.registry, cfg).map_err(|e| {
                        CommandError::new("testnet_execution_init_failed", e.to_string())
                    });
                }
            } else {
                self.controls.ro_build_count.fetch_add(1, Ordering::AcqRel);
                if self.controls.fail_ro_build.load(Ordering::Acquire) {
                    return Err(CommandError::new(
                        "readonly_build_failed",
                        "simulated read-only rebuild failure",
                    ));
                }
            }

            LiveNodeHost::build_offline_live_for_test(
                &self.registry,
                trader_id,
                venue,
                account_id,
                req.connect_execution,
                None,
                req.preopened_intent_db,
                req.max_order_notional,
                req.max_market_exposure,
                req.clear_risk_limits,
                req.defer_risk_limit_commit,
                Some(&req.max_order_submit_rate),
                Some(&req.max_order_modify_rate),
            )
            .map_err(|e| CommandError::new("testnet_execution_init_failed", e.to_string()))
        }

        fn startup_timeout(&self) -> Duration {
            Duration::from_millis(self.controls.startup_timeout_ms.load(Ordering::Acquire))
        }
    }

    async fn send_ipc_cmd_with_mode(
        endpoint: &Endpoint,
        expr: &str,
        expected_execute_mode: Option<bool>,
    ) -> Reply {
        use velo_command::protocol::GuardedCommandRequest;

        let mut client = connect(endpoint).await.unwrap();
        let req = Request {
            expression: expr.to_owned(),
            instrument: None,
            workdir: None,
        };
        let wire = match expected_execute_mode {
            Some(expected) => IpcRequest::GuardedCommand(GuardedCommandRequest {
                guarded_command: req,
                expected_execute_mode: expected,
            }),
            None => IpcRequest::Command(req),
        };
        write_frame(&mut client, &wire).await.unwrap();
        timeout(Duration::from_secs(10), read_frame::<_, Reply>(&mut client))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    async fn send_ipc_cmd(endpoint: &Endpoint, expr: &str) -> Reply {
        send_ipc_cmd_with_mode(endpoint, expr, None).await
    }

    async fn send_ipc_cmd_with_instrument(
        endpoint: &Endpoint,
        expr: &str,
        instrument: Option<&str>,
    ) -> Reply {
        let mut client = connect(endpoint).await.unwrap();
        let req = Request {
            expression: expr.to_owned(),
            instrument: instrument.map(ToOwned::to_owned),
            workdir: None,
        };
        write_frame(&mut client, &IpcRequest::Command(req))
            .await
            .unwrap();
        timeout(Duration::from_secs(5), read_frame(&mut client))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    async fn query_info_reply(endpoint: &Endpoint) -> Reply {
        let mut client = connect(endpoint).await.unwrap();
        write_frame(
            &mut client,
            &IpcRequest::Control(ControlRequest::DaemonInfo),
        )
        .await
        .unwrap();
        timeout(Duration::from_secs(5), read_frame::<_, Reply>(&mut client))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    async fn query_info(endpoint: &Endpoint) -> DaemonInfo {
        let reply = query_info_reply(endpoint).await;
        let Reply::DaemonInfo { info } = reply else {
            panic!("expected DaemonInfo, got {reply:?}");
        };
        info
    }

    async fn send_shutdown(endpoint: &Endpoint) {
        let mut client = connect(endpoint).await.unwrap();
        write_frame(&mut client, &IpcRequest::Control(ControlRequest::Shutdown))
            .await
            .unwrap();
        let reply = timeout(Duration::from_secs(5), read_frame::<_, Reply>(&mut client))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(reply, Reply::ShutdownAck), "{reply:?}");
    }

    fn default_presets() -> LiveConnectionPresets {
        LiveConnectionPresets {
            ws_action_inflight: 24,
            max_order_notional: Some(Decimal::from(1000)),
            max_market_exposure: Some(Decimal::from(5000)),
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            max_order_submit_rate: DEFAULT_ORDER_RATE_LIMIT.to_owned(),
            max_order_modify_rate: DEFAULT_ORDER_RATE_LIMIT.to_owned(),
            book_feed: BookFeedMode::Snapshot,
        }
    }

    fn initial_daemon_info(env: Environment, presets: &LiveConnectionPresets) -> DaemonInfo {
        DaemonInfo {
            pid: std::process::id(),
            environment: env,
            execute_enabled: false,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: presets.max_order_notional,
            max_market_exposure: presets.max_market_exposure,
            max_account_exposure: presets.max_account_exposure,
            max_adverse_price_bps: presets.max_adverse_price_bps,
            max_spread_bps: presets.max_spread_bps,
            max_order_submit_rate: Some(presets.max_order_submit_rate.clone()),
            max_order_modify_rate: Some(presets.max_order_modify_rate.clone()),
            ws_action_inflight: Some(presets.ws_action_inflight),
            db_health: None,
        }
    }

    #[derive(Debug)]
    struct ScriptedQuoteVenue {
        venue: Venue,
        snapshots: Mutex<VecDeque<VenueResult<QuoteTick>>>,
    }

    #[async_trait::async_trait]
    impl VenueExtension for ScriptedQuoteVenue {
        fn venue(&self) -> Venue {
            self.venue
        }

        async fn query_quote(&self, instrument: &InstrumentAny) -> VenueResult<QuoteTick> {
            let snapshot = self.snapshots.lock().unwrap().pop_front().unwrap()?;
            assert_eq!(instrument.id(), snapshot.instrument_id);
            Ok(snapshot)
        }
    }

    fn test_quote(time_ns: u64, bid: &str, ask: &str, bid_size: &str, ask_size: &str) -> QuoteTick {
        QuoteTick::new(
            crate::command::instrument().unwrap().id(),
            Price::from(bid),
            Price::from(ask),
            Quantity::from(bid_size),
            Quantity::from(ask_size),
            time_ns.into(),
            (time_ns + 1_000_000).into(),
        )
    }

    fn read_only_cli_quote_after_first(refresh: VenueResult<QuoteTick>) -> Reply {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(LocalSet::new().run_until(async move {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let mut host = LiveNodeHost::build_offline_live_for_test(
                &registry,
                TraderId::from("TRADER-TESTNET"),
                venue,
                AccountId::from(format!("{venue}-001").as_str()),
                false,
                None,
                None,
                None,
                None,
                false,
                false,
                None,
                None,
            )
            .unwrap();
            let instrument = InstrumentAny::CryptoPerpetual(crate::command::instrument().unwrap());
            host.ctx
                .cache
                .borrow_mut()
                .add_instrument(instrument)
                .unwrap();
            let first = test_quote(1_700_000_000_000_000_000, "49999", "50001", "2.0", "3.0");
            host.ctx.extensions.insert(
                venue,
                Arc::new(ScriptedQuoteVenue {
                    venue,
                    snapshots: Mutex::new(VecDeque::from([Ok(first), refresh])),
                }),
            );

            let env = Environment::Testnet;
            let endpoint = Endpoint::with_namespace(env, &next_ns("readonly-quote")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let backend = LocalBackend::Live {
                state: new_shared_live_state(host.ctx.clone(), false, None),
                hot_swap: None,
            };
            let server = tokio::task::spawn_local(async move {
                run(
                    &mut listener,
                    env,
                    std::future::pending(),
                    backend,
                    reports,
                    initial_daemon_info(env, &default_presets()),
                )
                .await
            });

            let first_reply =
                send_ipc_cmd_with_instrument(&endpoint, "query quote", Some("BTC")).await;
            assert_quote_reply(first_reply, first);
            let second_reply =
                send_ipc_cmd_with_instrument(&endpoint, "query quote", Some("BTC")).await;
            send_shutdown(&endpoint).await;
            timeout(FRAME_TIMEOUT, server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            second_reply
        }))
    }

    fn assert_quote_reply(reply: Reply, expected: QuoteTick) {
        let Reply::CommandResult {
            simulated: false,
            result,
        } = reply
        else {
            panic!("expected read-only quote, got {reply:?}");
        };
        assert_eq!(result.quote, Some(expected));
    }

    #[test]
    fn read_only_cli_quote_returns_the_next_venue_snapshot() {
        let next = test_quote(1_700_000_005_000_000_000, "49995", "49998", "4.0", "1.0");
        assert_quote_reply(read_only_cli_quote_after_first(Ok(next)), next);
    }

    #[test]
    fn read_only_cli_quote_reports_a_failed_refresh() {
        let venue = VenueRegistry::with_defaults().default_venue();
        let reply = read_only_cli_quote_after_first(Err(VenueError::Transport {
            venue,
            message: "simulated public L2 request failure".to_owned(),
        }));
        let Reply::CommandError { error } = reply else {
            panic!("expected quote refresh error, got {reply:?}");
        };
        assert_eq!(error.code, "venue_transport_error");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn hot_swap_rejects_paper_replay_and_offline_environments() {
        LocalSet::new()
            .run_until(async {
                let reporter = Reporter::start().unwrap();
                let reports = reporter.sender();
                let permits = Semaphore::new(MAX_CONNECTIONS);
                let (_acc, mut stop_rx) = watch::channel(());

                for (env, backend, expected_code) in [
                    (
                        Environment::Paper,
                        LocalBackend::OfflinePaperFixture,
                        "live_environment_required",
                    ),
                    (
                        Environment::Replay,
                        LocalBackend::OfflinePaperFixture,
                        "live_environment_required",
                    ),
                    (
                        Environment::Testnet,
                        LocalBackend::OfflineUnavailable,
                        "offline_mode_unsupported",
                    ),
                    (
                        Environment::Mainnet,
                        LocalBackend::OfflineUnavailable,
                        "offline_mode_unsupported",
                    ),
                ] {
                    let info = RefCell::new(DaemonInfo {
                        pid: std::process::id(),
                        environment: env,
                        execute_enabled: false,
                        offline: true,
                        book_feed: "l2Book".into(),
                        log_path: None,
                        max_order_notional: None,
                        max_market_exposure: None,
                        max_account_exposure: None,
                        max_adverse_price_bps: None,
                        max_spread_bps: None,
                        max_order_submit_rate: None,
                        max_order_modify_rate: None,
                        ws_action_inflight: None,
                        db_health: None,
                    });
                    let supervisor = Rc::new(VeloStrategySupervisor::new(
                        SupervisorBackend::OfflineUnavailable(env),
                    ));
                    let smart_orders = Rc::new(SmartOrderManager::new());
                    for expr in ["connect", "disconnect"] {
                        let err = dispatch_request(
                            replay_request(expr),
                            None,
                            env,
                            &backend,
                            &supervisor,
                            &smart_orders,
                            &permits,
                            &info,
                            &reports,
                            &mut stop_rx,
                            None,
                        )
                        .await
                        .unwrap_err();
                        assert_eq!(err.code, expected_code, "{env} {expr}: {err}");
                    }
                }
            })
            .await;
    }

    #[test]
    fn hot_swap_ro_connect_disconnect_reconnect_cycle_and_db_lock_lifecycle() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            // Start in default read-only mode (no DB opened/locked).
            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();
            assert!(
                !db_path.exists(),
                "read-only startup must not create intent DB"
            );

            let initial_cache_ptr = Rc::as_ptr(&initial_ctx.cache) as usize;
            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("cycle")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Verify initial read-only DaemonInfo & idempotent disconnect.
            let info0 = query_info(&endpoint).await;
            assert!(!info0.execute_enabled);
            assert!(info0.db_health.is_none());
            let disc_noop = send_ipc_cmd(&endpoint, "disconnect").await;
            let Reply::CommandResult { result, .. } = disc_noop else {
                panic!("expected idempotent disconnect ok, got {disc_noop:?}");
            };
            let Some(ExchangeResult::AccountConnection(st)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(!st.connected && st.already_in_state);

            // 2. Missing credentials & legacy DB guard fail BEFORE touching read-only host.
            controls.creds_available.store(false, Ordering::Release);
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected missing credentials error");
            };
            assert_eq!(error.code, "testnet_execution_init_failed");
            assert!(!db_path.exists());
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("read-only host must stay Ready on pre-validation failure");
                };
                assert_eq!(Rc::as_ptr(&slot.ctx.cache) as usize, initial_cache_ptr);
            }
            controls.creds_available.store(true, Ordering::Release);

            controls.db_guard_fail.store(true, Ordering::Release);
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected legacy DB guard error");
            };
            assert_eq!(error.code, "legacy_intent_db_migration_required");
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("read-only host must stay Ready on DB guard failure");
                };
                assert_eq!(Rc::as_ptr(&slot.ctx.cache) as usize, initial_cache_ptr);
            }
            controls.db_guard_fail.store(false, Ordering::Release);

            // 3. Connect with inline override (`max-notional 1500 ws-inflight 64`, keeping
            //    startup preset `max-market-exposure 5000`).
            let connect_reply =
                send_ipc_cmd(&endpoint, "CONNECT max-notional 1500 ws-inflight 64").await;
            let Reply::CommandResult { result, .. } = connect_reply else {
                panic!("expected connect ok, got {connect_reply:?}");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected && !conn.already_in_state);
            assert_eq!(conn.max_order_notional, Some(Decimal::from(1500)));
            assert_eq!(conn.max_market_exposure, Some(Decimal::from(5000)));
            assert_eq!(conn.ws_action_inflight, Some(64));
            let db1 = conn.db.expect("connected must report DbHealthSummary");
            assert_eq!(db1.owner_epoch, 1);

            // Verify DaemonInfo updated AND real SQLite DbFileLock is held while connected!
            let info1 = query_info(&endpoint).await;
            assert!(info1.execute_enabled);
            assert_eq!(info1.ws_action_inflight, Some(64));
            assert_eq!(info1.max_order_notional, Some(Decimal::from(1500)));
            assert_eq!(info1.max_market_exposure, Some(Decimal::from(5000)));
            assert_eq!(info1.db_health.as_ref().unwrap().owner_epoch, 1);
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());
            assert!(
                VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).is_err(),
                "DbFileLock must be held while connected"
            );

            // 4. Idempotent connect returns already_in_state=true without rebuilding;
            //    conflicting override returns already_connected.
            let live_cache_ptr = match &*shared_state.borrow() {
                LiveSlotState::Ready(slot) => Rc::as_ptr(&slot.ctx.cache) as usize,
                LiveSlotState::Transitioning | LiveSlotState::Unavailable(_) => {
                    panic!("expected Ready")
                }
            };
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected idempotent connect");
            };
            let Some(ExchangeResult::AccountConnection(idem)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(idem.connected && idem.already_in_state);
            let after_idem_ptr = match &*shared_state.borrow() {
                LiveSlotState::Ready(slot) => Rc::as_ptr(&slot.ctx.cache) as usize,
                LiveSlotState::Transitioning | LiveSlotState::Unavailable(_) => {
                    panic!("expected Ready")
                }
            };
            assert_eq!(after_idem_ptr, live_cache_ptr);

            let Reply::CommandError { error } =
                send_ipc_cmd(&endpoint, "connect max-notional 9999").await
            else {
                panic!("expected already_connected conflict");
            };
            assert_eq!(error.code, "already_connected");

            // 5. Disconnect disposes live host, unlocks DbFileLock, and restores read-only mode.
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "DISCONNECT").await
            else {
                panic!("expected disconnect ok");
            };
            let Some(ExchangeResult::AccountConnection(disc)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(!disc.connected && !disc.already_in_state);
            assert!(disc.db.is_none());

            let info2 = query_info(&endpoint).await;
            assert!(!info2.execute_enabled);
            assert!(info2.db_health.is_none());

            let stale_confirmation = send_ipc_cmd_with_mode(&endpoint, "connect", Some(true)).await;
            let Reply::CommandError { error } = stale_confirmation else {
                panic!("stale LIVE confirmation must not reconnect, got {stale_confirmation:?}");
            };
            assert_eq!(error.code, "mode_changed_to_readonly");
            assert!(!query_info(&endpoint).await.execute_enabled);

            // Verify DbFileLock is 100% released immediately after disconnect!
            {
                let check_db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct)
                    .expect("DbFileLock must be released immediately after disconnect");
                assert_eq!(check_db.health_snapshot().owner_epoch, 1);
            }

            // Read-only market data queries continue working on the same IPC endpoint.
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("expected query instruments to work in restored read-only mode");
            };

            // 6. Reconnect on the SAME LocalSet & PID succeeds cleanly without MessageBus panic!
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected second connect ok");
            };
            let Some(ExchangeResult::AccountConnection(reconn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(reconn.connected && !reconn.already_in_state);
            let reconn_db = reconn
                .db
                .as_ref()
                .expect("reconnected must report db health");
            assert_eq!(reconn_db.owner_epoch, 1);
            assert!(reconn_db.integrity_ok && reconn_db.writable);
            assert!(
                VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).is_err(),
                "DbFileLock must be held again after reconnect"
            );

            // 7. Graceful IPC Shutdown exits cleanly and releases DbFileLock.
            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();

            VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct)
                .expect("DbFileLock must be released after daemon shutdown");
        }));
    }

    #[test]
    fn hot_swap_rejects_when_active_strategy_exists() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (initial_ctx, mut initial_hosted) = initial_host.spawn_hosted(None);
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                None,
            ));
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Testnet,
                state: Rc::clone(&shared_state),
            }));
            let backend = LocalBackend::Live {
                state: Rc::clone(&shared_state),
                hot_swap: Some(Rc::clone(&hot_swap)),
            };
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let permits = Semaphore::new(MAX_CONNECTIONS);
            let info = RefCell::new(initial_daemon_info(Environment::Testnet, &presets));
            let (_acc, mut stop_rx) = watch::channel(());

            for active_state in [
                StrategyState::Starting,
                StrategyState::Running,
                StrategyState::Paused,
            ] {
                supervisor
                    .insert_test_run_for_hot_swap("run-active", active_state)
                    .await;
                let _permit = permits.try_acquire().unwrap();
                let smart_orders = Rc::new(SmartOrderManager::new());
                let err = dispatch_request(
                    replay_request("connect"),
                    None,
                    Environment::Testnet,
                    &backend,
                    &supervisor,
                    &smart_orders,
                    &permits,
                    &info,
                    &reports,
                    &mut stop_rx,
                    None,
                )
                .await
                .unwrap_err();
                assert_eq!(
                    err.code, "active_strategies_present",
                    "expected active_strategies_present for {active_state:?}"
                );
                assert_eq!(controls.exec_build_count.load(Ordering::Acquire), 0);
            }

            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_failed_connect_rolls_back_to_working_readonly_and_concurrent_connect_never_deadlocks()
     {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-rollback.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            controls.fail_exec_startup.store(true, Ordering::Release);
            controls.startup_timeout_ms.store(300, Ordering::Release);
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint = Arc::new(
                Endpoint::with_namespace(Environment::Testnet, &next_ns("rollback")).unwrap(),
            );
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // Issue two concurrent `connect` requests: one enters transition (which times out
            // after 300ms and rolls back to read-only), while the second must immediately get
            // `transition_in_progress` without deadlocking!
            let ep1 = Arc::clone(&endpoint);
            let ep2 = Arc::clone(&endpoint);
            let ep_info = Arc::clone(&endpoint);
            let c1 = tokio::task::spawn_local(async move { send_ipc_cmd(&ep1, "connect").await });
            tokio::time::sleep(Duration::from_millis(60)).await;
            let c2 = tokio::task::spawn_local(async move { send_ipc_cmd(&ep2, "connect").await });

            // DaemonInfo remains responsive during the in-flight transition.
            let mid_reply = query_info_reply(&ep_info).await;
            assert!(
                matches!(mid_reply, Reply::CommandError { ref error } if error.code == "transition_in_progress"),
                "DaemonInfo must describe the in-flight transition, got {mid_reply:?}"
            );

            let r2 = c2.await.unwrap();
            let Reply::CommandError { error: e2 } = r2 else {
                panic!("expected transition_in_progress for concurrent connect, got {r2:?}");
            };
            assert_eq!(e2.code, "transition_in_progress");

            let r1 = c1.await.unwrap();
            let Reply::CommandError { error: e1 } = r1 else {
                panic!("expected failed connect error, got {r1:?}");
            };
            assert_eq!(e1.code, "testnet_execution_init_failed");

            // After rollback: DaemonInfo is read-only, DbFileLock is unlocked, and read-only
            // queries work cleanly!
            let after_info = query_info(&endpoint).await;
            assert!(!after_info.execute_enabled);
            assert!(after_info.db_health.is_none());
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());
            {
                let _db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct)
                    .expect("DbFileLock must be unlocked after failed connect rollback");
            }
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("expected query instruments to succeed after rollback to read-only");
            };

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_shutdown_during_inflight_transition_exits_cleanly_without_hang() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-shutdown.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            controls.fail_exec_startup.store(true, Ordering::Release);
            // Long 15s startup timeout to prove Shutdown interrupts it immediately (< 3s).
            controls.startup_timeout_ms.store(15_000, Ordering::Release);
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint = Arc::new(
                Endpoint::with_namespace(Environment::Testnet, &next_ns("shutdown")).unwrap(),
            );
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            let ep_conn = Arc::clone(&endpoint);
            let connect_task =
                tokio::task::spawn_local(async move { send_ipc_cmd(&ep_conn, "connect").await });
            tokio::time::sleep(Duration::from_millis(100)).await;

            let shutdown_started = tokio::time::Instant::now();
            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(4), server)
                .await
                .expect("server must exit promptly on Shutdown during connect transition")
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
            assert!(
                shutdown_started.elapsed() < Duration::from_secs(4),
                "Shutdown must not wait for the 15s connect startup timeout"
            );
            let _ = connect_task.await;

            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());
            VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct)
                .expect("DbFileLock must be unlocked after shutdown during transition");
        }));
    }

    #[test]
    fn hot_swap_early_node_exit_during_connect_rolls_back_without_killing_daemon() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-early-exit.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            controls.early_exit_exec.store(true, Ordering::Release);
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("early-exit")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // Replacement LiveNode builds, spawns via `spawn_hosted`, and then exits early with
            // an error inside `LiveNode::run_with_mode`. Because `unexpected_exit` is unarmed
            // during startup, `velod` must stay alive and roll back to working read-only mode.
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected connect error when replacement LiveNode exits early");
            };
            assert_eq!(error.code, "testnet_execution_init_failed");
            assert!(
                error.message.contains("Failed to connect data clients"),
                "expected early LiveNode connection failure message, got: {}",
                error.message
            );
            assert!(
                !server.is_finished(),
                "velod IPC server must remain alive after early replacement LiveNode exit"
            );

            // Rollback restored read-only mode, released DbFileLock, and queries still work.
            let info = query_info(&endpoint).await;
            assert!(!info.execute_enabled);
            assert!(info.db_health.is_none());
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());
            {
                let _db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct)
                    .expect("DbFileLock must be unlocked after early-exit rollback");
            }
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("expected query instruments to succeed on same IPC listener after rollback");
            };

            // Subsequent connect succeeds cleanly on the same daemon once startup error clears.
            controls.early_exit_exec.store(false, Ordering::Release);
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected subsequent connect to succeed after rollback");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected && !conn.already_in_state);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_unavailable_state_on_double_failure_and_clean_recovery() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-unavailable.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));
            let backend = LocalBackend::Live {
                state: Rc::clone(&shared_state),
                hot_swap: Some(Rc::clone(&hot_swap)),
            };

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("unavailable")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = backend.clone();
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Double failure: connect fails AND read-only rollback fails -> Unavailable.
            controls.early_exit_exec.store(true, Ordering::Release);
            controls.fail_ro_build.store(true, Ordering::Release);
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected double-failure connect error");
            };
            assert_eq!(error.code, "testnet_execution_init_failed");
            assert!(
                error.message.contains("read-only rollback also failed"),
                "{}",
                error.message
            );
            assert!(
                !backend.is_transitioning(),
                "Unavailable state must not report is_transitioning() == true"
            );
            assert!(matches!(
                &*shared_state.borrow(),
                LiveSlotState::Unavailable(_)
            ));

            // Regular commands must receive `live_node_unavailable` (NOT `transition_in_progress`).
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("expected live_node_unavailable while degraded");
            };
            assert_eq!(error.code, "live_node_unavailable");
            let info = query_info(&endpoint).await;
            assert!(!info.execute_enabled);
            assert!(info.db_health.is_none());

            // Recover from Unavailable back to read-only via `disconnect`.
            controls.fail_ro_build.store(false, Ordering::Release);
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "disconnect").await
            else {
                panic!("expected disconnect to recover from Unavailable");
            };
            let Some(ExchangeResult::AccountConnection(disc)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(!disc.connected && !disc.already_in_state);
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("expected query instruments to work after recovery");
            };

            // 2. Connect cleanly, then fail read-only rebuild on `disconnect` -> Unavailable ->
            //    recover directly to LIVE via `connect`.
            controls.early_exit_exec.store(false, Ordering::Release);
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected connect ok");
            };
            controls.fail_ro_build.store(true, Ordering::Release);
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "disconnect").await else {
                panic!("expected disconnect rebuild failure");
            };
            assert_eq!(error.code, "readonly_build_failed");
            assert!(!backend.is_transitioning());
            assert!(matches!(
                &*shared_state.borrow(),
                LiveSlotState::Unavailable(_)
            ));
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("expected live_node_unavailable after disconnect rebuild failure");
            };
            assert_eq!(error.code, "live_node_unavailable");

            // DbFileLock was released when live host was disposed prior to failed read-only build.
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());
            {
                let _db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct)
                    .expect("DbFileLock must be unlocked after failed disconnect rebuild");
            }

            // Direct recovery from Unavailable via `connect`.
            controls.fail_ro_build.store(false, Ordering::Release);
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected connect to recover directly from Unavailable");
            };
            let Some(ExchangeResult::AccountConnection(reconn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(reconn.connected && !reconn.already_in_state);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_risk_presets_apply_once_and_do_not_overwrite_later_db_changes() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-presets-once.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            let presets = LiveConnectionPresets {
                ws_action_inflight: 24,
                max_order_notional: Some(Decimal::from(5000)),
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                max_order_submit_rate: DEFAULT_ORDER_RATE_LIMIT.to_owned(),
                max_order_modify_rate: DEFAULT_ORDER_RATE_LIMIT.to_owned(),
                book_feed: BookFeedMode::Snapshot,
            };
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("presets-once")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. First plain `connect` applies startup preset `max-order-notional = 5000`.
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected first connect ok");
            };
            let Some(ExchangeResult::AccountConnection(conn1)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn1.connected);
            assert_eq!(conn1.max_order_notional, Some(Decimal::from(5000)));
            assert_eq!(conn1.max_market_exposure, None);

            // 2. Disconnect -> `connect clear-risk-limits` clears persisted DB limits to `None`.
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "disconnect").await else {
                panic!("expected disconnect ok");
            };
            let Reply::CommandResult { result, .. } =
                send_ipc_cmd(&endpoint, "connect clear-risk-limits").await
            else {
                panic!("expected connect clear-risk-limits ok");
            };
            let Some(ExchangeResult::AccountConnection(conn2)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn2.connected);
            assert_eq!(conn2.max_order_notional, None);
            assert_eq!(conn2.max_market_exposure, None);

            // 3. Disconnect -> plain `connect` MUST preserve cleared DB limits (`None`),
            //    and MUST NOT re-apply the consumed startup preset `5000`!
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "disconnect").await else {
                panic!("expected second disconnect ok");
            };
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected third plain connect ok");
            };
            let Some(ExchangeResult::AccountConnection(conn3)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn3.connected);
            assert_eq!(
                conn3.max_order_notional, None,
                "plain reconnect must not overwrite cleared SQLite risk limits with consumed startup preset"
            );
            assert_eq!(conn3.max_market_exposure, None);

            let info = query_info(&endpoint).await;
            assert!(info.execute_enabled);
            assert_eq!(info.max_order_notional, None);
            assert_eq!(info.max_market_exposure, None);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_stale_ro_prompt_blocks_live_order_and_mutating_commands_until_refreshed() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-stale-ro.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            let presets = LiveConnectionPresets {
                max_market_exposure: None,
                ..default_presets()
            };
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("stale-ro")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // Client B activates LIVE execution on the shared daemon.
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected connect ok");
            };

            // Wait for fixture quote ticks so a live order would succeed if not guarded.
            tokio::time::sleep(Duration::from_millis(120)).await;

            // Client A still had a stale `:ro` prompt (`expected_execute_mode = Some(false)`):
            // live order & mutating commands MUST be refused fail-closed with ZERO live dispatch!
            for mutating in ["limit buy 0.001 at 49000 for BTC", "halt"] {
                let Reply::CommandError { error } =
                    send_ipc_cmd_with_mode(&endpoint, mutating, Some(false)).await
                else {
                    panic!("expected mode_changed_to_live for stale :ro command {mutating:?}");
                };
                assert_eq!(error.code, "mode_changed_to_live");
                assert!(
                    error.message.contains("Daemon mode changed to LIVE"),
                    "{}",
                    error.message
                );
            }

            // Confirm ZERO orders were created and risk gate was NOT paused.
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("expected Ready");
                };
                assert!(
                    slot.ctx
                        .cache
                        .borrow()
                        .orders(None, None, None, None, None)
                        .is_empty(),
                    "stale :ro prompt must never dispatch live orders"
                );
                assert!(!slot.ctx.risk_gate.status().paused);
            }

            // Read-only queries remain allowed even with `expected_execute_mode = Some(false)`.
            let Reply::CommandResult { .. } =
                send_ipc_cmd_with_mode(&endpoint, "query instruments", Some(false)).await
            else {
                panic!("read-only query must remain allowed under stale :ro prompt");
            };

            // Once Client A refreshes its prompt to `:LIVE` (`Some(true)`), live execution works.
            let live_reply =
                send_ipc_cmd_with_mode(&endpoint, "limit buy 0.001 at 49000 for BTC", Some(true))
                    .await;
            let Reply::CommandResult { .. } = live_reply else {
                panic!("expected live order to succeed once prompt is refreshed to LIVE, got {live_reply:?}");
            };
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("expected Ready");
                };
                assert_eq!(
                    slot.ctx
                        .cache
                        .borrow()
                        .orders(None, None, None, None, None)
                        .len(),
                    1
                );
            }

            // Non-interactive one-shot callers (`expected_execute_mode = None`) stay unaffected.
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "halt").await else {
                panic!("one-shot halt must succeed with expected_execute_mode = None");
            };

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_failed_connect_clear_risk_limits_preserves_sqlite_caps_for_subsequent_connect() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-staged-risk.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());

            // Pre-populate SQLite with existing risk limits: 5000 / 20000.
            {
                let seed_db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).unwrap();
                seed_db
                    .configure_risk_limits(velod::risk_store::RiskLimitUpdate { max_order_notional: Some(Decimal::from(5000)), max_market_exposure: Some(Decimal::from(20_000)), ..velod::risk_store::RiskLimitUpdate::default() })
                    .unwrap();
            }

            let controls = Arc::new(TestFactoryControls::default());
            controls.early_exit_exec.store(true, Ordering::Release);
            let presets = LiveConnectionPresets {
                ws_action_inflight: 24,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                max_order_submit_rate: DEFAULT_ORDER_RATE_LIMIT.to_owned(),
                max_order_modify_rate: DEFAULT_ORDER_RATE_LIMIT.to_owned(),
                book_feed: BookFeedMode::Snapshot,
            };
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("staged-risk")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Failing `connect clear-risk-limits` must NOT clear persisted SQLite limits!
            let Reply::CommandError { error } =
                send_ipc_cmd(&endpoint, "connect clear-risk-limits").await
            else {
                panic!("expected connect clear-risk-limits to fail during startup");
            };
            assert_eq!(error.code, "testnet_execution_init_failed");
            {
                let check_db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).unwrap();
                let saved = check_db.load_risk_settings().unwrap();
                assert_eq!(
                    saved.max_order_notional,
                    Some(Decimal::from(5000)),
                    "failed connect clear-risk-limits must preserve pre-existing max_order_notional"
                );
                assert_eq!(
                    saved.max_market_exposure,
                    Some(Decimal::from(20_000)),
                    "failed connect clear-risk-limits must preserve pre-existing max_market_exposure"
                );
            }

            // 2. Failing `connect max-notional 99999 max-exposure 99999` also leaves SQLite untouched!
            let Reply::CommandError { error } = send_ipc_cmd(
                &endpoint,
                "connect max-notional 99999 max-exposure 99999",
            )
            .await
            else {
                panic!("expected connect with risk overrides to fail during startup");
            };
            assert_eq!(error.code, "testnet_execution_init_failed");
            {
                let check_db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).unwrap();
                let saved = check_db.load_risk_settings().unwrap();
                assert_eq!(saved.max_order_notional, Some(Decimal::from(5000)));
                assert_eq!(saved.max_market_exposure, Some(Decimal::from(20_000)));
            }

            // 3. Subsequent plain `connect` succeeds AND enforces the original 5000 / 20000 caps!
            controls.early_exit_exec.store(false, Ordering::Release);
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected plain connect to succeed");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected);
            assert_eq!(conn.max_order_notional, Some(Decimal::from(5000)));
            assert_eq!(conn.max_market_exposure, Some(Decimal::from(20_000)));

            let info = query_info(&endpoint).await;
            assert!(info.execute_enabled);
            assert_eq!(info.max_order_notional, Some(Decimal::from(5000)));
            assert_eq!(info.max_market_exposure, Some(Decimal::from(20_000)));

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_busy_locked_and_corrupt_db_fail_closed_without_stopping_readonly_host() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-preflight.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());
            let controls = Arc::new(TestFactoryControls::default());
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let initial_cache_ptr = Rc::as_ptr(&initial_ctx.cache) as usize;
            let initial_ro_builds = controls.ro_build_count.load(Ordering::Acquire);
            assert_eq!(initial_ro_builds, 1);

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("db-preflight")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // (a) Busy/locked DB (external handle holds `<db>.velo.lock`):
            //     `connect` fails closed with `db_locked` while healthy RO host stays untouched!
            {
                let _external_holder =
                    VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).unwrap();
                let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "connect").await else {
                    panic!("expected db_locked error when DB is held externally");
                };
                assert_eq!(error.code, "db_locked", "unexpected error: {error}");
                assert_eq!(
                    controls.exec_build_count.load(Ordering::Acquire),
                    0,
                    "live host build must not run when DB preflight lock fails"
                );
                assert_eq!(
                    controls.ro_build_count.load(Ordering::Acquire),
                    initial_ro_builds,
                    "healthy read-only host must not be torn down or rebuilt on db_locked"
                );
                {
                    let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                        panic!("healthy read-only host must stay Ready on db_locked");
                    };
                    assert!(!slot.execute_enabled);
                    assert_eq!(Rc::as_ptr(&slot.ctx.cache) as usize, initial_cache_ptr);
                }
                let Reply::CommandResult { .. } =
                    send_ipc_cmd(&endpoint, "query instruments").await
                else {
                    panic!("read-only market data queries must remain uninterrupted on db_locked");
                };
            }

            // (b) Corrupt DB file:
            //     `connect` fails closed with `db_integrity_check_failed` while healthy RO host
            //     stays 100% running with zero teardown!
            std::fs::write(&db_path, b"corrupt-sqlite-header-not-a-valid-database").unwrap();
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected db_integrity_check_failed on corrupt DB");
            };
            assert_eq!(
                error.code, "db_integrity_check_failed",
                "unexpected error: {error}"
            );
            assert_eq!(controls.exec_build_count.load(Ordering::Acquire), 0);
            assert_eq!(
                controls.ro_build_count.load(Ordering::Acquire),
                initial_ro_builds,
                "healthy read-only host must not be torn down or rebuilt on corrupt DB"
            );
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("healthy read-only host must stay Ready on corrupt DB");
                };
                assert!(!slot.execute_enabled);
                assert_eq!(Rc::as_ptr(&slot.ctx.cache) as usize, initial_cache_ptr);
            }
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("read-only market data queries must remain uninterrupted on corrupt DB");
            };

            // Once corrupt DB file is replaced/removed, `connect` succeeds cleanly!
            std::fs::remove_file(&db_path).unwrap();
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected connect to succeed once DB is clean");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected);
            assert_eq!(controls.exec_build_count.load(Ordering::Acquire), 1);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_readonly_and_post_disconnect_reject_live_mutations_and_mark_previews_simulated() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        for env in [Environment::Mainnet, Environment::Testnet] {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let local = LocalSet::new();
            rt.block_on(local.run_until(async {
                let dir = tempfile::tempdir().unwrap();
                let db_path = dir.path().join(format!("velo-{env}-ro-reject.sqlite3"));
                let registry = Arc::new(VenueRegistry::with_defaults());
                let controls = Arc::new(TestFactoryControls::default());
                let presets = LiveConnectionPresets {
                    max_market_exposure: None,
                    ..default_presets()
                };
                let factory = Box::new(TestLiveHostFactory {
                    registry: Arc::clone(&registry),
                    db_path: db_path.clone(),
                    controls: Arc::clone(&controls),
                });

                let initial_host = factory
                    .build_host(LiveHostBuildRequest {
                        environment: env,
                        connect_execution: false,
                        credentials: None,
                        preopened_intent_db: None,
                        ws_action_inflight: presets.ws_action_inflight,
                        max_order_notional: None,
                        max_market_exposure: None,
                        max_account_exposure: None,
                        max_adverse_price_bps: None,
                        max_spread_bps: None,
                        clear_risk_limits: false,
                        defer_risk_limit_commit: false,
                        max_order_submit_rate: presets.max_order_submit_rate.clone(),
                        max_order_modify_rate: presets.max_order_modify_rate.clone(),
                        book_feed: presets.book_feed,
                        startup_deadline: None,
                    })
                    .unwrap();
                let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
                let (initial_ctx, mut initial_hosted) =
                    initial_host.spawn_hosted(Some(exit_tx.clone()));
                initial_hosted
                    .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                    .await
                    .unwrap();
                initial_hosted.arm_unexpected_exit();

                let shared_state =
                    new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
                let hot_swap = Rc::new(LiveHotSwapController::new(
                    env,
                    presets.clone(),
                    factory,
                    Rc::clone(&shared_state),
                    initial_hosted,
                    Some(exit_tx),
                ));

                let endpoint = Endpoint::with_namespace(env, &next_ns("ro-reject")).unwrap();
                let mut listener = LocalListener::bind(&endpoint).unwrap();
                let reporter = Reporter::start().unwrap();
                let reports = reporter.sender();
                let daemon_info = initial_daemon_info(env, &presets);

                let server = tokio::task::spawn_local({
                    let backend = LocalBackend::Live {
                        state: Rc::clone(&shared_state),
                        hot_swap: Some(Rc::clone(&hot_swap)),
                    };
                    async move {
                        run_with_node_exit(
                            &mut listener,
                            env,
                            std::future::pending(),
                            backend,
                            reports,
                            daemon_info,
                            Some(exit_rx),
                        )
                        .await
                    }
                });

                let expected_unconfigured = match env {
                    Environment::Mainnet => "mainnet_account_not_configured",
                    _ => "testnet_account_not_configured",
                };

                // 1. Connect, then another client disconnects back to read-only.
                let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "connect").await else {
                    panic!("{env}: expected connect ok");
                };
                let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "disconnect").await
                else {
                    panic!("{env}: expected disconnect ok");
                };
                // Allow fixture quotes to populate cache so market previews can compute on testnet.
                tokio::time::sleep(Duration::from_millis(120)).await;

                // 2. Stale `:LIVE` client (`expected_execute_mode = Some(true)`) submitting `halt`
                //    or even a previewable `limit` MUST be rejected with `mode_changed_to_readonly`.
                for expr in ["halt", "limit buy 0.01 at 50000 for BTC"] {
                    let Reply::CommandError { error } =
                        send_ipc_cmd_with_mode(&endpoint, expr, Some(true)).await
                    else {
                        panic!(
                            "{env}: expected mode_changed_to_readonly for stale LIVE `{expr}` after disconnect"
                        );
                    };
                    assert_eq!(error.code, "mode_changed_to_readonly", "{env} {expr}");
                }

                // 3. Unqualified (`None`) or RO (`Some(false)`) live account / risk / order /
                //    emergency / algo mutations and non-public queries MUST fail closed (never ok).
                for expr in [
                    "halt",
                    "resume",
                    "cancel all for BTC",
                    "nuke",
                    "query risk",
                    "query pending",
                    "query status",
                    "close all --account",
                    "stop sell 0.01 at 49000 for BTC",
                    "limit buy 10% at 50000 for BTC",
                    "limit buy 0.01 at 50000 reduce for BTC",
                ] {
                    let reply = send_ipc_cmd(&endpoint, expr).await;
                    let Reply::CommandError { error } = reply else {
                        panic!("{env}: read-only `{expr}` must fail closed, got {reply:?}");
                    };
                    assert_eq!(error.code, expected_unconfigured, "{env} `{expr}`: {error}");
                }

                // 4. Plain `limit` preview succeeds with `simulated = true` on BOTH mainnet & testnet!
                let limit_reply =
                    send_ipc_cmd_with_mode(&endpoint, "limit buy 0.01 at 50000 for BTC", Some(false))
                        .await;
                let Reply::CommandResult { simulated, result } = limit_reply else {
                    panic!("{env}: expected read-only limit preview, got {limit_reply:?}");
                };
                assert!(
                    simulated,
                    "{env}: read-only limit preview must always return simulated=true"
                );
                assert!(
                    result.limit.is_some(),
                    "{env}: read-only limit preview must include LimitResult"
                );

                // 5. Plain `market` preview succeeds with `simulated = true` on testnet, and fails
                //    closed with `mainnet_account_not_configured` on mainnet (no silent empty ok).
                let market_reply = send_ipc_cmd(&endpoint, "buy 0.01 for BTC").await;
                if env == Environment::Testnet {
                    let Reply::CommandResult { simulated, result } = market_reply else {
                        panic!("testnet: expected read-only market preview, got {market_reply:?}");
                    };
                    assert!(simulated, "testnet market preview must return simulated=true");
                    assert!(
                        result.market_estimate.is_some(),
                        "testnet market preview must include MarketEstimate"
                    );
                } else {
                    let Reply::CommandError { error } = market_reply else {
                        panic!("mainnet: read-only market must fail closed, got {market_reply:?}");
                    };
                    assert_eq!(error.code, "mainnet_account_not_configured");
                }

                // 6. Reconnect cleanly and verify prior rejected `halt` did NOT pause the account!
                let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "connect").await else {
                    panic!("{env}: expected reconnect ok");
                };
                {
                    let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                        panic!("{env}: expected Ready");
                    };
                    assert!(
                        !slot.ctx.risk_gate.status().paused,
                        "{env}: rejected read-only halt must leave reconnected account unpaused"
                    );
                }

                send_shutdown(&endpoint).await;
                timeout(Duration::from_secs(5), server)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                hot_swap.shutdown_active_host().await.unwrap();
            }));
        }
    }

    #[test]
    fn offline_live_daemon_rejects_stale_live_guarded_commands_and_preserves_ro_and_unguarded_previews()
     {
        for env in [Environment::Mainnet, Environment::Testnet] {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let local = LocalSet::new();
            rt.block_on(local.run_until(async {
                let endpoint = Endpoint::with_namespace(env, &next_ns("offline-guard")).unwrap();
                let mut listener = LocalListener::bind(&endpoint).unwrap();
                let reporter = Reporter::start().unwrap();
                let reports = reporter.sender();
                let daemon_info = initial_daemon_info(env, &default_presets());

                let server = tokio::task::spawn_local(async move {
                    run(
                        &mut listener,
                        env,
                        std::future::pending(),
                        LocalBackend::OfflineUnavailable,
                        reports,
                        daemon_info,
                    )
                    .await
                });

                // 1. Stale `:LIVE` guarded commands (`expected_execute_mode = Some(true)`)
                //    MUST fail closed with `mode_changed_to_readonly` (never fall through to
                //    offline evaluation returning `CommandResult { simulated: true }`).
                for expr in [
                    "halt",
                    "resume",
                    "cancel all for BTC",
                    "nuke",
                    "limit buy 0.01 at 50000 for BTC",
                    "strat start fake for BTC",
                ] {
                    let reply = send_ipc_cmd_with_mode(&endpoint, expr, Some(true)).await;
                    let Reply::CommandError { error } = reply else {
                        panic!(
                            "{env}: offline daemon must reject stale LIVE `{expr}` with mode_changed_to_readonly, got {reply:?}"
                        );
                    };
                    assert_eq!(
                        error.code, "mode_changed_to_readonly",
                        "{env}: unexpected error for stale LIVE `{expr}`: {error}"
                    );
                }

                // 2. Exempt read-only query still works cleanly even with expected_execute_mode=true.
                let query_reply =
                    send_ipc_cmd_with_mode(&endpoint, "query instruments", Some(true)).await;
                let Reply::CommandResult { .. } = query_reply else {
                    panic!("{env}: expected query instruments to succeed, got {query_reply:?}");
                };

                // 3. Guarded read-only (`expected_execute_mode = Some(false)`) preserves
                //    intentional offline preview behavior.
                let ro_preview = send_ipc_cmd_with_mode(
                    &endpoint,
                    "limit buy 0.01 at 50000 for BTC",
                    Some(false),
                )
                .await;
                let Reply::CommandResult { simulated, result } = ro_preview else {
                    panic!(
                        "{env}: expected guarded RO offline limit preview to succeed, got {ro_preview:?}"
                    );
                };
                assert!(simulated, "{env}: offline limit preview must be simulated");
                assert!(
                    result.limit.is_some(),
                    "{env}: offline limit preview must include LimitResult"
                );

                // 4. Unguarded (`IpcRequest::Command`, `expected_execute_mode = None`) preserves
                //    intentional offline preview behavior.
                let unguarded_preview =
                    send_ipc_cmd(&endpoint, "limit buy 0.01 at 50000 for BTC").await;
                let Reply::CommandResult { simulated, result } = unguarded_preview else {
                    panic!(
                        "{env}: expected unguarded offline limit preview to succeed, got {unguarded_preview:?}"
                    );
                };
                assert!(simulated, "{env}: offline limit preview must be simulated");
                assert!(
                    result.limit.is_some(),
                    "{env}: offline limit preview must include LimitResult"
                );

                send_shutdown(&endpoint).await;
                timeout(Duration::from_secs(5), server)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            }));
        }
    }

    #[test]
    fn hot_swap_connect_recovers_nuke_latch_registers_participant_and_disconnect_blocks_while_nuke_in_progress()
     {
        use velo_command::protocol::{NukeReport, NukeScope, NukeTaskState};
        use velod::intent_db::PersistedNukeTask;

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-nuke-hotswap.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());

            // Pre-seed SQLite with a HaltedForManualReview nuke task + latched pause BEFORE `connect`.
            {
                let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).unwrap();
                db.set_risk_paused(true).unwrap();
                let seeded_report = NukeReport {
                    task_id: "nuke-seeded-hotswap-1".into(),
                    account_id: venue_acct.to_string(),
                    state: NukeTaskState::HaltedForManualReview,
                    force_close_all: false,
                    latched: true,
                    owner_epoch: db.owner_epoch(),
                    created_at_ms: 1_700_000_000_000,
                    updated_at_ms: 1_700_000_000_100,
                    verified_at_ms: None,
                    scope: NukeScope::All,
                    instrument_scope: None,
                    attributed_instruments: vec![],
                    attributed_positions: std::collections::BTreeMap::new(),
                    frozen_participants: vec![],
                    canceled_orders: vec![],
                    reconciled_fills: vec![],
                    close_attempts: vec![],
                    external_orders_untouched: vec![],
                    residual_positions: vec![],
                    pending_intents: vec![],
                    failure_reasons: vec!["Pre-existing manual review latch".into()],
                };
                db.upsert_nuke_task(&PersistedNukeTask {
                    task_id: seeded_report.task_id.clone(),
                    account_id: venue_acct.to_string(),
                    state: NukeTaskState::HaltedForManualReview,
                    force_close_all: false,
                    created_at_ms: seeded_report.created_at_ms,
                    updated_at_ms: seeded_report.updated_at_ms,
                    report_json: Some(serde_json::to_string(&seeded_report).unwrap()),
                })
                .unwrap();
            }

            let controls = Arc::new(TestFactoryControls::default());
            let presets = LiveConnectionPresets {
                max_market_exposure: None,
                ..default_presets()
            };
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            // Read-only startup MUST NOT open intent_db or recover persisted nuke state.
            assert!(initial_ctx.intent_db().is_none());
            assert!(initial_ctx.latest_nuke_report().is_none());

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint =
                Endpoint::with_namespace(Environment::Testnet, &next_ns("nuke-hotswap")).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Connect live execution: `recover_nuke_task_on_startup` restores the latched
            //    `HaltedForManualReview` task and keeps the account paused!
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected connect ok");
            };
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                let recovered = {
                    let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                        panic!("expected Ready after connect");
                    };
                    slot.ctx
                        .latest_nuke_report()
                        .is_some_and(|r| r.task_id == "nuke-seeded-hotswap-1")
                        && slot.ctx.risk_gate.status().paused
                };
                if recovered {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "expected recover_nuke_task_on_startup to restore seeded nuke report on connect"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "query status").await
            else {
                panic!("expected query status ok after connect");
            };
            let Some(ExchangeResult::RecoveryStatus(status)) = result.exchange else {
                panic!("expected RecoveryStatus");
            };
            let nuke_summary = status
                .nuke_task
                .expect("expected recovered nuke_task summary after connect");
            assert_eq!(nuke_summary.state, NukeTaskState::HaltedForManualReview);
            assert!(nuke_summary.latched);

            // 2. While an emergency nuke is in progress, `disconnect` MUST fail closed with
            //    `nuke_in_progress` and leave the live host running with zero teardown.
            let ro_builds_before = controls.ro_build_count.load(Ordering::Acquire);
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("expected Ready");
                };
                slot.ctx.risk_gate.set_nuke_in_progress(true);
            }
            let disc_err = send_ipc_cmd(&endpoint, "disconnect").await;
            let Reply::CommandError { error } = disc_err else {
                panic!("expected nuke_in_progress error on disconnect, got {disc_err:?}");
            };
            assert_eq!(error.code, "nuke_in_progress", "{error}");
            assert_eq!(
                controls.ro_build_count.load(Ordering::Acquire),
                ro_builds_before,
                "live host must not be torn down while nuke is in progress"
            );
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("live host must stay Ready after rejected disconnect");
                };
                assert!(slot.execute_enabled);
                slot.ctx.risk_gate.set_nuke_in_progress(false);
            }

            // 3. `VeloStrategySupervisor` must stay registered as an `EmergencyStopParticipant`
            //    on the post-`connect` LiveNodeContext so `nuke --all` freezes it.
            let nuke_reply = send_ipc_cmd(&endpoint, "nuke --all").await;
            let Reply::CommandResult { result, .. } = nuke_reply else {
                panic!("expected nuke --all ok on connected live host, got {nuke_reply:?}");
            };
            let Some(ExchangeResult::Nuke(report)) = result.exchange else {
                panic!("expected Nuke report");
            };
            assert!(
                report
                    .frozen_participants
                    .iter()
                    .any(|p| p.participant == "strategy_supervisor"),
                "expected strategy_supervisor participant to stay registered across connect hot-swap: {:?}",
                report.frozen_participants
            );

            // 4. Once nuke is no longer in progress, `disconnect` succeeds cleanly back to RO.
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "disconnect").await else {
                panic!("expected disconnect ok after nuke completed");
            };

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    #[test]
    fn hot_swap_connect_rejects_corrupt_nuke_task_state_without_tearing_down_readonly_host() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-corrupt-nuke-state.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());

            // Seed a structurally valid SQLite DB (`quick_check = ok`, `paused = 0`) whose latest
            // `nuke_tasks` row carries an unreadable/invalid state string.
            {
                let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, venue_acct).unwrap();
                db.set_risk_paused(false).unwrap();
            }
            {
                let conn = rusqlite::Connection::open(&db_path).unwrap();
                conn.execute(
                    "INSERT INTO nuke_tasks (task_id, account_id, state, force_close_all, created_at_ms, updated_at_ms, report_json) \
                     VALUES ('nuke-bad-state-1', ?1, 'corrupt_state', 0, 1000, 2000, NULL)",
                    rusqlite::params![venue_acct.to_string()],
                )
                .unwrap();
            }

            let controls = Arc::new(TestFactoryControls::default());
            let presets = default_presets();
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();
            let initial_cache_ptr = Rc::as_ptr(&initial_ctx.cache) as usize;
            let initial_ro_builds = controls.ro_build_count.load(Ordering::Acquire);

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));

            let endpoint = Endpoint::with_namespace(
                Environment::Testnet,
                &next_ns("corrupt-nuke-state"),
            )
            .unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // `connect` MUST fail closed BEFORE tearing down the healthy read-only host!
            let reply = send_ipc_cmd(&endpoint, "connect").await;
            let Reply::CommandError { error } = reply else {
                panic!("expected connect to fail closed on corrupt nuke_tasks.state, got {reply:?}");
            };
            assert_eq!(error.code, "testnet_execution_init_failed", "{error}");
            assert_eq!(
                controls.exec_build_count.load(Ordering::Acquire),
                0,
                "live host must not be built when persisted nuke state is unreadable"
            );
            assert_eq!(
                controls.ro_build_count.load(Ordering::Acquire),
                initial_ro_builds,
                "healthy read-only host must not be torn down on corrupt nuke_tasks.state"
            );
            {
                let LiveSlotState::Ready(slot) = &*shared_state.borrow() else {
                    panic!("healthy read-only host must stay Ready");
                };
                assert!(!slot.execute_enabled);
                assert_eq!(Rc::as_ptr(&slot.ctx.cache) as usize, initial_cache_ptr);
            }
            let info = query_info(&endpoint).await;
            assert!(!info.execute_enabled);
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "query instruments").await
            else {
                panic!("read-only queries must remain uninterrupted");
            };

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();

            // Direct `build_offline_live_for_test` with `defer_risk_limit_commit = true`
            // (which calls `RiskAdmissionGate::with_database_staged_limits`) MUST ALSO fail closed!
            let direct_res = LiveNodeHost::build_offline_live_for_test(
                &registry,
                TraderId::from("TRADER-CORRUPT-DIRECT"),
                registry.default_venue(),
                venue_acct,
                true,
                Some(&db_path),
                None,
                None,
                None,
                false,
                true,
                None,
                None,
            );
            assert!(
                direct_res.is_err(),
                "direct build with defer_risk_limit_commit=true must reject corrupt nuke_tasks.state"
            );
        }));
    }

    #[test]
    fn hot_swap_connect_initializes_emergency_latch_from_nuke_tasks_when_paused_is_false() {
        use velo_command::protocol::{NukeReport, NukeScope, NukeTaskState};
        use velod::intent_db::PersistedNukeTask;

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let registry = Arc::new(VenueRegistry::with_defaults());
            let venue_acct = AccountId::from(format!("{}-001", registry.default_venue()).as_str());

            // Part A: `HaltedForManualReview` with persisted `paused = false` + pre-existing
            //         risk limits (`5000`/`20000`) + `connect clear-risk-limits` MUST initialize
            //         the pause latch, block opening orders, and keep `paused = true` even after
            //         clearing operator risk limits!
            let halted_db_path = dir.path().join("velo-testnet-halted-paused-false.sqlite3");
            {
                let db = VeloIntentDatabase::open(&halted_db_path, Environment::Testnet, venue_acct).unwrap();
                db.configure_risk_limits(velod::risk_store::RiskLimitUpdate { max_order_notional: Some(Decimal::from(5_000)), max_market_exposure: Some(Decimal::from(20_000)), ..velod::risk_store::RiskLimitUpdate::default() })
                    .unwrap();
                db.set_risk_paused(false).unwrap();
                let seeded_report = NukeReport {
                    task_id: "nuke-halted-paused-false-1".into(),
                    account_id: venue_acct.to_string(),
                    state: NukeTaskState::HaltedForManualReview,
                    force_close_all: false,
                    latched: true,
                    owner_epoch: db.owner_epoch(),
                    created_at_ms: 1_700_000_000_000,
                    updated_at_ms: 1_700_000_000_100,
                    verified_at_ms: None,
                    scope: NukeScope::All,
                    instrument_scope: None,
                    attributed_instruments: vec![],
                    attributed_positions: std::collections::BTreeMap::new(),
                    frozen_participants: vec![],
                    canceled_orders: vec![],
                    reconciled_fills: vec![],
                    close_attempts: vec![],
                    external_orders_untouched: vec![],
                    residual_positions: vec![],
                    pending_intents: vec![],
                    failure_reasons: vec!["Manual review latch with paused=false".into()],
                };
                db.upsert_nuke_task(&PersistedNukeTask {
                    task_id: seeded_report.task_id.clone(),
                    account_id: venue_acct.to_string(),
                    state: NukeTaskState::HaltedForManualReview,
                    force_close_all: false,
                    created_at_ms: seeded_report.created_at_ms,
                    updated_at_ms: seeded_report.updated_at_ms,
                    report_json: Some(serde_json::to_string(&seeded_report).unwrap()),
                })
                .unwrap();
            }

            {
                let controls = Arc::new(TestFactoryControls::default());
                let presets = LiveConnectionPresets {
                    max_market_exposure: None,
                    ..default_presets()
                };
                let factory = Box::new(TestLiveHostFactory {
                    registry: Arc::clone(&registry),
                    db_path: halted_db_path.clone(),
                    controls: Arc::clone(&controls),
                });

                let initial_host = factory
                    .build_host(LiveHostBuildRequest {
                        environment: Environment::Testnet,
                        connect_execution: false,
                        credentials: None,
                        preopened_intent_db: None,
                        ws_action_inflight: presets.ws_action_inflight,
                        max_order_notional: None,
                        max_market_exposure: None,
                        max_account_exposure: None,
                        max_adverse_price_bps: None,
                        max_spread_bps: None,
                        clear_risk_limits: false,
                        defer_risk_limit_commit: false,
                        max_order_submit_rate: presets.max_order_submit_rate.clone(),
                        max_order_modify_rate: presets.max_order_modify_rate.clone(),
                        book_feed: presets.book_feed,
                        startup_deadline: None,
                    })
                    .unwrap();
                let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
                let (initial_ctx, mut initial_hosted) =
                    initial_host.spawn_hosted(Some(exit_tx.clone()));
                initial_hosted
                    .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                    .await
                    .unwrap();
                initial_hosted.arm_unexpected_exit();

                let shared_state =
                    new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
                let hot_swap = Rc::new(LiveHotSwapController::new(
                    Environment::Testnet,
                    presets.clone(),
                    factory,
                    Rc::clone(&shared_state),
                    initial_hosted,
                    Some(exit_tx),
                ));
                let endpoint = Endpoint::with_namespace(
                    Environment::Testnet,
                    &next_ns("halted-paused-false"),
                )
                .unwrap();
                let mut listener = LocalListener::bind(&endpoint).unwrap();
                let reporter = Reporter::start().unwrap();
                let reports = reporter.sender();
                let daemon_info = initial_daemon_info(Environment::Testnet, &presets);
                let server = tokio::task::spawn_local({
                    let backend = LocalBackend::Live {
                        state: Rc::clone(&shared_state),
                        hot_swap: Some(Rc::clone(&hot_swap)),
                    };
                    async move {
                        run_with_node_exit(
                            &mut listener,
                            Environment::Testnet,
                            std::future::pending(),
                            backend,
                            reports,
                            daemon_info,
                            Some(exit_rx),
                        )
                        .await
                    }
                });

                let Reply::CommandResult { result, .. } =
                    send_ipc_cmd(&endpoint, "connect clear-risk-limits").await
                else {
                    panic!("expected connect clear-risk-limits ok");
                };
                let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                    panic!("expected AccountConnection");
                };
                assert!(conn.connected);
                assert_eq!(conn.max_order_notional, None);
                assert_eq!(conn.max_market_exposure, None);

                // Immediately after connect, opening orders MUST be rejected with `trading_paused`!
                let open_reply =
                    send_ipc_cmd(&endpoint, "limit buy 0.01 at 50000 for BTC").await;
                let Reply::CommandError { error } = open_reply else {
                    panic!("opening order must be rejected while latched, got {open_reply:?}");
                };
                assert_eq!(error.code, "risk_paused", "{error}");

                let Reply::CommandResult { result, .. } =
                    send_ipc_cmd(&endpoint, "query status").await
                else {
                    panic!("expected query status ok");
                };
                let Some(ExchangeResult::RecoveryStatus(status)) = result.exchange else {
                    panic!("expected RecoveryStatus");
                };
                let summary = status.nuke_task.expect("expected recovered nuke_task");
                assert_eq!(summary.state, NukeTaskState::HaltedForManualReview);
                assert!(summary.latched);

                let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "disconnect").await
                else {
                    panic!("expected disconnect ok");
                };

                send_shutdown(&endpoint).await;
                timeout(Duration::from_secs(5), server)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                hot_swap.shutdown_active_host().await.unwrap();
            }

            // Confirm SQLite persisted `paused = true` and cleared limits after disconnect.
            {
                let db = VeloIntentDatabase::open(&halted_db_path, Environment::Testnet, venue_acct).unwrap();
                let settings = db.load_risk_settings().unwrap();
                assert!(settings.paused);
                assert_eq!(settings.max_order_notional, None);
                assert_eq!(settings.max_market_exposure, None);
            }

            // Part B: In-progress `Canceling` nuke task with persisted `paused = false`:
            //         (1) Birth-time `build_offline_live_for_test` (`defer_risk_limit_commit = true`)
            //             initializes BOTH `paused = true` AND `is_nuke_in_progress() == true`
            //             before the node even spawns;
            //         (2) Hot-swap `connect clear-risk-limits` automatically enforces the pause
            //             latch and rejects opening orders (`trading_paused`).
            let canceling_db_path = dir.path().join("velo-testnet-canceling-paused-false.sqlite3");
            {
                let db = VeloIntentDatabase::open(&canceling_db_path, Environment::Testnet, venue_acct).unwrap();
                db.set_risk_paused(false).unwrap();
                db.upsert_nuke_task(&PersistedNukeTask {
                    task_id: "nuke-canceling-paused-false-1".into(),
                    account_id: venue_acct.to_string(),
                    state: NukeTaskState::Canceling,
                    force_close_all: false,
                    created_at_ms: 1_700_000_000_000,
                    updated_at_ms: 1_700_000_000_200,
                    report_json: None,
                })
                .unwrap();
            }
            {
                let mut host = LiveNodeHost::build_offline_live_for_test(
                    &registry,
                    TraderId::from("TRADER-CANCELING-BIRTH"),
                    registry.default_venue(),
                    venue_acct,
                    true,
                    Some(&canceling_db_path),
                    None,
                    None,
                    None,
                    true,
                    true,
                    None,
                    None,
                )
                .unwrap();
                assert!(
                    host.ctx.risk_gate.status().paused,
                    "Canceling nuke task must latch paused=true from birth"
                );
                assert!(
                    host.ctx.is_nuke_in_progress(),
                    "Canceling nuke task must set is_nuke_in_progress=true from birth"
                );
                host.node.dispose();
                drop(host);
            }

            // Reset `paused = false` to verify hot-swap `connect clear-risk-limits` end-to-end.
            {
                let db = VeloIntentDatabase::open(&canceling_db_path, Environment::Testnet, venue_acct).unwrap();
                db.set_risk_paused(false).unwrap();
            }
            {
                let controls = Arc::new(TestFactoryControls::default());
                let presets = LiveConnectionPresets {
                    max_market_exposure: None,
                    ..default_presets()
                };
                let factory = Box::new(TestLiveHostFactory {
                    registry: Arc::clone(&registry),
                    db_path: canceling_db_path.clone(),
                    controls: Arc::clone(&controls),
                });

                let initial_host = factory
                    .build_host(LiveHostBuildRequest {
                        environment: Environment::Testnet,
                        connect_execution: false,
                        credentials: None,
                        preopened_intent_db: None,
                        ws_action_inflight: presets.ws_action_inflight,
                        max_order_notional: None,
                        max_market_exposure: None,
                        max_account_exposure: None,
                        max_adverse_price_bps: None,
                        max_spread_bps: None,
                        clear_risk_limits: false,
                        defer_risk_limit_commit: false,
                        max_order_submit_rate: presets.max_order_submit_rate.clone(),
                        max_order_modify_rate: presets.max_order_modify_rate.clone(),
                        book_feed: presets.book_feed,
                        startup_deadline: None,
                    })
                    .unwrap();
                let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
                let (initial_ctx, mut initial_hosted) =
                    initial_host.spawn_hosted(Some(exit_tx.clone()));
                initial_hosted
                    .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                    .await
                    .unwrap();
                initial_hosted.arm_unexpected_exit();

                let shared_state =
                    new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
                let hot_swap = Rc::new(LiveHotSwapController::new(
                    Environment::Testnet,
                    presets.clone(),
                    factory,
                    Rc::clone(&shared_state),
                    initial_hosted,
                    Some(exit_tx),
                ));
                let endpoint = Endpoint::with_namespace(
                    Environment::Testnet,
                    &next_ns("canceling-paused-false"),
                )
                .unwrap();
                let mut listener = LocalListener::bind(&endpoint).unwrap();
                let reporter = Reporter::start().unwrap();
                let reports = reporter.sender();
                let daemon_info = initial_daemon_info(Environment::Testnet, &presets);
                let server = tokio::task::spawn_local({
                    let backend = LocalBackend::Live {
                        state: Rc::clone(&shared_state),
                        hot_swap: Some(Rc::clone(&hot_swap)),
                    };
                    async move {
                        run_with_node_exit(
                            &mut listener,
                            Environment::Testnet,
                            std::future::pending(),
                            backend,
                            reports,
                            daemon_info,
                            Some(exit_rx),
                        )
                        .await
                    }
                });

                let Reply::CommandResult { .. } =
                    send_ipc_cmd(&endpoint, "connect clear-risk-limits").await
                else {
                    panic!("expected connect clear-risk-limits ok");
                };

                // Opening order MUST be rejected with `trading_paused`!
                let open_reply =
                    send_ipc_cmd(&endpoint, "limit buy 0.01 at 50000 for BTC").await;
                let Reply::CommandError { error } = open_reply else {
                    panic!("opening order must be rejected on Canceling latch, got {open_reply:?}");
                };
                assert_eq!(error.code, "risk_paused", "{error}");

                // Startup crash-recovery transitions the reportless Canceling task fail-closed
                // into HaltedForManualReview while staying latched.
                let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                loop {
                    let Reply::CommandResult { result, .. } =
                        send_ipc_cmd(&endpoint, "query status").await
                    else {
                        panic!("expected query status ok");
                    };
                    let Some(ExchangeResult::RecoveryStatus(status)) = result.exchange else {
                        panic!("expected RecoveryStatus");
                    };
                    if let Some(summary) = status.nuke_task
                        && summary.state == NukeTaskState::HaltedForManualReview
                        && summary.latched
                    {
                        break;
                    }
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "timed out waiting for Canceling task to settle into latched HaltedForManualReview"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }

                send_shutdown(&endpoint).await;
                timeout(Duration::from_secs(5), server)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                hot_swap.shutdown_active_host().await.unwrap();
            }
        }));
    }

    #[test]
    fn hot_swap_disconnect_rejects_active_algos_and_succeeds_after_cancel_algo() {
        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("velo-testnet-active-algos.sqlite3");
            let registry = Arc::new(VenueRegistry::with_defaults());
            let controls = Arc::new(TestFactoryControls::default());
            let presets = LiveConnectionPresets {
                max_order_notional: None,
                max_market_exposure: None,
                ..default_presets()
            };
            let factory = Box::new(TestLiveHostFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                controls: Arc::clone(&controls),
            });

            let initial_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let (initial_ctx, mut initial_hosted) =
                initial_host.spawn_hosted(Some(exit_tx.clone()));
            initial_hosted
                .wait_until_ready(&initial_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            initial_hosted.arm_unexpected_exit();

            let shared_state =
                new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                initial_hosted,
                Some(exit_tx),
            ));
            let endpoint = Endpoint::with_namespace(
                Environment::Testnet,
                &next_ns("disconnect-active-algos"),
            )
            .unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);
            let server = tokio::task::spawn_local({
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Read-only mode MUST block `query algos` and `cancel algo <id>` fail-closed.
            for expr in ["query algos", "cancel algo ALGO-1"] {
                let Reply::CommandError { error } = send_ipc_cmd(&endpoint, expr).await else {
                    panic!("expected read-only error for {expr}");
                };
                assert_eq!(error.code, "testnet_account_not_configured", "{expr}");
            }

            // 2. Connect live execution, wait for fixture quote, and submit a passive Chase below bid.
            let connect_reply = send_ipc_cmd(&endpoint, "connect").await;
            let Reply::CommandResult { .. } = connect_reply else {
                panic!("expected connect ok, got {connect_reply:?}");
            };
            let btc_id = nautilus_model::identifiers::InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            timeout(Duration::from_secs(3), async {
                loop {
                    let has_quote = {
                        let st = shared_state.borrow();
                        matches!(&*st, LiveSlotState::Ready(slot) if slot.ctx.cache.borrow().quote(&btc_id).is_some())
                    };
                    if has_quote {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            // Chase buy 0.010 to 40000 rests passively at 40000 (below fixture ask ~50000) so it stays active!
            let Reply::CommandResult { result, .. } =
                send_ipc_cmd(&endpoint, "chase buy 0.010 to 40000 for BTC").await
            else {
                panic!("expected chase submit ok");
            };
            let Some(ExchangeResult::SmartOrder(summary)) = result.exchange else {
                panic!("expected SmartOrder summary");
            };
            assert_eq!(summary.status, "active");
            let parent_id = summary.parent_id.clone();

            // 3. `query algos` returns the active smart order.
            let Reply::CommandResult { result, .. } =
                send_ipc_cmd(&endpoint, "query algos for BTC").await
            else {
                panic!("expected query algos ok");
            };
            let Some(ExchangeResult::SmartOrders(algos)) = result.exchange else {
                panic!("expected SmartOrders list");
            };
            assert_eq!(algos.len(), 1);
            assert_eq!(algos[0].parent_id, parent_id);
            assert_eq!(algos[0].status, "active");

            // 4. `disconnect` MUST be rejected with `active_algos_present`!
            let Reply::CommandError { error } = send_ipc_cmd(&endpoint, "disconnect").await else {
                panic!("expected disconnect to reject while active smart order exists");
            };
            assert_eq!(error.code, "active_algos_present", "{error}");

            // 5. `cancel algo <parent-id>` cancels cleanly and then `disconnect` succeeds!
            let Reply::CommandResult { result, .. } =
                send_ipc_cmd(&endpoint, &format!("cancel algo {parent_id}")).await
            else {
                panic!("expected cancel algo ok");
            };
            let Some(ExchangeResult::SmartOrder(canceled)) = result.exchange else {
                panic!("expected SmartOrder cancel summary");
            };
            assert_eq!(canceled.status, "canceled");

            let Reply::CommandResult { result, .. } =
                send_ipc_cmd(&endpoint, "disconnect").await
            else {
                panic!("expected disconnect to succeed after cancel algo");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection status");
            };
            assert!(!conn.connected);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
        }));
    }

    fn run_slow_reconcile_hot_swap_scenario(
        ns_prefix: &str,
        baseline_meta_delay: Duration,
        initial_grace: Duration,
        startup_timeout: Duration,
    ) {
        use futures_util::{SinkExt, StreamExt};
        use serde_json::{Value, json};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
            sync::{Notify, broadcast},
        };
        use tokio_tungstenite::tungstenite::Message;
        use velo_command::protocol::RecoveryState;

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join(format!("{ns_prefix}.sqlite3"));

            struct SlowMockVenue {
                baseline_meta_delay: Duration,
                meta_delayed_once: AtomicBool,
                twap_seen: AtomicBool,
                snapshot_released: AtomicBool,
                snapshot_entered: Notify,
                snapshot_release: Notify,
                next_oid: std::sync::atomic::AtomicU64,
                ws_tx: broadcast::Sender<Value>,
            }

            let (ws_tx, _) = broadcast::channel(32);
            let venue_state = Arc::new(SlowMockVenue {
                baseline_meta_delay,
                meta_delayed_once: AtomicBool::new(false),
                twap_seen: AtomicBool::new(false),
                snapshot_released: AtomicBool::new(false),
                snapshot_entered: Notify::new(),
                snapshot_release: Notify::new(),
                next_oid: std::sync::atomic::AtomicU64::new(91_000),
                ws_tx,
            });

            // Spawn loopback mock HTTP /info server.
            let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_addr = http_listener.local_addr().unwrap();
            let http_state = Arc::clone(&venue_state);
            let http_task = tokio::spawn(async move {
                while let Ok((mut stream, _)) = http_listener.accept().await {
                    let state = Arc::clone(&http_state);
                    tokio::spawn(async move {
                        let mut buf = Vec::with_capacity(4096);
                        let mut tmp = [0u8; 2048];
                        let mut header_end = None;
                        let mut content_len = 0usize;
                        while let Ok(n) = stream.read(&mut tmp).await {
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let headers = String::from_utf8_lossy(&buf[..pos]);
                                for line in headers.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.eq_ignore_ascii_case("content-length")
                                    {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(hend) = header_end
                                && buf.len() >= hend + content_len
                            {
                                break;
                            }
                        }
                        let Some(hend) = header_end else {
                            return;
                        };
                        let req: Value =
                            serde_json::from_slice(&buf[hend..]).unwrap_or(Value::Null);
                        let req_type = req.get("type").and_then(Value::as_str).unwrap_or("");
                        let resp = match req_type {
                            "allPerpMetas" => {
                                if !state.baseline_meta_delay.is_zero()
                                    && !state.meta_delayed_once.swap(true, Ordering::SeqCst)
                                {
                                    tokio::time::sleep(state.baseline_meta_delay).await;
                                }
                                json!([{
                                    "universe": [{
                                        "name": "BTC",
                                        "szDecimals": 4,
                                        "maxLeverage": 50,
                                        "onlyIsolated": false
                                    }]
                                }])
                            }
                            "perpDexs" => json!([null]),
                            "meta" => json!({
                                "universe": [{
                                    "name": "BTC",
                                    "szDecimals": 4,
                                    "maxLeverage": 50,
                                    "onlyIsolated": false
                                }]
                            }),
                            "spotMeta" => json!({
                                "tokens": [{
                                    "name": "USDC",
                                    "szDecimals": 8,
                                    "weiDecimals": 8,
                                    "index": 0,
                                    "tokenId": "0x00000000000000000000000000000000",
                                    "isCanonical": true
                                }],
                                "universe": []
                            }),
                            "metaAndAssetCtxs" => json!([
                                {
                                    "universe": [{
                                        "name": "BTC",
                                        "szDecimals": 4,
                                        "maxLeverage": 50,
                                        "onlyIsolated": false
                                    }]
                                },
                                [{
                                    "funding": "0.0001",
                                    "openInterest": "100.0",
                                    "prevDayPx": "50000.0",
                                    "dayNtlVlm": "1000000.0",
                                    "premium": "0.0",
                                    "oraclePx": "50000.0",
                                    "markPx": "50000.0",
                                    "midPx": "50000.0",
                                    "impactPxs": ["49999.0", "50001.0"]
                                }]
                            ]),
                            "l2Book" => json!({
                                "coin": "BTC",
                                "time": std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap()
                                    .as_millis() as u64,
                                "levels": [
                                    [{"px": "50000.0", "sz": "2.0", "n": 1}],
                                    [{"px": "50001.0", "sz": "2.0", "n": 1}]
                                ]
                            }),
                            "twapHistory" => {
                                state.twap_seen.store(true, Ordering::SeqCst);
                                json!([])
                            }
                            "clearinghouseState" => {
                                if state.twap_seen.load(Ordering::SeqCst)
                                    && !state.snapshot_released.load(Ordering::SeqCst)
                                {
                                    state.snapshot_entered.notify_waiters();
                                    while !state.snapshot_released.load(Ordering::SeqCst) {
                                        state.snapshot_release.notified().await;
                                    }
                                }
                                json!({
                                    "assetPositions": [{
                                        "type": "oneWay",
                                        "position": {
                                            "coin": "BTC",
                                            "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                            "entryPx": "50000.0",
                                            "leverage": { "type": "cross", "value": 5 },
                                            "liquidationPx": "25000.0",
                                            "marginUsed": "1000.0",
                                            "maxLeverage": 50,
                                            "positionValue": "5000.0",
                                            "returnOnEquity": "0.0",
                                            "szi": "0.1",
                                            "unrealizedPnl": "0.0"
                                        }
                                    }],
                                    "crossMaintenanceMarginUsed": "0.0",
                                    "crossMarginSummary": {
                                        "accountValue": "100000.0",
                                        "totalMarginUsed": "1000.0",
                                        "totalNtlPos": "5000.0",
                                        "totalRawUsd": "100000.0"
                                    },
                                    "marginSummary": {
                                        "accountValue": "100000.0",
                                        "totalMarginUsed": "1000.0",
                                        "totalNtlPos": "5000.0",
                                        "totalRawUsd": "100000.0"
                                    },
                                    "time": 1_700_000_000_000u64,
                                    "withdrawable": "99000.0"
                                })
                            }
                            "spotClearinghouseState" => json!({ "balances": [] }),
                            "userAbstraction" => json!("disabled"),
                            _ => json!([]),
                        };
                        let body = serde_json::to_vec(&resp).unwrap();
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                    });
                }
            });

            // Spawn loopback mock WS server.
            let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_addr = ws_listener.local_addr().unwrap();
            let ws_state = Arc::clone(&venue_state);
            let ws_task = tokio::spawn(async move {
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let state = Arc::clone(&ws_state);
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        let mut bcast = state.ws_tx.subscribe();
                        loop {
                            tokio::select! {
                                Ok(ev) = bcast.recv() => {
                                    if ws.send(Message::Text(ev.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = ws.next() => {
                                    let Some(Ok(msg)) = msg else { break; };
                                    let Message::Text(text) = msg else { continue; };
                                    let Ok(val) = serde_json::from_str::<Value>(&text) else { continue; };
                                    match val.get("method").and_then(Value::as_str).unwrap_or("") {
                                        "ping" => {
                                            let _ = ws.send(Message::Text(json!({"channel":"pong"}).to_string().into())).await;
                                        }
                                        "subscribe" => {
                                            let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                                            let ack = json!({
                                                "channel": "subscriptionResponse",
                                                "data": { "method": "subscribe", "subscription": sub }
                                            });
                                            let _ = ws.send(Message::Text(ack.to_string().into())).await;
                                        }
                                        "post" => {
                                            let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                                            let action = val.pointer("/request/payload/action").cloned().unwrap_or(Value::Null);
                                            let action_type = action.get("type").and_then(Value::as_str).unwrap_or("");
                                            let mut pushes = Vec::new();
                                            let payload = match action_type {
                                                "order" => {
                                                    let orders = action.get("orders").and_then(Value::as_array).cloned().unwrap_or_default();
                                                    let mut statuses = Vec::new();
                                                    for o in orders {
                                                        let oid = state.next_oid.fetch_add(1, Ordering::SeqCst);
                                                        let cloid = o.get("c").and_then(Value::as_str).map(ToOwned::to_owned);
                                                        let side = if o.get("b").and_then(Value::as_bool).unwrap_or(true) { "B" } else { "A" };
                                                        let px = o.get("p").and_then(Value::as_str).unwrap_or("50000.0").to_owned();
                                                        let sz = o.get("s").and_then(Value::as_str).unwrap_or("0.01").to_owned();
                                                        statuses.push(json!({"resting": {"oid": oid}}));
                                                        pushes.push(json!({
                                                            "channel": "orderUpdates",
                                                            "data": [{
                                                                "order": {
                                                                    "coin": "BTC",
                                                                    "side": side,
                                                                    "limitPx": px,
                                                                    "sz": sz,
                                                                    "oid": oid,
                                                                    "timestamp": 1_700_000_001_000u64,
                                                                    "origSz": sz,
                                                                    "cloid": cloid
                                                                },
                                                                "status": "open",
                                                                "statusTimestamp": 1_700_000_001_000u64
                                                            }]
                                                        }));
                                                    }
                                                    json!({
                                                        "status": "ok",
                                                        "response": { "type": "order", "data": { "statuses": statuses } }
                                                    })
                                                }
                                                "cancel" | "cancelByCloid" => {
                                                    let cancels = action.get("cancels").and_then(Value::as_array).cloned().unwrap_or_default();
                                                    let statuses: Vec<Value> = cancels.iter().map(|_| json!("success")).collect();
                                                    for c in cancels {
                                                        let oid = c.get("o").and_then(Value::as_u64).unwrap_or(91_000);
                                                        let cloid = c.get("cloid").and_then(Value::as_str).map(ToOwned::to_owned);
                                                        pushes.push(json!({
                                                            "channel": "orderUpdates",
                                                            "data": [{
                                                                "order": {
                                                                    "coin": "BTC",
                                                                    "side": "A",
                                                                    "limitPx": "51000.0",
                                                                    "sz": "0.01",
                                                                    "oid": oid,
                                                                    "timestamp": 1_700_000_002_000u64,
                                                                    "origSz": "0.01",
                                                                    "cloid": cloid
                                                                },
                                                                "status": "canceled",
                                                                "statusTimestamp": 1_700_000_002_000u64
                                                            }]
                                                        }));
                                                    }
                                                    json!({
                                                        "status": "ok",
                                                        "response": { "type": "cancel", "data": { "statuses": statuses } }
                                                    })
                                                }
                                                _ => json!({ "status": "ok", "response": { "type": "default" } }),
                                            };
                                            let resp = json!({
                                                "channel": "post",
                                                "data": {
                                                    "id": req_id,
                                                    "response": { "type": "action", "payload": payload }
                                                }
                                            });
                                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                                            for push in pushes {
                                                let _ = state.ws_tx.send(push);
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                    });
                }
            });

            struct SlowMockFactory {
                registry: Arc<VenueRegistry>,
                db_path: PathBuf,
                http_url: String,
                ws_url: String,
                initial_grace: Duration,
                startup_timeout: Duration,
            }

            impl LiveHostFactory for SlowMockFactory {
                fn load_credentials(
                    &self,
                    _environment: Environment,
                ) -> Result<VenueCredentials, CommandError> {
                    Ok(test_credentials())
                }

                fn open_intent_db(
                    &self,
                    _environment: Environment,
                ) -> Result<Option<VeloIntentDatabase>, CommandError> {
                    let venue = self.registry.default_venue();
                    let account_id = AccountId::from(format!("{venue}-001").as_str());
                    let db = VeloIntentDatabase::open(&self.db_path, Environment::Testnet, account_id)
                        .map_err(|err| CommandError::new(err.code(), err.to_string()))?;
                    Ok(Some(db))
                }

                fn build_host(
                    &self,
                    req: LiveHostBuildRequest,
                ) -> Result<LiveNodeHost, CommandError> {
                    let venue = self.registry.default_venue();
                    let trader_id = TraderId::from("TRADER-TESTNET");
                    let account_id = AccountId::from(format!("{venue}-001").as_str());
                    if !req.connect_execution {
                        return LiveNodeHost::build_offline_live_for_test(
                            &self.registry,
                            trader_id,
                            venue,
                            account_id,
                            false,
                            None,
                            None,
                            None,
                            None,
                            false,
                            false,
                            Some(&req.max_order_submit_rate),
                            Some(&req.max_order_modify_rate),
                        )
                        .map_err(|e| CommandError::new("readonly_build_failed", e.to_string()));
                    }
                    let cfg = LiveNodeHostConfig {
                        trader_id,
                        venue,
                        venue_env: VenueEnvironment::Testnet,
                        account_id,
                        credentials: req.credentials,
                        live_options: VenueLiveOptions {
                            environment: VenueEnvironment::Testnet,
                            account_id: Some(account_id),
                            connect_execution: true,
                            ws_action_limit: req.ws_action_inflight,
                            book_feed: req.book_feed,
                            base_url_http: Some(self.http_url.clone()),
                            base_url_ws: Some(self.ws_url.clone()),
                            ..VenueLiveOptions::default()
                        },
                        intent_db_path: None,
                        preopened_intent_db: req.preopened_intent_db,
                        max_order_notional: req.max_order_notional,
                        max_market_exposure: req.max_market_exposure,
                        max_account_exposure: req.max_account_exposure,
                        max_adverse_price_bps: req.max_adverse_price_bps,
                        max_spread_bps: req.max_spread_bps,
                        clear_risk_limits: req.clear_risk_limits,
                        defer_risk_limit_commit: req.defer_risk_limit_commit,
                        max_order_submit_rate: Some(req.max_order_submit_rate),
                        max_order_modify_rate: Some(req.max_order_modify_rate),
                    };
                    let mut host = LiveNodeHost::build(&self.registry, cfg).map_err(|e| {
                        CommandError::new("testnet_execution_init_failed", e.to_string())
                    })?;
                    host.set_initial_reconcile_grace(self.initial_grace);
                    host.set_startup_deadline(req.startup_deadline);
                    Ok(host)
                }

                fn startup_timeout(&self) -> Duration {
                    self.startup_timeout
                }
            }

            let registry = Arc::new(VenueRegistry::with_defaults());
            let presets = default_presets();
            let factory: Box<dyn LiveHostFactory> = Box::new(SlowMockFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: format!("http://{http_addr}/info"),
                ws_url: format!("ws://{ws_addr}/ws"),
                initial_grace,
                startup_timeout,
            });
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns(ns_prefix);
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Issue `connect --max-market-exposure 30000` while venue position snapshot is held
            //    slow past `initial_reconcile_grace`: `connect` MUST succeed cleanly (stay live,
            //    NEVER roll back to read-only!).
            let Reply::CommandResult { result, .. } =
                send_ipc_cmd(&endpoint, "connect max-exposure 30000").await
            else {
                panic!("expected slow-reconcile connect to succeed into degraded mode");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection result");
            };
            assert!(conn.connected, "connect must succeed and keep host live");
            assert!(
                query_info(&endpoint).await.execute_enabled,
                "daemon must remain in live execute mode (not rolled back to read-only)"
            );

            // 2. `query status` MUST report `WaitingForReconciliation`.
            let Reply::CommandResult { result, .. } =
                send_ipc_cmd(&endpoint, "query status").await
            else {
                panic!("expected query status ok");
            };
            let Some(ExchangeResult::RecoveryStatus(degraded)) = result.exchange else {
                panic!("expected RecoveryStatus");
            };
            assert_eq!(
                degraded.state,
                RecoveryState::WaitingForReconciliation,
                "slow initial reconciliation must publish WaitingForReconciliation: {degraded:?}"
            );
            assert!(
                degraded.last_error.is_some(),
                "expected in-progress/degraded diagnostic in last_error: {degraded:?}"
            );

            // 3. Opening orders MUST fail closed immediately while reduce-only + cancel succeed!
            let Reply::CommandError { error: open_err } =
                send_ipc_cmd(&endpoint, "limit buy 0.01 at 50000 for BTC").await
            else {
                panic!("opening order must fail closed while WaitingForReconciliation");
            };
            assert!(
                matches!(
                    open_err.code.as_str(),
                    "reconciliation_required" | "risk_market_limit"
                ),
                "{open_err}"
            );

            let Reply::CommandResult { .. } =
                send_ipc_cmd(&endpoint, "limit sell 0.01 at 51000 reduce for BTC").await
            else {
                panic!("reduce-only order must succeed while WaitingForReconciliation");
            };

            let Reply::CommandResult { .. } =
                send_ipc_cmd(&endpoint, "cancel all for BTC").await
            else {
                panic!("cancel must succeed while WaitingForReconciliation");
            };

            // 4. Release the slow venue snapshot -> background watcher automatically promotes
            //    status to `Ready` and admits opening orders!
            venue_state.snapshot_released.store(true, Ordering::SeqCst);
            venue_state.snapshot_release.notify_waiters();

            timeout(Duration::from_secs(5), async {
                loop {
                    let Reply::CommandResult { result, .. } =
                        send_ipc_cmd(&endpoint, "query status").await
                    else {
                        panic!("expected query status ok");
                    };
                    if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                        && st.state == RecoveryState::Ready
                        && st.last_error.is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("background reconciliation must promote status to Ready once venue responds");

            let Reply::CommandResult { .. } =
                send_ipc_cmd(&endpoint, "limit buy 0.01 at 50000 for BTC").await
            else {
                panic!("opening order must succeed once background reconciliation reaches Ready");
            };

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
            http_task.abort();
            ws_task.abort();
        }));
    }

    #[test]
    fn hot_swap_slow_venue_reconcile_connects_degraded_and_auto_recovers_to_ready() {
        run_slow_reconcile_hot_swap_scenario(
            "slow-reconcile",
            Duration::ZERO,
            Duration::from_millis(250),
            Duration::from_secs(6),
        );
    }

    #[test]
    fn hot_swap_near_deadline_baseline_startup_still_connects_degraded_and_recovers() {
        // Baseline startup consumes 2.2s of a 3.0s `startup_timeout()` (leaving only ~0.8s, which
        // is strictly smaller than the 4.0s configured `initial_reconcile_grace` and inside the 1s
        // signaling headroom). Deadline coordination MUST clamp effective grace to 0, publish
        // degraded `WaitingForReconciliation` before the 3.0s deadline expires (no rollback!), and
        // auto-recover to `Ready` once the slow snapshot completes.
        run_slow_reconcile_hot_swap_scenario(
            "near-deadline",
            Duration::from_millis(2_200),
            Duration::from_secs(4),
            Duration::from_secs(3),
        );
    }

    #[derive(Clone, Copy, Eq, PartialEq)]
    enum SlowNukeFailureMode {
        None,
        TerminalWriteWithRestart,
        ReducingWriteScopedNuke,
        CorruptNukeTasksRead,
    }

    fn run_slow_nuke_ipc_scenario(ns_prefix: &str, mode: SlowNukeFailureMode) {
        use futures_util::{SinkExt, StreamExt};
        use rust_decimal::Decimal;
        use serde_json::{Value, json};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
            sync::{Notify, broadcast},
        };
        use tokio_tungstenite::tungstenite::Message;
        use velo_command::protocol::{NukeTaskState, RecoveryState};

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join(format!("{ns_prefix}.sqlite3"));

            struct SlowNukeVenue {
                btc_szi: std::sync::Mutex<Decimal>,
                hold_nuke_ch: AtomicBool,
                ch_held_entered: Notify,
                ch_release: Notify,
                next_oid: std::sync::atomic::AtomicU64,
                next_tid: std::sync::atomic::AtomicU64,
                dispatched_actions: std::sync::atomic::AtomicU64,
                ws_tx: broadcast::Sender<Value>,
            }

            let (ws_tx, _) = broadcast::channel(32);
            let venue_state = Arc::new(SlowNukeVenue {
                btc_szi: std::sync::Mutex::new("0.02".parse().unwrap()),
                hold_nuke_ch: AtomicBool::new(false),
                ch_held_entered: Notify::new(),
                ch_release: Notify::new(),
                next_oid: std::sync::atomic::AtomicU64::new(93_000),
                next_tid: std::sync::atomic::AtomicU64::new(700_000),
                dispatched_actions: std::sync::atomic::AtomicU64::new(0),
                ws_tx,
            });

            let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_addr = http_listener.local_addr().unwrap();
            let http_state = Arc::clone(&venue_state);
            let http_task = tokio::spawn(async move {
                while let Ok((mut stream, _)) = http_listener.accept().await {
                    let state = Arc::clone(&http_state);
                    tokio::spawn(async move {
                        let mut buf = Vec::with_capacity(4096);
                        let mut tmp = [0u8; 2048];
                        let mut header_end = None;
                        let mut content_len = 0usize;
                        while let Ok(n) = stream.read(&mut tmp).await {
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let headers = String::from_utf8_lossy(&buf[..pos]);
                                for line in headers.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.eq_ignore_ascii_case("content-length")
                                    {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(hend) = header_end
                                && buf.len() >= hend + content_len
                            {
                                break;
                            }
                        }
                        let Some(hend) = header_end else {
                            return;
                        };
                        let req: Value =
                            serde_json::from_slice(&buf[hend..]).unwrap_or(Value::Null);
                        let req_type = req.get("type").and_then(Value::as_str).unwrap_or("");
                        let resp = match req_type {
                            "allPerpMetas" => json!([{
                                "universe": [
                                    {
                                        "name": "BTC",
                                        "szDecimals": 4,
                                        "maxLeverage": 50,
                                        "onlyIsolated": false
                                    },
                                    {
                                        "name": "ETH",
                                        "szDecimals": 4,
                                        "maxLeverage": 50,
                                        "onlyIsolated": false
                                    }
                                ]
                            }]),
                            "perpDexs" => json!([null]),
                            "meta" => json!({
                                "universe": [
                                    {
                                        "name": "BTC",
                                        "szDecimals": 4,
                                        "maxLeverage": 50,
                                        "onlyIsolated": false
                                    },
                                    {
                                        "name": "ETH",
                                        "szDecimals": 4,
                                        "maxLeverage": 50,
                                        "onlyIsolated": false
                                    }
                                ]
                            }),
                            "spotMeta" => json!({
                                "tokens": [{
                                    "name": "USDC",
                                    "szDecimals": 8,
                                    "weiDecimals": 8,
                                    "index": 0,
                                    "tokenId": "0x00000000000000000000000000000000",
                                    "isCanonical": true
                                }],
                                "universe": []
                            }),
                            "metaAndAssetCtxs" => json!([
                                {
                                    "universe": [
                                        {
                                            "name": "BTC",
                                            "szDecimals": 4,
                                            "maxLeverage": 50,
                                            "onlyIsolated": false
                                        },
                                        {
                                            "name": "ETH",
                                            "szDecimals": 4,
                                            "maxLeverage": 50,
                                            "onlyIsolated": false
                                        }
                                    ]
                                },
                                [
                                    {
                                        "funding": "0.0001",
                                        "openInterest": "100.0",
                                        "prevDayPx": "50000.0",
                                        "dayNtlVlm": "1000000.0",
                                        "premium": "0.0",
                                        "oraclePx": "50000.0",
                                        "markPx": "50000.0",
                                        "midPx": "50000.0",
                                        "impactPxs": ["49999.0", "50001.0"]
                                    },
                                    {
                                        "funding": "0.0001",
                                        "openInterest": "100.0",
                                        "prevDayPx": "3000.0",
                                        "dayNtlVlm": "1000000.0",
                                        "premium": "0.0",
                                        "oraclePx": "3000.0",
                                        "markPx": "3000.0",
                                        "midPx": "3000.0",
                                        "impactPxs": ["2999.0", "3001.0"]
                                    }
                                ]
                            ]),
                            "l2Book" => {
                                let coin = req.get("coin").and_then(Value::as_str).unwrap_or("BTC");
                                let (bid, ask) = if coin == "ETH" {
                                    ("3000.0", "3001.0")
                                } else {
                                    ("50000.0", "50001.0")
                                };
                                json!({
                                    "coin": coin,
                                    "time": std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap()
                                        .as_millis() as u64,
                                    "levels": [
                                        [{"px": bid, "sz": "2.0", "n": 1}],
                                        [{"px": ask, "sz": "2.0", "n": 1}]
                                    ]
                                })
                            }
                            "clearinghouseState" => {
                                while state.hold_nuke_ch.load(Ordering::SeqCst) {
                                    state.ch_held_entered.notify_waiters();
                                    state.ch_release.notified().await;
                                }
                                let szi = *state.btc_szi.lock().unwrap();
                                let asset_positions = if szi.is_zero() {
                                    vec![]
                                } else {
                                    vec![json!({
                                        "type": "oneWay",
                                        "position": {
                                            "coin": "BTC",
                                            "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                            "entryPx": "50000.0",
                                            "leverage": { "type": "cross", "value": 5 },
                                            "liquidationPx": "25000.0",
                                            "marginUsed": "200.0",
                                            "maxLeverage": 50,
                                            "positionValue": (szi.abs() * Decimal::from(50_000)).normalize().to_string(),
                                            "returnOnEquity": "0.0",
                                            "szi": szi.normalize().to_string(),
                                            "unrealizedPnl": "0.0"
                                        }
                                    })]
                                };
                                json!({
                                    "assetPositions": asset_positions,
                                    "crossMaintenanceMarginUsed": "0.0",
                                    "crossMarginSummary": {
                                        "accountValue": "100000.0",
                                        "totalMarginUsed": "200.0",
                                        "totalNtlPos": "1000.0",
                                        "totalRawUsd": "100000.0"
                                    },
                                    "marginSummary": {
                                        "accountValue": "100000.0",
                                        "totalMarginUsed": "200.0",
                                        "totalNtlPos": "1000.0",
                                        "totalRawUsd": "100000.0"
                                    },
                                    "time": 1_700_000_000_000u64,
                                    "withdrawable": "99800.0"
                                })
                            }
                            "spotClearinghouseState" => json!({ "balances": [] }),
                            "userAbstraction" => json!("disabled"),
                            _ => json!([]),
                        };
                        let body = serde_json::to_vec(&resp).unwrap();
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                    });
                }
            });

            let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_addr = ws_listener.local_addr().unwrap();
            let ws_state = Arc::clone(&venue_state);
            let ws_task = tokio::spawn(async move {
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let state = Arc::clone(&ws_state);
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        let mut bcast = state.ws_tx.subscribe();
                        loop {
                            tokio::select! {
                                Ok(ev) = bcast.recv() => {
                                    if ws.send(Message::Text(ev.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = ws.next() => {
                                    let Some(Ok(msg)) = msg else { break; };
                                    let Message::Text(text) = msg else { continue; };
                                    let Ok(val) = serde_json::from_str::<Value>(&text) else { continue; };
                                    match val.get("method").and_then(Value::as_str).unwrap_or("") {
                                        "ping" => {
                                            let _ = ws.send(Message::Text(json!({"channel":"pong"}).to_string().into())).await;
                                        }
                                        "subscribe" => {
                                            let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                                            let ack = json!({
                                                "channel": "subscriptionResponse",
                                                "data": { "method": "subscribe", "subscription": sub }
                                            });
                                            let _ = ws.send(Message::Text(ack.to_string().into())).await;
                                        }
                                        "post" => {
                                            state.dispatched_actions.fetch_add(1, Ordering::SeqCst);
                                            let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                                            let action = val.pointer("/request/payload/action").cloned().unwrap_or(Value::Null);
                                            let action_type = action.get("type").and_then(Value::as_str).unwrap_or("");
                                            let mut pushes = Vec::new();
                                            let payload = match action_type {
                                                "order" => {
                                                    let orders = action.get("orders").and_then(Value::as_array).cloned().unwrap_or_default();
                                                    let mut statuses = Vec::new();
                                                    let mut updates = Vec::new();
                                                    for o in orders {
                                                        let oid = state.next_oid.fetch_add(1, Ordering::SeqCst);
                                                        let tid = state.next_tid.fetch_add(1, Ordering::SeqCst);
                                                        let cloid = o.get("c").and_then(Value::as_str).map(ToOwned::to_owned);
                                                        let is_buy = o.get("b").and_then(Value::as_bool).unwrap_or(true);
                                                        let side = if is_buy { "B" } else { "A" };
                                                        let px = o.get("p").and_then(Value::as_str).unwrap_or("50000.0").to_owned();
                                                        let sz = o.get("s").and_then(Value::as_str).unwrap_or("0.02").to_owned();
                                                        let sz_dec: Decimal = sz.parse().unwrap_or(Decimal::ZERO);
                                                        let start_pos = {
                                                            let mut pos = state.btc_szi.lock().unwrap();
                                                            let prev = *pos;
                                                            if is_buy {
                                                                *pos += sz_dec;
                                                            } else {
                                                                *pos -= sz_dec;
                                                            }
                                                            prev.normalize().to_string()
                                                        };
                                                        let mut filled = json!({
                                                            "totalSz": sz,
                                                            "avgPx": px,
                                                            "oid": oid
                                                        });
                                                        if let Some(ref c) = cloid {
                                                            filled["cloid"] = json!(c);
                                                        }
                                                        statuses.push(json!({"filled": filled}));
                                                        let mut order_obj = json!({
                                                            "coin": "BTC",
                                                            "side": side,
                                                            "limitPx": px,
                                                            "sz": "0.0",
                                                            "oid": oid,
                                                            "timestamp": 1_700_000_000_020u64,
                                                            "origSz": sz
                                                        });
                                                        if let Some(ref c) = cloid {
                                                            order_obj["cloid"] = json!(c);
                                                        }
                                                        updates.push(json!({
                                                            "order": order_obj,
                                                            "status": "filled",
                                                            "statusTimestamp": 1_700_000_000_020u64
                                                        }));
                                                        let mut fill_obj = json!({
                                                            "coin": "BTC",
                                                            "px": px,
                                                            "sz": sz,
                                                            "side": side,
                                                            "time": 1_700_000_000_020u64,
                                                            "startPosition": start_pos,
                                                            "dir": if is_buy { "Open Long" } else { "Close Long" },
                                                            "closedPnl": "0.0",
                                                            "hash": format!("0x{tid:016x}"),
                                                            "oid": oid,
                                                            "crossed": true,
                                                            "fee": "0.0",
                                                            "tid": tid,
                                                            "feeToken": "USDC"
                                                        });
                                                        if let Some(ref c) = cloid {
                                                            fill_obj["cloid"] = json!(c);
                                                        }
                                                        pushes.push(json!({
                                                            "channel": "userEvents",
                                                            "data": { "fills": [fill_obj] }
                                                        }));
                                                    }
                                                    if !updates.is_empty() {
                                                        pushes.insert(0, json!({
                                                            "channel": "orderUpdates",
                                                            "data": updates
                                                        }));
                                                    }
                                                    json!({"type": "order", "data": {"statuses": statuses}})
                                                }
                                                _ => json!({"type": "cancel", "data": {"statuses": ["success"]}}),
                                            };
                                            let reply = json!({
                                                "channel": "post",
                                                "data": {
                                                    "id": req_id,
                                                    "response": {
                                                        "type": "action",
                                                        "payload": { "status": "ok", "response": payload }
                                                    }
                                                }
                                            });
                                            let _ = ws.send(Message::Text(reply.to_string().into())).await;
                                            for push in pushes {
                                                let _ = state.ws_tx.send(push);
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                    });
                }
            });

            struct SlowNukeMockFactory {
                registry: Arc<VenueRegistry>,
                db_path: PathBuf,
                http_url: String,
                ws_url: String,
                nuke_inline_wait: Duration,
            }

            impl LiveHostFactory for SlowNukeMockFactory {
                fn load_credentials(
                    &self,
                    _environment: Environment,
                ) -> Result<VenueCredentials, CommandError> {
                    Ok(test_credentials())
                }

                fn open_intent_db(
                    &self,
                    _environment: Environment,
                ) -> Result<Option<VeloIntentDatabase>, CommandError> {
                    let venue = self.registry.default_venue();
                    let account_id = AccountId::from(format!("{venue}-001").as_str());
                    let db = VeloIntentDatabase::open(&self.db_path, Environment::Testnet, account_id)
                        .map_err(|err| CommandError::new(err.code(), err.to_string()))?;
                    Ok(Some(db))
                }

                fn build_host(
                    &self,
                    req: LiveHostBuildRequest,
                ) -> Result<LiveNodeHost, CommandError> {
                    let venue = self.registry.default_venue();
                    let trader_id = TraderId::from("TRADER-SLOW-NUKE-IPC");
                    let account_id = AccountId::from(format!("{venue}-001").as_str());
                    if !req.connect_execution {
                        return LiveNodeHost::build_offline_live_for_test(
                            &self.registry,
                            trader_id,
                            venue,
                            account_id,
                            false,
                            None,
                            None,
                            None,
                            None,
                            false,
                            false,
                            Some(&req.max_order_submit_rate),
                            Some(&req.max_order_modify_rate),
                        )
                        .map_err(|e| CommandError::new("readonly_build_failed", e.to_string()));
                    }
                    let cfg = LiveNodeHostConfig {
                        trader_id,
                        venue,
                        venue_env: VenueEnvironment::Testnet,
                        account_id,
                        credentials: req.credentials,
                        live_options: VenueLiveOptions {
                            environment: VenueEnvironment::Testnet,
                            account_id: Some(account_id),
                            connect_execution: true,
                            ws_action_limit: req.ws_action_inflight,
                            book_feed: req.book_feed,
                            base_url_http: Some(self.http_url.clone()),
                            base_url_ws: Some(self.ws_url.clone()),
                            ..VenueLiveOptions::default()
                        },
                        intent_db_path: None,
                        preopened_intent_db: req.preopened_intent_db,
                        max_order_notional: req.max_order_notional,
                        max_market_exposure: req.max_market_exposure,
                        max_account_exposure: req.max_account_exposure,
                        max_adverse_price_bps: req.max_adverse_price_bps,
                        max_spread_bps: req.max_spread_bps,
                        clear_risk_limits: req.clear_risk_limits,
                        defer_risk_limit_commit: req.defer_risk_limit_commit,
                        max_order_submit_rate: Some(req.max_order_submit_rate),
                        max_order_modify_rate: Some(req.max_order_modify_rate),
                    };
                    let mut host = LiveNodeHost::build(&self.registry, cfg).map_err(|e| {
                        CommandError::new("testnet_execution_init_failed", e.to_string())
                    })?;
                    host.set_startup_deadline(req.startup_deadline);
                    host.set_nuke_inline_wait(self.nuke_inline_wait);
                    Ok(host)
                }

                fn startup_timeout(&self) -> Duration {
                    Duration::from_secs(10)
                }
            }

            let registry = Arc::new(VenueRegistry::with_defaults());
            let presets = default_presets();
            let factory: Box<dyn LiveHostFactory> = Box::new(SlowNukeMockFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: format!("http://{http_addr}/info"),
                ws_url: format!("ws://{ws_addr}/ws"),
                nuke_inline_wait: Duration::from_millis(300),
            });
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns(ns_prefix);
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // Connect cleanly with fast initial startup.
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected connect to succeed");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected);

            if mode == SlowNukeFailureMode::CorruptNukeTasksRead {
                // Verify account starts unpaused.
                let Reply::CommandResult { result, .. } =
                    send_ipc_cmd(&endpoint, "query risk").await
                else {
                    panic!("expected query risk ok");
                };
                let Some(ExchangeResult::RiskStatus(initial_risk)) = result.exchange else {
                    panic!("expected RiskStatus");
                };
                assert!(!initial_risk.paused, "account must start unpaused");

                // 1. Insert a corrupt-state row into `nuke_tasks` while `account_risk_settings`
                //    and `order_intents` remain writable.
                {
                    let conn = rusqlite::Connection::open(&db_path).expect("open sqlite db");
                    conn.execute(
                        "INSERT INTO nuke_tasks (task_id, account_id, state, force_close_all, created_at_ms, updated_at_ms, report_json)
                         VALUES ('nuke-corrupt-row', 'HYPERLIQUID-001', 'corrupt_unreadable_state', 0, 1700000000000, 1700000000000, NULL)",
                        [],
                    )
                    .expect("insert corrupt nuke_tasks row");
                }

                // 2. Send `nuke --all` over IPC -> MUST fail closed with `nuke_persist_failed`.
                let Reply::CommandError { error: nuke_err } =
                    send_ipc_cmd(&endpoint, "nuke --all").await
                else {
                    panic!("nuke --all must fail closed with nuke_persist_failed on corrupt nuke_tasks");
                };
                assert_eq!(nuke_err.code, "nuke_persist_failed", "{nuke_err}");

                // 3. `query risk` MUST now report `paused == true` AND SQLite
                //    `account_risk_settings.paused == 1`.
                let Reply::CommandResult { result, .. } =
                    send_ipc_cmd(&endpoint, "query risk").await
                else {
                    panic!("expected query risk ok after failed nuke");
                };
                let Some(ExchangeResult::RiskStatus(after_risk)) = result.exchange else {
                    panic!("expected RiskStatus after failed nuke");
                };
                assert!(
                    after_risk.paused,
                    "failed nuke preflight must leave account strictly paused"
                );
                let (db_paused, nuke_row_count, sole_task_id): (i64, i64, String) = {
                    let conn = rusqlite::Connection::open(&db_path).expect("open sqlite db");
                    let paused: i64 = conn
                        .query_row(
                            "SELECT paused FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
                            [],
                            |r| r.get(0),
                        )
                        .expect("account_risk_settings row must exist");
                    let count: i64 = conn
                        .query_row("SELECT COUNT(*) FROM nuke_tasks", [], |r| r.get(0))
                        .unwrap();
                    let tid: String = conn
                        .query_row("SELECT task_id FROM nuke_tasks LIMIT 1", [], |r| r.get(0))
                        .unwrap();
                    (paused, count, tid)
                };
                assert_eq!(
                    db_paused, 1,
                    "SQLite account_risk_settings.paused must be 1"
                );

                // 4. Subsequent opening order MUST be rejected with `risk_paused`.
                let Reply::CommandError { error: open_err } =
                    send_ipc_cmd(&endpoint, "limit buy 0.01 at 50000 for BTC").await
                else {
                    panic!("opening order must be rejected after failed nuke paused the account");
                };
                assert_eq!(open_err.code, "risk_paused", "{open_err}");

                // 5. ZERO new `nuke_tasks` rows written AND ZERO venue actions dispatched!
                assert_eq!(nuke_row_count, 1, "must write ZERO new nuke_tasks rows");
                assert_eq!(sole_task_id, "nuke-corrupt-row");
                assert_eq!(
                    venue_state.dispatched_actions.load(Ordering::SeqCst),
                    0,
                    "must dispatch ZERO venue order/cancel actions"
                );

                send_shutdown(&endpoint).await;
                timeout(Duration::from_secs(5), server)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                hot_swap.shutdown_active_host().await.unwrap();
                http_task.abort();
                ws_task.abort();
                return;
            }

            // Hold clearinghouseState during nuke so the sweep exceeds `nuke_inline_wait` (300ms)
            // while staying strictly below `NUKE_CLI_TIMEOUT` (70s).
            venue_state.hold_nuke_ch.store(true, Ordering::SeqCst);

            // 1. `nuke --all --force-close-all` over default IPC returns cleanly (no transport
            //    timeout) with durable in-progress `NukeReport` (`task_id`, `latched = true`).
            let Reply::CommandResult { result, .. } = timeout(
                Duration::from_secs(5),
                send_ipc_cmd(&endpoint, "nuke --all --force-close-all"),
            )
            .await
            .expect("nuke IPC call must return within inline_wait without transport timeout")
            else {
                panic!("expected CommandResult(Nuke) for bounded slow nuke");
            };
            let Some(ExchangeResult::Nuke(in_progress_report)) = result.exchange else {
                panic!("expected ExchangeResult::Nuke");
            };
            assert!(
                in_progress_report.state.is_in_progress(),
                "expected in-progress NukeReport, got {:?}",
                in_progress_report.state
            );
            assert!(!in_progress_report.task_id.is_empty());
            assert!(in_progress_report.latched);
            assert!(in_progress_report.verified_at_ms.is_none());

            // 2. While background sweep is still active, `resume` AND concurrent `nuke` MUST fail
            //    closed with `nuke_in_progress`.
            let Reply::CommandError { error: resume_err } =
                send_ipc_cmd(&endpoint, "resume").await
            else {
                panic!("resume must fail with nuke_in_progress while background nuke is active");
            };
            assert_eq!(resume_err.code, "nuke_in_progress", "{resume_err}");

            let Reply::CommandError { error: dup_err } =
                send_ipc_cmd(&endpoint, "nuke --all").await
            else {
                panic!("concurrent nuke must fail with nuke_in_progress");
            };
            assert_eq!(dup_err.code, "nuke_in_progress", "{dup_err}");
            assert!(
                dup_err.message.contains(&in_progress_report.task_id),
                "concurrent nuke error should cite active task_id: {}",
                dup_err.message
            );

            match mode {
                SlowNukeFailureMode::TerminalWriteWithRestart => {
                    // Inject a SQLite trigger that rejects terminal `nuke_tasks` updates (matching
                    // `step_06.rs`'s regression 13 trigger) AFTER the caller has already detached!
                    {
                        let conn =
                            rusqlite::Connection::open(&db_path).expect("open nuke sqlite db");
                        conn.execute_batch(
                            "CREATE TRIGGER reject_detached_terminal_nuke
                             BEFORE UPDATE ON nuke_tasks
                             WHEN NEW.state IN ('completed_latched', 'halted_for_manual_review')
                             BEGIN
                                 SELECT RAISE(ABORT, 'simulated detached terminal nuke_tasks write rejection');
                             END;",
                        )
                        .expect("install detached terminal rejection trigger");
                    }

                    // 3. Release clearinghouseState -> background worker hits terminal write rejection,
                    //    exits, and MUST surface `HaltedForManualReview` + failure diagnostic in
                    //    `query status` while leaving the durable in-progress checkpoint untouched in
                    //    SQLite and rejecting `resume` / new `nuke` with `nuke_recovery_required`!
                    venue_state.hold_nuke_ch.store(false, Ordering::SeqCst);
                    venue_state.ch_release.notify_waiters();

                    timeout(Duration::from_secs(10), async {
                        loop {
                            let Reply::CommandResult { result, .. } =
                                send_ipc_cmd(&endpoint, "query status").await
                            else {
                                panic!("expected query status ok");
                            };
                            if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                                && let Some(nuke) = st.nuke_task
                                && nuke.task_id == in_progress_report.task_id
                                && nuke.state == NukeTaskState::HaltedForManualReview
                            {
                                assert!(nuke.latched, "account must remain latched: {nuke:?}");
                                assert!(
                                    nuke.failure_reasons.iter().any(|r| {
                                        r.contains("Background nuke task stopped with error")
                                            && r.contains("restart velod to recover")
                                    }),
                                    "expected explicit detached failure diagnostic in query status: {:?}",
                                    nuke.failure_reasons
                                );
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .expect("detached background nuke failure did not surface HaltedForManualReview in query status");

                    let persisted_state: String = {
                        let conn = rusqlite::Connection::open(&db_path).expect("open sqlite db");
                        conn.query_row(
                            "SELECT state FROM nuke_tasks WHERE task_id = ?1",
                            [&in_progress_report.task_id],
                            |row| row.get(0),
                        )
                        .expect("durable nuke_tasks row must exist")
                    };
                    assert!(
                        !matches!(
                            persisted_state.as_str(),
                            "completed_latched" | "halted_for_manual_review"
                        ),
                        "SQLite checkpoint must stay at durable in-progress phase, got {persisted_state}"
                    );

                    let Reply::CommandError { error: rec_err } =
                        send_ipc_cmd(&endpoint, "resume").await
                    else {
                        panic!("resume must fail closed with nuke_recovery_required after detached failure");
                    };
                    assert_eq!(rec_err.code, "nuke_recovery_required", "{rec_err}");
                    assert!(
                        rec_err.message.contains(&in_progress_report.task_id),
                        "nuke_recovery_required must cite task_id: {}",
                        rec_err.message
                    );
                    assert!(
                        rec_err.message.contains("restart velod to recover"),
                        "nuke_recovery_required must instruct operator to restart/inspect: {}",
                        rec_err.message
                    );

                    // 4. Shut down first host cleanly, then restart a fresh LiveHotSwapController
                    //    against the SAME `db_path` while the terminal-rejection trigger is STILL
                    //    installed! `recover_on_startup()` MUST surface the exact same
                    //    `HaltedForManualReview` + diagnostic in `query status`, preserve SQLite's
                    //    in-progress checkpoint, and fail closed on BOTH `resume` and scoped `nuke`
                    //    with `nuke_recovery_required` (NEVER `nuke_in_progress`)!
                    send_shutdown(&endpoint).await;
                    timeout(Duration::from_secs(5), server)
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    hot_swap.shutdown_active_host().await.unwrap();

                    let factory2: Box<dyn LiveHostFactory> = Box::new(SlowNukeMockFactory {
                        registry: Arc::clone(&registry),
                        db_path: db_path.clone(),
                        http_url: format!("http://{http_addr}/info"),
                        ws_url: format!("ws://{ws_addr}/ws"),
                        nuke_inline_wait: Duration::from_millis(300),
                    });
                    let (exit_tx2, exit_rx2) = tokio::sync::mpsc::unbounded_channel();
                    let ro_host2 = factory2
                        .build_host(LiveHostBuildRequest {
                            environment: Environment::Testnet,
                            connect_execution: false,
                            credentials: None,
                            preopened_intent_db: None,
                            ws_action_inflight: presets.ws_action_inflight,
                            max_order_notional: None,
                            max_market_exposure: None,
                            max_account_exposure: None,
                            max_adverse_price_bps: None,
                            max_spread_bps: None,
                            clear_risk_limits: false,
                            defer_risk_limit_commit: false,
                            max_order_submit_rate: presets.max_order_submit_rate.clone(),
                            max_order_modify_rate: presets.max_order_modify_rate.clone(),
                            book_feed: presets.book_feed,
                            startup_deadline: None,
                        })
                        .unwrap();
                    let (ro_ctx2, mut ro_hosted2) = ro_host2.spawn_hosted(Some(exit_tx2.clone()));
                    ro_hosted2
                        .wait_until_ready(&ro_ctx2, Duration::from_secs(5))
                        .await
                        .unwrap();
                    ro_hosted2.arm_unexpected_exit();

                    let shared_state2 = new_shared_live_state(ro_ctx2, false, None);
                    let hot_swap2 = Rc::new(LiveHotSwapController::new(
                        Environment::Testnet,
                        presets.clone(),
                        factory2,
                        Rc::clone(&shared_state2),
                        ro_hosted2,
                        Some(exit_tx2),
                    ));
                    let ns2 = next_ns(&format!("{ns_prefix}-restart"));
                    let endpoint2 = Endpoint::with_namespace(Environment::Testnet, &ns2).unwrap();
                    let mut listener2 = LocalListener::bind(&endpoint2).unwrap();
                    let reporter2 = Reporter::start().unwrap();
                    let reports2 = reporter2.sender();
                    let daemon_info2 = initial_daemon_info(Environment::Testnet, &presets);
                    let server2 = tokio::task::spawn_local({
                        let shared_state2 = Rc::clone(&shared_state2);
                        let hot_swap2 = Rc::clone(&hot_swap2);
                        let backend2 = LocalBackend::Live {
                            state: Rc::clone(&shared_state2),
                            hot_swap: Some(Rc::clone(&hot_swap2)),
                        };
                        async move {
                            run_with_node_exit(
                                &mut listener2,
                                Environment::Testnet,
                                std::future::pending(),
                                backend2,
                                reports2,
                                daemon_info2,
                                Some(exit_rx2),
                            )
                            .await
                        }
                    });

                    let Reply::CommandResult { result, .. } =
                        send_ipc_cmd(&endpoint2, "connect").await
                    else {
                        panic!("expected connect on restarted host to succeed");
                    };
                    let Some(ExchangeResult::AccountConnection(conn2)) = result.exchange else {
                        panic!("expected AccountConnection on restarted host");
                    };
                    assert!(conn2.connected);

                    timeout(Duration::from_secs(10), async {
                        loop {
                            let Reply::CommandResult { result, .. } =
                                send_ipc_cmd(&endpoint2, "query status").await
                            else {
                                panic!("expected query status ok after restart");
                            };
                            if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                                && let Some(nuke) = st.nuke_task
                                && nuke.task_id == in_progress_report.task_id
                                && nuke.state == NukeTaskState::HaltedForManualReview
                            {
                                assert!(
                                    nuke.latched,
                                    "restarted host must keep account latched: {nuke:?}"
                                );
                                assert!(
                                    nuke.failure_reasons.iter().any(|r| {
                                        r.contains("Background nuke task stopped with error")
                                            && r.contains("restart velod to recover")
                                    }),
                                    "restarted query status must surface startup recovery error: {:?}",
                                    nuke.failure_reasons
                                );
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .expect("restarted recover_on_startup failure did not surface HaltedForManualReview in query status");

                    let persisted_after_restart: String = {
                        let conn = rusqlite::Connection::open(&db_path).expect("open sqlite db");
                        conn.query_row(
                            "SELECT state FROM nuke_tasks WHERE task_id = ?1",
                            [&in_progress_report.task_id],
                            |row| row.get(0),
                        )
                        .expect("durable nuke_tasks row must remain after restart")
                    };
                    assert!(
                        !matches!(
                            persisted_after_restart.as_str(),
                            "completed_latched" | "halted_for_manual_review"
                        ),
                        "SQLite checkpoint must remain in-progress after failed startup recovery, got {persisted_after_restart}"
                    );

                    let Reply::CommandError { error: restart_res_err } =
                        send_ipc_cmd(&endpoint2, "resume").await
                    else {
                        panic!("resume after failed startup recovery must fail with nuke_recovery_required");
                    };
                    assert_eq!(
                        restart_res_err.code, "nuke_recovery_required",
                        "{restart_res_err}"
                    );
                    assert!(
                        restart_res_err.message.contains(&in_progress_report.task_id),
                        "restart resume error must cite original task_id: {}",
                        restart_res_err.message
                    );

                    let Reply::CommandError { error: restart_scoped_err } =
                        send_ipc_cmd_with_instrument(&endpoint2, "nuke", Some("ETH")).await
                    else {
                        panic!("scoped nuke after failed startup recovery must fail with nuke_recovery_required");
                    };
                    assert_eq!(
                        restart_scoped_err.code, "nuke_recovery_required",
                        "{restart_scoped_err}"
                    );
                    assert!(
                        restart_scoped_err
                            .message
                            .contains(&in_progress_report.task_id),
                        "restart scoped nuke error must cite original task_id: {}",
                        restart_scoped_err.message
                    );

                    send_shutdown(&endpoint2).await;
                    timeout(Duration::from_secs(5), server2)
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    hot_swap2.shutdown_active_host().await.unwrap();
                    http_task.abort();
                    ws_task.abort();
                    return;
                }
                SlowNukeFailureMode::ReducingWriteScopedNuke => {
                    // Reject transitioning THIS specific account-wide `task_id` into `reducing`
                    // so BTC stays open/unresolved and the original row remains in-progress.
                    {
                        let conn =
                            rusqlite::Connection::open(&db_path).expect("open nuke sqlite db");
                        let sql = format!(
                            "CREATE TRIGGER reject_specific_reducing
                             BEFORE UPDATE ON nuke_tasks
                             WHEN NEW.task_id = '{}' AND NEW.state = 'reducing'
                             BEGIN
                                 SELECT RAISE(ABORT, 'simulated reducing checkpoint write rejection');
                             END;",
                            in_progress_report.task_id.replace('\'', "''")
                        );
                        conn.execute_batch(&sql)
                            .expect("install task-specific reducing rejection trigger");
                    }

                    venue_state.hold_nuke_ch.store(false, Ordering::SeqCst);
                    venue_state.ch_release.notify_waiters();

                    timeout(Duration::from_secs(10), async {
                        loop {
                            let Reply::CommandResult { result, .. } =
                                send_ipc_cmd(&endpoint, "query status").await
                            else {
                                panic!("expected query status ok");
                            };
                            if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                                && let Some(nuke) = st.nuke_task
                                && nuke.task_id == in_progress_report.task_id
                                && nuke.state == NukeTaskState::HaltedForManualReview
                            {
                                assert!(nuke.latched, "account must remain latched: {nuke:?}");
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .expect("detached reducing failure did not surface HaltedForManualReview");

                    // 1. A clean scoped `nuke` on ETH MUST fail closed with `nuke_recovery_required`
                    //    citing the original account-wide `task_id`, writing ZERO newer rows!
                    let Reply::CommandError { error: scoped_err } =
                        send_ipc_cmd_with_instrument(&endpoint, "nuke", Some("ETH")).await
                    else {
                        panic!("scoped ETH nuke must be refused while unresolved account-wide checkpoint exists");
                    };
                    assert_eq!(scoped_err.code, "nuke_recovery_required", "{scoped_err}");
                    assert!(
                        scoped_err.message.contains(&in_progress_report.task_id),
                        "scoped nuke error must cite original task_id: {}",
                        scoped_err.message
                    );

                    // Verify ZERO newer `nuke_tasks` rows were written and latest task is STILL the
                    // original account-wide `task_id` (and BTC position is still unresolved).
                    let (row_count, latest_id, latest_state): (i64, String, String) = {
                        let conn = rusqlite::Connection::open(&db_path).expect("open sqlite db");
                        let count: i64 = conn
                            .query_row("SELECT COUNT(*) FROM nuke_tasks", [], |r| r.get(0))
                            .unwrap();
                        let (tid, st): (String, String) = conn
                            .query_row(
                                "SELECT task_id, state FROM nuke_tasks ORDER BY created_at_ms DESC, rowid DESC LIMIT 1",
                                [],
                                |r| Ok((r.get(0)?, r.get(1)?)),
                            )
                            .unwrap();
                        (count, tid, st)
                    };
                    assert_eq!(row_count, 1, "scoped nuke must write ZERO newer nuke_tasks rows");
                    assert_eq!(latest_id, in_progress_report.task_id);
                    assert_eq!(latest_state, "reconciling_fills");
                    assert!(
                        !venue_state.btc_szi.lock().unwrap().is_zero(),
                        "BTC position should still be open/unresolved"
                    );

                    // 2. `resume` MUST still fail closed with `nuke_recovery_required` and opening
                    //    orders MUST remain blocked!
                    let Reply::CommandError { error: rec_err } =
                        send_ipc_cmd(&endpoint, "resume").await
                    else {
                        panic!("resume must still fail closed with nuke_recovery_required");
                    };
                    assert_eq!(rec_err.code, "nuke_recovery_required", "{rec_err}");

                    let Reply::CommandError { .. } =
                        send_ipc_cmd(&endpoint, "limit buy 0.01 at 50000 for BTC").await
                    else {
                        panic!("opening orders must remain strictly blocked while unresolved checkpoint exists");
                    };
                }
                SlowNukeFailureMode::None => {
                    // 3. Release the slow clearinghouse sweep -> background nuke closes the BTC position
                    //    and `query status` surfaces the SAME `task_id` in `CompletedLatched`!
                    venue_state.hold_nuke_ch.store(false, Ordering::SeqCst);
                    venue_state.ch_release.notify_waiters();

                    timeout(Duration::from_secs(10), async {
                        loop {
                            let Reply::CommandResult { result, .. } =
                                send_ipc_cmd(&endpoint, "query status").await
                            else {
                                panic!("expected query status ok");
                            };
                            if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                                && let Some(nuke) = st.nuke_task
                                && nuke.task_id == in_progress_report.task_id
                                && nuke.state == NukeTaskState::CompletedLatched
                            {
                                assert_eq!(st.state, RecoveryState::Ready);
                                assert!(nuke.latched);
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .expect("background nuke did not reach CompletedLatched in query status");

                    assert!(
                        venue_state.btc_szi.lock().unwrap().is_zero(),
                        "background force-close-all nuke must close the venue BTC position"
                    );

                    // 4. Explicit `resume` now succeeds cleanly!
                    let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "resume").await
                    else {
                        panic!(
                            "explicit resume must succeed once background nuke reaches CompletedLatched"
                        );
                    };
                }
                SlowNukeFailureMode::CorruptNukeTasksRead => unreachable!(),
            }

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
            http_task.abort();
            ws_task.abort();
        }));
    }

    #[test]
    fn hot_swap_slow_nuke_returns_in_progress_report_over_ipc_and_completes_in_background() {
        run_slow_nuke_ipc_scenario("slow-nuke-ipc", SlowNukeFailureMode::None);
    }

    #[test]
    fn hot_swap_slow_nuke_detached_terminal_write_failure_surfaces_status_and_requires_recovery() {
        run_slow_nuke_ipc_scenario(
            "slow-nuke-detached-fail",
            SlowNukeFailureMode::TerminalWriteWithRestart,
        );
    }

    #[test]
    fn hot_swap_slow_nuke_blocks_scoped_nuke_and_resume_when_reducing_checkpoint_unresolved() {
        run_slow_nuke_ipc_scenario(
            "slow-nuke-scoped-block",
            SlowNukeFailureMode::ReducingWriteScopedNuke,
        );
    }

    #[test]
    fn hot_swap_nuke_pauses_account_fail_closed_when_nuke_tasks_read_fails() {
        run_slow_nuke_ipc_scenario(
            "nuke-corrupt-read-pause",
            SlowNukeFailureMode::CorruptNukeTasksRead,
        );
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum CloseAllIpcScenario {
        DeadlineBudget,
        ClientDisconnect,
        LargeBatch321Positions,
        ResponseFrameBudget250Positions,
        ContendedJournalLockNonBlocking,
        HungWriteBoundedShutdown,
    }

    fn run_close_all_ipc_scenario(ns_prefix: &str, scenario: CloseAllIpcScenario) {
        use futures_util::{SinkExt, StreamExt};
        use nautilus_model::{
            enums::OrderStatus,
            identifiers::{AccountId, InstrumentId, TraderId},
            types::Quantity,
        };
        use serde_json::{Value, json};
        use std::sync::{
            Mutex,
            atomic::{AtomicBool, AtomicU64, Ordering},
        };
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
            sync::{Notify, broadcast},
        };
        use tokio_tungstenite::tungstenite::Message;
        use velo_command::protocol::{
            CLOSE_UNSUBMITTED_DEADLINE_CODE, CLOSE_UNSUBMITTED_DISCONNECTED_CODE,
            CLOSE_UNSUBMITTED_RESPONSE_BUDGET_CODE, CloseBatchOutcome,
        };
        use velo_venues::{VenueEnvironment, VenueLiveOptions};
        use velod::live_host::LiveNodeHostConfig;

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join(format!("{ns_prefix}.sqlite3"));
        let close_journal_path = dir
            .path()
            .join("logs")
            .join("velod-testnet.close-batches.jsonl");
        let (hook_entered_tx, hook_entered_rx) = std::sync::mpsc::channel::<()>();
        let (hook_release_tx, hook_release_rx) = std::sync::mpsc::channel::<()>();
        let (hook_exited_tx, hook_exited_rx) = std::sync::mpsc::channel::<()>();
        let mut reporter_for_finish: Option<Reporter> = None;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            struct CloseAllMockVenue {
                ch_delay_ms: AtomicU64,
                l2_delay_ms: AtomicU64,
                hold_eth_l2: AtomicBool,
                eth_l2_entered: Notify,
                eth_l2_release: Notify,
                omit_eth_ack: AtomicBool,
                next_oid: AtomicU64,
                next_tid: AtomicU64,
                submitted_orders: Mutex<Vec<Value>>,
                ws_tx: broadcast::Sender<Value>,
            }

            let (ws_tx, _) = broadcast::channel(1024);
            let venue_state = Arc::new(CloseAllMockVenue {
                ch_delay_ms: AtomicU64::new(0),
                l2_delay_ms: AtomicU64::new(0),
                hold_eth_l2: AtomicBool::new(false),
                eth_l2_entered: Notify::new(),
                eth_l2_release: Notify::new(),
                omit_eth_ack: AtomicBool::new(false),
                next_oid: AtomicU64::new(95_000),
                next_tid: AtomicU64::new(75_000),
                submitted_orders: Mutex::new(Vec::new()),
                ws_tx,
            });

            let large_batch_mode = matches!(
                scenario,
                CloseAllIpcScenario::LargeBatch321Positions
                    | CloseAllIpcScenario::ContendedJournalLockNonBlocking
                    | CloseAllIpcScenario::HungWriteBoundedShutdown
            );
            let response_budget_mode =
                scenario == CloseAllIpcScenario::ResponseFrameBudget250Positions;
            let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_addr = http_listener.local_addr().unwrap();
            let http_state = Arc::clone(&venue_state);
            let http_task = tokio::spawn(async move {
                while let Ok((mut stream, _)) = http_listener.accept().await {
                    let state = Arc::clone(&http_state);
                    tokio::spawn(async move {
                        let mut buf = Vec::new();
                        let mut tmp = [0u8; 4096];
                        let mut header_end = None;
                        let mut content_len = 0usize;
                        loop {
                            let n = stream.read(&mut tmp).await.unwrap_or(0);
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let headers = String::from_utf8_lossy(&buf[..pos]);
                                for line in headers.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.trim().eq_ignore_ascii_case("content-length")
                                    {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(hend) = header_end
                                && buf.len() >= hend + content_len
                            {
                                break;
                            }
                        }
                        let Some(hend) = header_end else {
                            return;
                        };
                        let req: Value =
                            serde_json::from_slice(&buf[hend..]).unwrap_or(Value::Null);
                        let req_type = req.get("type").and_then(Value::as_str).unwrap_or("");
                        let universe = if large_batch_mode {
                            let mut u = Vec::with_capacity(321);
                            u.push(json!({ "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false }));
                            for idx in 0..320 {
                                u.push(json!({
                                    "name": format!("POS{idx:03}"),
                                    "szDecimals": 2,
                                    "maxLeverage": 20,
                                    "onlyIsolated": false
                                }));
                            }
                            u
                        } else if response_budget_mode {
                            (0..250)
                                .map(|idx| {
                                    json!({
                                        "name": format!("POS{idx:03}"),
                                        "szDecimals": 2,
                                        "maxLeverage": 20,
                                        "onlyIsolated": false
                                    })
                                })
                                .collect()
                        } else {
                            vec![
                                json!({ "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false }),
                                json!({ "name": "ETH", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false }),
                                json!({ "name": "SOL", "szDecimals": 2, "maxLeverage": 20, "onlyIsolated": false }),
                            ]
                        };
                        let resp = match req_type {
                            "allPerpMetas" => json!([{ "universe": universe }]),
                            "perpDexs" => json!([null]),
                            "meta" => json!({ "universe": universe }),
                            "spotMeta" => json!({
                                "tokens": [{
                                    "name": "USDC",
                                    "szDecimals": 8,
                                    "weiDecimals": 8,
                                    "index": 0,
                                    "tokenId": "0x00000000000000000000000000000000",
                                    "isCanonical": true
                                }],
                                "universe": []
                            }),
                            "metaAndAssetCtxs" => {
                                let ctxs: Vec<Value> = if large_batch_mode {
                                    let mut c = Vec::with_capacity(321);
                                    c.push(json!({ "funding": "0.0001", "openInterest": "100.0", "prevDayPx": "50000.0", "dayNtlVlm": "1000000.0", "premium": "0.0", "oraclePx": "50000.0", "markPx": "50000.0", "midPx": "50000.0", "impactPxs": ["49999.0", "50001.0"] }));
                                    for _ in 0..320 {
                                        c.push(json!({ "funding": "0.0001", "openInterest": "100.0", "prevDayPx": "100.0", "dayNtlVlm": "1000000.0", "premium": "0.0", "oraclePx": "100.0", "markPx": "100.0", "midPx": "100.0", "impactPxs": ["99.9", "100.1"] }));
                                    }
                                    c
                                } else if response_budget_mode {
                                    (0..250)
                                        .map(|_| {
                                            json!({ "funding": "0.0001", "openInterest": "100.0", "prevDayPx": "100.0", "dayNtlVlm": "1000000.0", "premium": "0.0", "oraclePx": "100.0", "markPx": "100.0", "midPx": "100.0", "impactPxs": ["99.9", "100.1"] })
                                        })
                                        .collect()
                                } else {
                                    vec![
                                        json!({ "funding": "0.0001", "openInterest": "100.0", "prevDayPx": "50000.0", "dayNtlVlm": "1000000.0", "premium": "0.0", "oraclePx": "50000.0", "markPx": "50000.0", "midPx": "50000.0", "impactPxs": ["49999.0", "50001.0"] }),
                                        json!({ "funding": "0.0001", "openInterest": "100.0", "prevDayPx": "3000.0", "dayNtlVlm": "1000000.0", "premium": "0.0", "oraclePx": "3000.0", "markPx": "3000.0", "midPx": "3000.0", "impactPxs": ["2999.0", "3001.0"] }),
                                        json!({ "funding": "0.0001", "openInterest": "100.0", "prevDayPx": "100.0", "dayNtlVlm": "1000000.0", "premium": "0.0", "oraclePx": "100.0", "markPx": "100.0", "midPx": "100.0", "impactPxs": ["99.9", "100.1"] }),
                                    ]
                                };
                                json!([{ "universe": universe }, ctxs])
                            }
                            "l2Book" => {
                                let coin = req.get("coin").and_then(Value::as_str).unwrap_or("BTC");
                                if coin == "ETH" || coin == "POS000" {
                                    while state.hold_eth_l2.load(Ordering::SeqCst) {
                                        state.eth_l2_entered.notify_waiters();
                                        state.eth_l2_release.notified().await;
                                    }
                                }
                                let delay_ms = state.l2_delay_ms.load(Ordering::SeqCst);
                                if delay_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                }
                                let (bid, ask) = match coin {
                                    "ETH" => ("2999.0", "3001.0"),
                                    "SOL" => ("99.9", "100.1"),
                                    c if c.starts_with("POS") => ("99.9", "100.1"),
                                    _ => ("49999.0", "50001.0"),
                                };
                                json!({
                                    "coin": coin,
                                    "time": std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap()
                                        .as_millis() as u64,
                                    "levels": [
                                        [{"px": bid, "sz": "2.0", "n": 1}],
                                        [{"px": ask, "sz": "2.0", "n": 1}]
                                    ]
                                })
                            }
                            "clearinghouseState" => {
                                let delay_ms = state.ch_delay_ms.load(Ordering::SeqCst);
                                if delay_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                }
                                let make_pos = |coin: &str, entry: &str, szi: &str, val: &str| {
                                    json!({
                                        "type": "oneWay",
                                        "position": {
                                            "coin": coin,
                                            "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                            "entryPx": entry,
                                            "leverage": { "type": "cross", "value": 5 },
                                            "liquidationPx": "1.0",
                                            "marginUsed": "100.0",
                                            "maxLeverage": 20,
                                            "positionValue": val,
                                            "returnOnEquity": "0.0",
                                            "szi": szi,
                                            "unrealizedPnl": "0.0"
                                        }
                                    })
                                };
                                let asset_positions = if large_batch_mode {
                                    let mut pos = Vec::with_capacity(321);
                                    pos.push(make_pos("BTC", "50000.0", "0.01", "500.0"));
                                    for idx in 0..320 {
                                        pos.push(make_pos(&format!("POS{idx:03}"), "100.0", "1.0", "100.0"));
                                    }
                                    pos
                                } else if response_budget_mode {
                                    (0..250)
                                        .map(|idx| {
                                            make_pos(&format!("POS{idx:03}"), "100.0", "1.0", "100.0")
                                        })
                                        .collect()
                                } else {
                                    vec![
                                        make_pos("BTC", "50000.0", "0.01", "500.0"),
                                        make_pos("ETH", "3000.0", "0.25", "750.0"),
                                        make_pos("SOL", "100.0", "2.0", "200.0"),
                                    ]
                                };
                                json!({
                                    "assetPositions": asset_positions,
                                    "crossMaintenanceMarginUsed": "0.0",
                                    "crossMarginSummary": {
                                        "accountValue": "100000.0",
                                        "totalMarginUsed": "300.0",
                                        "totalNtlPos": "1450.0",
                                        "totalRawUsd": "100000.0"
                                    },
                                    "marginSummary": {
                                        "accountValue": "100000.0",
                                        "totalMarginUsed": "300.0",
                                        "totalNtlPos": "1450.0",
                                        "totalRawUsd": "100000.0"
                                    },
                                    "time": 1_700_000_000_000u64,
                                    "withdrawable": "99700.0"
                                })
                            }
                            "spotClearinghouseState" => json!({ "balances": [] }),
                            "userAbstraction" => json!("disabled"),
                            _ => json!([]),
                        };
                        let body = serde_json::to_vec(&resp).unwrap();
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                    });
                }
            });

            let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_addr = ws_listener.local_addr().unwrap();
            let ws_state = Arc::clone(&venue_state);
            let ws_task = tokio::spawn(async move {
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let state = Arc::clone(&ws_state);
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        let mut bcast = state.ws_tx.subscribe();
                        loop {
                            tokio::select! {
                                Ok(ev) = bcast.recv() => {
                                    if ws.send(Message::Text(ev.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = ws.next() => {
                                    let Some(Ok(msg)) = msg else { break; };
                                    let Message::Text(text) = msg else { continue; };
                                    let Ok(val) = serde_json::from_str::<Value>(&text) else { continue; };
                                    match val.get("method").and_then(Value::as_str).unwrap_or("") {
                                        "ping" => {
                                            let _ = ws.send(Message::Text(json!({"channel":"pong"}).to_string().into())).await;
                                        }
                                        "subscribe" => {
                                            let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                                            let ack = json!({
                                                "channel": "subscriptionResponse",
                                                "data": { "method": "subscribe", "subscription": sub }
                                            });
                                            let _ = ws.send(Message::Text(ack.to_string().into())).await;
                                        }
                                        "post" => {
                                            let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                                            let action = val.pointer("/request/payload/action").cloned().unwrap_or(Value::Null);
                                            if action.get("type").and_then(Value::as_str) != Some("order") {
                                                continue;
                                            }
                                            let orders = action.get("orders").and_then(Value::as_array).cloned().unwrap_or_default();
                                            let mut omit_reply = false;
                                            let mut statuses = Vec::new();
                                            let mut updates = Vec::new();
                                            let mut pushes = Vec::new();
                                            for o in orders {
                                                state.submitted_orders.lock().unwrap().push(o.clone());
                                                let asset = o.get("a").and_then(Value::as_u64).unwrap_or(0);
                                                if asset == 1 && state.omit_eth_ack.load(Ordering::SeqCst) {
                                                    omit_reply = true;
                                                    continue;
                                                }
                                                let coin = if response_budget_mode {
                                                    format!("POS{asset:03}")
                                                } else {
                                                    match asset {
                                                        1 => "ETH".to_owned(),
                                                        2 => "SOL".to_owned(),
                                                        _ => "BTC".to_owned(),
                                                    }
                                                };
                                                let oid = state.next_oid.fetch_add(1, Ordering::SeqCst);
                                                let tid = state.next_tid.fetch_add(1, Ordering::SeqCst);
                                                let cloid = o.get("c").and_then(Value::as_str).map(ToOwned::to_owned);
                                                let is_buy = o.get("b").and_then(Value::as_bool).unwrap_or(true);
                                                let side = if is_buy { "B" } else { "A" };
                                                let px = o.get("p").and_then(Value::as_str).unwrap_or("50000.0").to_owned();
                                                let sz = o.get("s").and_then(Value::as_str).unwrap_or("0.01").to_owned();
                                                let mut filled = json!({
                                                    "totalSz": sz,
                                                    "avgPx": px,
                                                    "oid": oid
                                                });
                                                if let Some(ref c) = cloid {
                                                    filled["cloid"] = json!(c);
                                                }
                                                statuses.push(json!({"filled": filled}));
                                                let mut order_obj = json!({
                                                    "coin": coin,
                                                    "side": side,
                                                    "limitPx": px,
                                                    "sz": "0.0",
                                                    "oid": oid,
                                                    "timestamp": 1_700_000_000_020u64,
                                                    "origSz": sz
                                                });
                                                if let Some(ref c) = cloid {
                                                    order_obj["cloid"] = json!(c);
                                                }
                                                updates.push(json!({
                                                    "order": order_obj,
                                                    "status": "filled",
                                                    "statusTimestamp": 1_700_000_000_020u64
                                                }));
                                                let mut fill_obj = json!({
                                                    "coin": coin,
                                                    "px": px,
                                                    "sz": sz,
                                                    "side": side,
                                                    "time": 1_700_000_000_020u64,
                                                    "startPosition": sz,
                                                    "dir": "Close Long",
                                                    "closedPnl": "0.0",
                                                    "hash": format!("0x{tid:016x}"),
                                                    "oid": oid,
                                                    "crossed": true,
                                                    "fee": "0.0",
                                                    "tid": tid,
                                                    "feeToken": "USDC"
                                                });
                                                if let Some(ref c) = cloid {
                                                    fill_obj["cloid"] = json!(c);
                                                }
                                                pushes.push(json!({
                                                    "channel": "userEvents",
                                                    "data": { "fills": [fill_obj] }
                                                }));
                                            }
                                            if omit_reply {
                                                continue;
                                            }
                                            if !updates.is_empty() {
                                                pushes.insert(0, json!({
                                                    "channel": "orderUpdates",
                                                    "data": updates
                                                }));
                                            }
                                            let reply = json!({
                                                "channel": "post",
                                                "data": {
                                                    "id": req_id,
                                                    "response": {
                                                        "type": "action",
                                                        "payload": {
                                                            "status": "ok",
                                                            "response": {
                                                                "type": "order",
                                                                "data": { "statuses": statuses }
                                                            }
                                                        }
                                                    }
                                                }
                                            });
                                            let _ = ws.send(Message::Text(reply.to_string().into())).await;
                                            for push in pushes {
                                                let _ = state.ws_tx.send(push);
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                    });
                }
            });

            struct CloseAllMockFactory {
                registry: Arc<VenueRegistry>,
                db_path: PathBuf,
                http_url: String,
                ws_url: String,
                close_batch_budget: Duration,
            }

            impl LiveHostFactory for CloseAllMockFactory {
                fn load_credentials(
                    &self,
                    _environment: Environment,
                ) -> Result<VenueCredentials, CommandError> {
                    Ok(test_credentials())
                }

                fn open_intent_db(
                    &self,
                    _environment: Environment,
                ) -> Result<Option<VeloIntentDatabase>, CommandError> {
                    let venue = self.registry.default_venue();
                    let account_id = AccountId::from(format!("{venue}-001").as_str());
                    let db = VeloIntentDatabase::open(&self.db_path, Environment::Testnet, account_id)
                        .map_err(|err| CommandError::new(err.code(), err.to_string()))?;
                    Ok(Some(db))
                }

                fn build_host(
                    &self,
                    req: LiveHostBuildRequest,
                ) -> Result<LiveNodeHost, CommandError> {
                    let venue = self.registry.default_venue();
                    let trader_id = TraderId::from("TRADER-CLOSE-ALL-IPC");
                    let account_id = AccountId::from(format!("{venue}-001").as_str());
                    if !req.connect_execution {
                        return LiveNodeHost::build_offline_live_for_test(
                            &self.registry,
                            trader_id,
                            venue,
                            account_id,
                            false,
                            None,
                            None,
                            None,
                            None,
                            false,
                            false,
                            Some(&req.max_order_submit_rate),
                            Some(&req.max_order_modify_rate),
                        )
                        .map_err(|e| CommandError::new("readonly_build_failed", e.to_string()));
                    }
                    let cfg = LiveNodeHostConfig {
                        trader_id,
                        venue,
                        venue_env: VenueEnvironment::Testnet,
                        account_id,
                        credentials: req.credentials,
                        live_options: VenueLiveOptions {
                            environment: VenueEnvironment::Testnet,
                            account_id: Some(account_id),
                            connect_execution: true,
                            ws_action_limit: req.ws_action_inflight,
                            book_feed: req.book_feed,
                            base_url_http: Some(self.http_url.clone()),
                            base_url_ws: Some(self.ws_url.clone()),
                            ..VenueLiveOptions::default()
                        },
                        intent_db_path: None,
                        preopened_intent_db: req.preopened_intent_db,
                        max_order_notional: req.max_order_notional,
                        max_market_exposure: req.max_market_exposure,
                        max_account_exposure: req.max_account_exposure,
                        max_adverse_price_bps: req.max_adverse_price_bps,
                        max_spread_bps: req.max_spread_bps,
                        clear_risk_limits: req.clear_risk_limits,
                        defer_risk_limit_commit: req.defer_risk_limit_commit,
                        max_order_submit_rate: Some(req.max_order_submit_rate),
                        max_order_modify_rate: Some(req.max_order_modify_rate),
                    };
                    let mut host = LiveNodeHost::build(&self.registry, cfg).map_err(|e| {
                        CommandError::new("testnet_execution_init_failed", e.to_string())
                    })?;
                    host.set_startup_deadline(req.startup_deadline);
                    host.set_close_batch_budget(self.close_batch_budget);
                    host.set_close_receipt_wait(Duration::from_millis(80));
                    Ok(host)
                }

                fn startup_timeout(&self) -> Duration {
                    Duration::from_secs(10)
                }
            }

            let close_batch_budget = match scenario {
                CloseAllIpcScenario::DeadlineBudget => Duration::from_millis(450),
                CloseAllIpcScenario::ClientDisconnect => Duration::from_secs(10),
                CloseAllIpcScenario::LargeBatch321Positions => Duration::from_millis(400),
                CloseAllIpcScenario::ResponseFrameBudget250Positions => Duration::from_secs(30),
                CloseAllIpcScenario::ContendedJournalLockNonBlocking
                | CloseAllIpcScenario::HungWriteBoundedShutdown => Duration::from_millis(250),
            };
            let registry = Arc::new(VenueRegistry::with_defaults());
            let mut presets = default_presets();
            if response_budget_mode {
                presets.max_order_submit_rate = "500/00:00:01".into();
            }
            let factory: Box<dyn LiveHostFactory> = Box::new(CloseAllMockFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: format!("http://{http_addr}/info"),
                ws_url: format!("ws://{ws_addr}/ws"),
                close_batch_budget,
            });
            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns(ns_prefix);
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let (reports, _captured_reports_rx) = if response_budget_mode {
                let (reports, rx) =
                    Reports::capture_for_test_with_journal(close_journal_path.clone());
                (reports, Some(rx))
            } else {
                let reporter = Reporter::start().unwrap();
                let mut reports = reporter
                    .sender()
                    .with_close_batch_journal(close_journal_path.clone());
                if scenario == CloseAllIpcScenario::ContendedJournalLockNonBlocking {
                    reports = reports.with_close_batch_persist_timeout(Duration::from_millis(650));
                } else if scenario == CloseAllIpcScenario::HungWriteBoundedShutdown {
                    let release_rx = Mutex::new(hook_release_rx);
                    reports = reports
                        .with_close_batch_persist_timeout(Duration::from_millis(120))
                        .with_close_batch_shutdown_timeout(Duration::from_millis(80))
                        .with_close_batch_write_hook(Arc::new(move |_| {
                            let _ = hook_entered_tx.send(());
                            let _ = release_rx.lock().unwrap().recv();
                            let _ = hook_exited_tx.send(());
                        }));
                }
                reporter_for_finish = Some(reporter);
                (reports, None)
            };
            let reports_handle = reports.clone();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // Connect cleanly before enabling close-all delays.
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected connect to succeed");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected);

            match scenario {
                CloseAllIpcScenario::DeadlineBudget => {
                    // Snapshot wait (60ms) + per-order quote fetches (60ms each) + ETH ACK hang
                    // crosses the 450ms daemon budget well before the 3s client IPC timeout.
                    venue_state.ch_delay_ms.store(60, Ordering::SeqCst);
                    venue_state.l2_delay_ms.store(60, Ordering::SeqCst);
                    venue_state.omit_eth_ack.store(true, Ordering::SeqCst);

                    let started = tokio::time::Instant::now();
                    let mut client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut client,
                        &IpcRequest::Command(Request {
                            expression: "close all --account".into(),
                            instrument: None,
                            workdir: None,
                        }),
                    )
                    .await
                    .unwrap();
                    let reply: Reply = timeout(Duration::from_secs(3), read_frame(&mut client))
                        .await
                        .expect("velod must reply strictly before the client IPC timeout")
                        .unwrap()
                        .unwrap();
                    assert!(
                        started.elapsed() < Duration::from_secs(2),
                        "close all must stop promptly at the daemon deadline budget, elapsed={:?}",
                        started.elapsed()
                    );

                    let Reply::CommandResult { simulated, result } = reply else {
                        panic!("expected CloseBatch CommandResult, got: {reply:?}");
                    };
                    assert!(!simulated);
                    let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
                        panic!("expected CloseBatch, got: {:?}", result.exchange);
                    };
                    assert_eq!(batch.omitted, 0);
                    assert_eq!(batch.items.len(), 3, "every target must be accounted for: {batch:?}");

                    assert_eq!(
                        batch.items[0].instrument,
                        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
                    );
                    let CloseBatchOutcome::Submitted(ref btc_report) = batch.items[0].outcome else {
                        panic!("expected BTC Submitted, got: {:?}", batch.items[0].outcome);
                    };
                    assert!(!batch.items[0].outcome.is_incomplete());
                    assert_eq!(btc_report.order_status, OrderStatus::Filled);
                    assert_eq!(btc_report.quantity, Quantity::from("0.0100"));
                    assert_eq!(btc_report.filled_qty, Quantity::from("0.0100"));
                    assert!(btc_report.client_order_id.is_some());

                    assert_eq!(
                        batch.items[1].instrument,
                        InstrumentId::from("ETH-USD-PERP.HYPERLIQUID")
                    );
                    let CloseBatchOutcome::Unknown(ref eth_err) = batch.items[1].outcome else {
                        panic!("expected ETH Unknown, got: {:?}", batch.items[1].outcome);
                    };
                    assert!(batch.items[1].outcome.is_incomplete());
                    assert_eq!(eth_err.code, "order_outcome_unknown");
                    assert!(
                        eth_err.message.contains("CLS"),
                        "unknown outcome must preserve client_order_id: {eth_err:?}"
                    );

                    assert_eq!(
                        batch.items[2].instrument,
                        InstrumentId::from("SOL-USD-PERP.HYPERLIQUID")
                    );
                    assert!(batch.items[2].outcome.is_unsubmitted());
                    let CloseBatchOutcome::Failed(ref sol_err) = batch.items[2].outcome else {
                        panic!("expected SOL Unsubmitted (v7.0 Failed), got: {:?}", batch.items[2].outcome);
                    };
                    assert!(batch.items[2].outcome.is_incomplete());
                    assert_eq!(sol_err.code, CLOSE_UNSUBMITTED_DEADLINE_CODE);
                    let summary = batch.summary.expect("summary must be populated");
                    assert_eq!(summary.total, 3);
                    assert_eq!(summary.submitted, 1);
                    assert_eq!(summary.filled, 1);
                    assert_eq!(summary.unknown, 1);
                    assert_eq!(summary.unsubmitted, 1);

                    // Wait past another budget window to guarantee zero subsequent orders or retries.
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    let submitted = venue_state.submitted_orders.lock().unwrap().clone();
                    assert_eq!(
                        submitted.len(),
                        2,
                        "SOL must never be submitted after deadline and no retries may occur: {submitted:?}"
                    );
                    assert_eq!(submitted[0]["a"], 0);
                    assert_eq!(submitted[0]["s"], "0.01");
                    assert_eq!(submitted[0]["b"], false);
                    assert_eq!(submitted[0]["r"], true);
                    assert_eq!(submitted[1]["a"], 1);
                    assert_eq!(submitted[1]["s"], "0.25");
                    assert_eq!(submitted[1]["b"], false);
                    assert_eq!(submitted[1]["r"], true);
                }
                CloseAllIpcScenario::ClientDisconnect => {
                    // Hold ETH's l2Book fetch so BTC finishes, then drop the client IPC connection
                    // while ETH is waiting for its quote (before ETH or SOL are submitted).
                    venue_state.hold_eth_l2.store(true, Ordering::SeqCst);
                    let mut client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut client,
                        &IpcRequest::Command(Request {
                            expression: "close all --account".into(),
                            instrument: None,
                            workdir: None,
                        }),
                    )
                    .await
                    .unwrap();

                    timeout(Duration::from_secs(5), venue_state.eth_l2_entered.notified())
                        .await
                        .expect("close all should reach ETH quote fetch after closing BTC");
                    assert_eq!(
                        venue_state.submitted_orders.lock().unwrap().len(),
                        1,
                        "only BTC should be submitted before disconnect"
                    );

                    // Simulate client IPC timeout & disconnect.
                    drop(client);
                    tokio::time::sleep(Duration::from_millis(80)).await;

                    // Release ETH's held quote; daemon must have cancelled and submit ZERO further orders!
                    venue_state.hold_eth_l2.store(false, Ordering::SeqCst);
                    venue_state.eth_l2_release.notify_waiters();
                    tokio::time::sleep(Duration::from_millis(250)).await;

                    let submitted = venue_state.submitted_orders.lock().unwrap().clone();
                    assert_eq!(
                        submitted.len(),
                        1,
                        "no subsequent close orders may be submitted after client disconnect: {submitted:?}"
                    );
                    assert_eq!(submitted[0]["a"], 0);
                    assert_eq!(submitted[0]["s"], "0.01");
                    assert_eq!(submitted[0]["r"], true);

                    // Even though the client disconnected and could not receive the IPC reply,
                    // serve() MUST have durably persisted the full CloseBatch receipt on disk.
                    let raw_journal = std::fs::read_to_string(&close_journal_path)
                        .expect("client-disconnect close all must durably persist receipt journal");
                    let lines: Vec<&str> = raw_journal.lines().collect();
                    assert_eq!(lines.len(), 1);
                    let record: DurableCloseBatchRecord = serde_json::from_str(lines[0]).unwrap();
                    let Reply::CommandResult { result, .. } = record.reply else {
                        panic!("expected persisted CommandResult");
                    };
                    let Some(ExchangeResult::CloseBatch(persisted_batch)) = result.exchange else {
                        panic!("expected persisted CloseBatch");
                    };
                    assert_eq!(persisted_batch.items.len(), 3);
                    let CloseBatchOutcome::Submitted(btc_report) = &persisted_batch.items[0].outcome
                    else {
                        panic!("expected persisted BTC Submitted receipt");
                    };
                    assert_eq!(btc_report.venue_order_id.as_str(), "95000");
                    assert_eq!(btc_report.filled_qty, Quantity::from("0.0100"));
                    assert!(matches!(
                        &persisted_batch.items[1].outcome,
                        CloseBatchOutcome::Failed(err)
                            if err.code == CLOSE_UNSUBMITTED_DISCONNECTED_CODE
                    ));
                    assert!(matches!(
                        &persisted_batch.items[2].outcome,
                        CloseBatchOutcome::Failed(err)
                            if err.code == CLOSE_UNSUBMITTED_DISCONNECTED_CODE
                    ));
                }
                CloseAllIpcScenario::LargeBatch321Positions => {
                    // Hold POS000's l2Book quote past the 400ms daemon budget so BTC fills and
                    // all 320 remaining positions (POS000..POS319) stop as deadline-unsubmitted,
                    // producing a >64 KiB raw CloseBatch that velod must bound in priority order.
                    venue_state.hold_eth_l2.store(true, Ordering::SeqCst);

                    let mut client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut client,
                        &IpcRequest::Command(Request {
                            expression: "close all --account".into(),
                            instrument: None,
                            workdir: None,
                        }),
                    )
                    .await
                    .unwrap();
                    let reply: Reply = timeout(Duration::from_secs(5), read_frame(&mut client))
                        .await
                        .expect("large 321-position close all must return cleanly before timeout")
                        .expect("large close all frame must fit under 64 KiB")
                        .expect("non-empty reply");

                    // Release the held POS000 HTTP handler cleanly before shutdown.
                    venue_state.hold_eth_l2.store(false, Ordering::SeqCst);
                    venue_state.eth_l2_release.notify_waiters();

                    let wire_bytes = serde_json::to_vec(&reply).unwrap();
                    assert!(
                        wire_bytes.len() <= MAX_FRAME_BYTES,
                        "replied close all frame must be <= 64 KiB, got {}",
                        wire_bytes.len()
                    );

                    // Verify exact 8e9a681f v7.0 client schema deserializes the real velod reply!
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "event", rename_all = "snake_case")]
                    enum Legacy8e9a681fReply {
                        CommandResult {
                            result: Legacy8e9a681fCommandResult,
                        },
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCommandResult {
                        exchange: Option<Legacy8e9a681fExchangeResult>,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "kind", content = "data", rename_all = "snake_case")]
                    enum Legacy8e9a681fExchangeResult {
                        CloseBatch(Legacy8e9a681fCloseBatchResult),
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCloseBatchResult {
                        items: Vec<Legacy8e9a681fCloseBatchItem>,
                        #[serde(default)]
                        omitted: usize,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCloseBatchItem {
                        instrument: InstrumentId,
                        outcome: Legacy8e9a681fCloseBatchOutcome,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "status", content = "data", rename_all = "snake_case")]
                    #[expect(
                        clippy::large_enum_variant,
                        reason = "Exact mirror of 8e9a681f v7.0 CloseBatchOutcome"
                    )]
                    enum Legacy8e9a681fCloseBatchOutcome {
                        Flat,
                        Submitted(nautilus_model::reports::OrderStatusReport),
                        Failed(CommandError),
                        Unknown(#[expect(dead_code)] CommandError),
                    }

                    let Legacy8e9a681fReply::CommandResult { result: legacy_res } =
                        serde_json::from_slice(&wire_bytes).expect(
                            "8e9a681f v7.0 client must deserialize bounded 321-position reply",
                        );
                    let Some(Legacy8e9a681fExchangeResult::CloseBatch(legacy_batch)) =
                        legacy_res.exchange
                    else {
                        panic!("expected legacy CloseBatch");
                    };
                    assert_eq!(
                        legacy_batch.items[0].instrument,
                        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
                    );
                    assert!(matches!(
                        &legacy_batch.items[0].outcome,
                        Legacy8e9a681fCloseBatchOutcome::Submitted(r)
                            if r.order_status == OrderStatus::Filled
                                && r.filled_qty == Quantity::from("0.0100")
                    ));
                    assert!(
                        legacy_batch.items[1..legacy_batch.items.len() - 1]
                            .iter()
                            .all(|item| matches!(
                                &item.outcome,
                                Legacy8e9a681fCloseBatchOutcome::Failed(err)
                                    if err.code == CLOSE_UNSUBMITTED_DEADLINE_CODE
                            )),
                        "remaining legacy items must deserialize cleanly as v7.0 Failed(close_deadline_exceeded)"
                    );
                    assert!(matches!(
                        &legacy_batch.items[legacy_batch.items.len() - 1].outcome,
                        Legacy8e9a681fCloseBatchOutcome::Failed(err)
                            if err.code == CLOSE_RESPONSE_TRUNCATED_CODE
                                && err.message.contains("durably persisted at")
                    ));
                    assert!(legacy_batch.omitted > 0);

                    let Reply::CommandResult { simulated, result } = reply else {
                        panic!("expected CloseBatch CommandResult (NOT response_too_large), got: {reply:?}");
                    };
                    assert!(!simulated);
                    let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
                        panic!("expected CloseBatch, got: {:?}", result.exchange);
                    };
                    assert!(batch.is_incomplete());
                    assert!(batch.omitted > 0, "expected lower-priority unsubmitted items omitted");
                    let real_items: Vec<_> = batch
                        .items
                        .iter()
                        .filter(|item| !is_truncation_indicator(item))
                        .collect();
                    let truncation_indicators: Vec<_> = batch
                        .items
                        .iter()
                        .filter(|item| is_truncation_indicator(item))
                        .collect();
                    assert_eq!(truncation_indicators.len(), 1);
                    assert_eq!(real_items.len() + batch.omitted, 321);
                    let summary = batch
                        .summary
                        .expect("bounded large batch must carry truthful summary counts");
                    assert_eq!(summary.total, 321);
                    assert_eq!(summary.submitted, 1);
                    assert_eq!(summary.filled, 1);
                    assert_eq!(summary.incomplete, 0);
                    assert_eq!(summary.unknown, 0);
                    assert_eq!(summary.failed, 0);
                    assert_eq!(summary.unsubmitted, 320);

                    // Filled BTC receipt MUST be preserved first with full order IDs & filled qty.
                    assert_eq!(
                        real_items[0].instrument,
                        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
                    );
                    let CloseBatchOutcome::Submitted(ref btc_report) = real_items[0].outcome else {
                        panic!("expected preserved BTC Submitted receipt, got: {:?}", real_items[0].outcome);
                    };
                    assert_eq!(btc_report.order_status, OrderStatus::Filled);
                    assert_eq!(btc_report.venue_order_id.as_str(), "95000");
                    assert!(btc_report.client_order_id.is_some());
                    assert_eq!(btc_report.filled_qty, Quantity::from("0.0100"));
                    assert!(
                        real_items[1..]
                            .iter()
                            .all(|item| item.outcome.is_unsubmitted()),
                        "all remaining real kept items must be unsubmitted"
                    );

                    // Zero subsequent orders or retries after budget exhaustion.
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    let submitted = venue_state.submitted_orders.lock().unwrap().clone();
                    assert_eq!(
                        submitted.len(),
                        1,
                        "only BTC may be submitted; zero POS000..POS319 orders or retries allowed: {submitted:?}"
                    );
                    assert_eq!(submitted[0]["a"], 0);
                    assert_eq!(submitted[0]["s"], "0.01");
                    assert_eq!(submitted[0]["r"], true);

                    // Durable JSONL journal on disk preserves all 321 un-truncated items.
                    let raw_journal = std::fs::read_to_string(&close_journal_path)
                        .expect("large 321-position close all must durably persist receipt journal");
                    let lines: Vec<&str> = raw_journal.lines().collect();
                    assert_eq!(lines.len(), 1);
                    let record: DurableCloseBatchRecord = serde_json::from_str(lines[0]).unwrap();
                    let Reply::CommandResult { result, .. } = record.reply else {
                        panic!("expected persisted CommandResult");
                    };
                    let Some(ExchangeResult::CloseBatch(persisted_batch)) = result.exchange else {
                        panic!("expected persisted CloseBatch");
                    };
                    assert_eq!(persisted_batch.omitted, 0);
                    assert_eq!(persisted_batch.items.len(), 321);
                    let CloseBatchOutcome::Submitted(btc_report) = &persisted_batch.items[0].outcome
                    else {
                        panic!("expected persisted BTC Submitted receipt");
                    };
                    assert_eq!(btc_report.venue_order_id.as_str(), "95000");
                    assert_eq!(btc_report.filled_qty, Quantity::from("0.0100"));
                }
                CloseAllIpcScenario::ResponseFrameBudget250Positions => {
                    // Fill the bounded 128-slot `Reports` channel completely BEFORE running
                    // `close all` to prove durable persistence succeeds even when `Reports::send`
                    // drops the stream event!
                    for idx in 0..crate::reporting::TEST_LOG_CAPACITY {
                        reports_handle.send(Report::Event(json!({ "filler": idx })));
                    }

                    // 250 open positions whose full Filled receipts would exceed 64 KiB.
                    // Pre-submission response-frame budgeting in `close_all_positions` must stop
                    // submitting BEFORE exceeding 64 KiB so ZERO submitted/unknown receipts are
                    // omitted from the wire reply, remaining positions are never sent to the venue,
                    // and at least one visible `Failed(close_response_budget_exceeded)` row ensures
                    // both new CLI and legacy 8e9a681f v7.0 CLI exit non-zero.
                    let mut client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut client,
                        &IpcRequest::Command(Request {
                            expression: "close all --account".into(),
                            instrument: None,
                            workdir: None,
                        }),
                    )
                    .await
                    .unwrap();
                    let reply: Reply = timeout(Duration::from_secs(20), read_frame(&mut client))
                        .await
                        .expect("250-position close all must return cleanly before timeout")
                        .expect("response-budgeted close all must fit under 64 KiB")
                        .expect("non-empty reply");

                    let wire_bytes = serde_json::to_vec(&reply).unwrap();
                    assert!(
                        wire_bytes.len() <= MAX_FRAME_BYTES,
                        "replied close all frame must be <= 64 KiB, got {}",
                        wire_bytes.len()
                    );

                    // Exact 8e9a681f v7.0 client schema + main.rs:1265 exit-code predicate.
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "event", rename_all = "snake_case")]
                    enum Legacy8e9a681fReply {
                        CommandResult {
                            result: Legacy8e9a681fCommandResult,
                        },
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCommandResult {
                        exchange: Option<Legacy8e9a681fExchangeResult>,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "kind", content = "data", rename_all = "snake_case")]
                    enum Legacy8e9a681fExchangeResult {
                        CloseBatch(Legacy8e9a681fCloseBatchResult),
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCloseBatchResult {
                        items: Vec<Legacy8e9a681fCloseBatchItem>,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCloseBatchItem {
                        #[expect(dead_code)]
                        instrument: InstrumentId,
                        outcome: Legacy8e9a681fCloseBatchOutcome,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "status", content = "data", rename_all = "snake_case")]
                    #[expect(
                        clippy::large_enum_variant,
                        reason = "Exact mirror of 8e9a681f v7.0 CloseBatchOutcome"
                    )]
                    enum Legacy8e9a681fCloseBatchOutcome {
                        Flat,
                        Submitted(nautilus_model::reports::OrderStatusReport),
                        Failed(CommandError),
                        Unknown(#[expect(dead_code)] CommandError),
                    }

                    let Legacy8e9a681fReply::CommandResult { result: legacy_res } =
                        serde_json::from_slice(&wire_bytes).expect(
                            "8e9a681f v7.0 client must deserialize response-budgeted batch reply",
                        );
                    let Some(Legacy8e9a681fExchangeResult::CloseBatch(legacy_batch)) =
                        legacy_res.exchange
                    else {
                        panic!("expected legacy CloseBatch");
                    };
                    let legacy_exits_nonzero = legacy_batch.items.iter().any(|item| match &item.outcome {
                        Legacy8e9a681fCloseBatchOutcome::Failed(_)
                        | Legacy8e9a681fCloseBatchOutcome::Unknown(_) => true,
                        Legacy8e9a681fCloseBatchOutcome::Submitted(r) => {
                            r.order_status != OrderStatus::Filled || r.filled_qty < r.quantity
                        }
                        Legacy8e9a681fCloseBatchOutcome::Flat => false,
                    });
                    assert!(
                        legacy_exits_nonzero,
                        "8e9a681f v7.0 CLI inspecting only visible items must exit non-zero"
                    );
                    assert!(legacy_batch.items.iter().any(|item| matches!(
                        &item.outcome,
                        Legacy8e9a681fCloseBatchOutcome::Failed(err)
                            if err.code == CLOSE_UNSUBMITTED_RESPONSE_BUDGET_CODE
                    )));

                    let Reply::CommandResult { simulated, result } = reply else {
                        panic!("expected CloseBatch CommandResult, got: {reply:?}");
                    };
                    assert!(!simulated);
                    let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
                        panic!("expected CloseBatch, got: {:?}", result.exchange);
                    };
                    assert!(batch.is_incomplete(), "new CLI must exit non-zero");
                    let summary = batch
                        .summary
                        .expect("response-budgeted close batch must carry truthful summary");
                    assert_eq!(summary.total, 250);
                    assert!(
                        summary.submitted > 0 && summary.submitted < 250,
                        "expected pre-submission frame budget to stop partway through 250 positions: {summary:?}"
                    );
                    assert_eq!(summary.filled, summary.submitted);
                    assert_eq!(summary.incomplete, 0);
                    assert_eq!(summary.unknown, 0);
                    assert_eq!(summary.failed, 0);
                    assert_eq!(summary.unsubmitted, 250 - summary.submitted);
                    let real_items_count = batch
                        .items
                        .iter()
                        .filter(|item| !is_truncation_indicator(item))
                        .count();
                    assert_eq!(real_items_count + batch.omitted, 250);
                    if batch.omitted > 0 {
                        assert!(batch.items.iter().any(|item| matches!(
                            &item.outcome,
                            CloseBatchOutcome::Failed(err)
                                if err.code == CLOSE_RESPONSE_TRUNCATED_CODE
                                    && err.message.contains("durably persisted at")
                        )));
                    }

                    // ZERO submitted/unknown receipts may be omitted from the IPC reply!
                    let kept_submitted: Vec<_> = batch
                        .items
                        .iter()
                        .filter_map(|item| match &item.outcome {
                            CloseBatchOutcome::Submitted(report) => Some((item.instrument, report)),
                            _ => None,
                        })
                        .collect();
                    assert_eq!(
                        kept_submitted.len(),
                        summary.submitted,
                        "EVERY submitted order receipt must be present in the IPC reply (zero Tier 0 omission)"
                    );
                    for (idx, (_inst, report)) in kept_submitted.iter().enumerate() {
                        assert_eq!(report.order_status, OrderStatus::Filled);
                        assert_eq!(report.filled_qty, Quantity::from("1.00"));
                        assert_eq!(report.venue_order_id.as_str(), (95_000 + idx).to_string());
                        assert!(report.client_order_id.is_some());
                    }

                    // At least one visible Failed(close_response_budget_exceeded) unsubmitted row.
                    let visible_unsubmitted: Vec<_> = batch
                        .items
                        .iter()
                        .filter(|item| {
                            matches!(
                                &item.outcome,
                                CloseBatchOutcome::Failed(err)
                                    if err.code == CLOSE_UNSUBMITTED_RESPONSE_BUDGET_CODE
                            )
                        })
                        .collect();
                    assert!(
                        !visible_unsubmitted.is_empty(),
                        "must keep at least one visible unsubmitted row for legacy v7.0 CLI"
                    );
                    assert!(
                        visible_unsubmitted
                            .iter()
                            .all(|item| item.outcome.is_unsubmitted())
                    );

                    // Confirm zero post-stop orders and zero automatic retries.
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let submitted = venue_state.submitted_orders.lock().unwrap().clone();
                    assert_eq!(
                        submitted.len(),
                        summary.submitted,
                        "remaining positions must NEVER be submitted to venue and zero retries may occur"
                    );
                    for order in &submitted {
                        assert_eq!(order["r"], true);
                        assert_eq!(order["b"], false);
                        assert_eq!(order["s"], "1");
                    }

                    // Verify `Reports::send` dropped the stream event due to 128-cap saturation,
                    // while the confirmed durable JSONL journal on disk STILL recorded all 250 items
                    // and every submitted order ID + filled quantity!
                    assert!(
                        reports_handle.dropped_count() > 0,
                        "bounded 128-slot Reports queue should have dropped events while full"
                    );
                    let raw_journal = std::fs::read_to_string(&close_journal_path)
                        .expect("serve() must durably persist full CloseBatch journal on disk");
                    let lines: Vec<&str> = raw_journal.lines().collect();
                    assert_eq!(lines.len(), 1);
                    let record: DurableCloseBatchRecord = serde_json::from_str(lines[0]).unwrap();
                    assert_eq!(record.event, "close_batch_receipt");
                    assert_eq!(record.environment, Environment::Testnet);
                    let Reply::CommandResult { result, .. } = record.reply else {
                        panic!("expected persisted CommandResult");
                    };
                    let Some(ExchangeResult::CloseBatch(full_batch)) = result.exchange else {
                        panic!("expected persisted CloseBatch");
                    };
                    assert_eq!(full_batch.omitted, 0);
                    assert_eq!(full_batch.items.len(), 250);
                    for (idx, item) in full_batch.items.iter().enumerate().take(summary.submitted) {
                        let CloseBatchOutcome::Submitted(report) = &item.outcome else {
                            panic!("expected persisted Submitted at index {idx}");
                        };
                        assert_eq!(report.venue_order_id.as_str(), (95_000 + idx).to_string());
                        assert_eq!(report.filled_qty, Quantity::from("1.00"));
                    }
                }
                CloseAllIpcScenario::ContendedJournalLockNonBlocking => {
                    // Pre-create the close-batch journal and hold an exclusive OS file lock on it
                    // BEFORE issuing `close all`. `velod` MUST offload persistence onto
                    // `spawn_blocking` so concurrent IPC commands on the same `LocalSet` stay
                    // responsive without stalling, AND `close all` must return cleanly within its
                    // bounded persistence budget honestly reporting persistence timeout.
                    let lock_holder = open_private_read_write(&close_journal_path).unwrap();
                    lock_holder.lock().unwrap();

                    venue_state.hold_eth_l2.store(true, Ordering::SeqCst);
                    let close_started = tokio::time::Instant::now();
                    let mut close_client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut close_client,
                        &IpcRequest::Command(Request {
                            expression: "close all --account".into(),
                            instrument: None,
                            workdir: None,
                        }),
                    )
                    .await
                    .unwrap();

                    // Wait until BTC fills and POS000 hits `hold_eth_l2`, then wait slightly past
                    // the 250ms close-batch deadline so `serve()` is actively waiting on the
                    // contended journal lock inside `spawn_blocking` (650ms persistence budget).
                    timeout(Duration::from_secs(5), venue_state.eth_l2_entered.notified())
                        .await
                        .expect("close all should reach POS000 quote fetch after closing BTC");
                    tokio::time::sleep(Duration::from_millis(320)).await;

                    // Issue concurrent IPC requests on the SAME single-threaded `LocalSet` while
                    // `close all` is waiting on the contended journal lock!
                    let concurrent_started = tokio::time::Instant::now();
                    let mut info_client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut info_client,
                        &IpcRequest::Control(ControlRequest::DaemonInfo),
                    )
                    .await
                    .unwrap();
                    let info_reply: Reply =
                        timeout(Duration::from_millis(300), read_frame(&mut info_client))
                            .await
                            .expect("concurrent DaemonInfo must NOT stall behind contended journal lock")
                            .unwrap()
                            .unwrap();
                    assert!(matches!(info_reply, Reply::DaemonInfo { .. }));

                    let status_reply = timeout(
                        Duration::from_millis(300),
                        send_ipc_cmd(&endpoint, "query status"),
                    )
                    .await
                    .expect("concurrent `query status` must NOT stall behind contended journal lock");
                    assert!(matches!(status_reply, Reply::CommandResult { .. }));
                    let concurrent_elapsed = concurrent_started.elapsed();
                    let concurrent_finished_at = tokio::time::Instant::now();
                    assert!(
                        concurrent_elapsed < Duration::from_millis(300),
                        "concurrent IPC requests should complete promptly without LocalSet stall, elapsed={concurrent_elapsed:?}"
                    );

                    // Now await the `close all` reply; it must finish promptly after its bounded
                    // 650ms persistence timeout expires (well before any client timeout).
                    let close_reply: Reply =
                        timeout(Duration::from_secs(3), read_frame(&mut close_client))
                            .await
                            .expect("close all must return on time when journal lock is contended")
                            .expect("bounded frame must decode")
                            .expect("non-empty reply");
                    let close_finished_at = tokio::time::Instant::now();
                    let close_elapsed = close_started.elapsed();
                    assert!(
                        concurrent_finished_at < close_finished_at,
                        "concurrent LocalSet IPC requests must finish BEFORE contended close-all persistence times out"
                    );
                    assert!(
                        close_elapsed < Duration::from_secs(3),
                        "close all must stay strictly bounded, elapsed={close_elapsed:?}"
                    );

                    // Release mock quote hold and OS file lock before assertions/teardown.
                    venue_state.hold_eth_l2.store(false, Ordering::SeqCst);
                    venue_state.eth_l2_release.notify_waiters();
                    let _ = lock_holder.unlock();
                    drop(lock_holder);

                    let wire_bytes = serde_json::to_vec(&close_reply).unwrap();
                    assert!(wire_bytes.len() <= MAX_FRAME_BYTES);
                    let Reply::CommandResult { simulated, result } = close_reply else {
                        panic!("expected CloseBatch CommandResult, got: {close_reply:?}");
                    };
                    assert!(!simulated);
                    let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
                        panic!("expected CloseBatch, got: {:?}", result.exchange);
                    };
                    assert!(batch.is_incomplete());
                    assert!(batch.omitted > 0);
                    let summary = batch.summary.expect("summary must be populated");
                    assert_eq!(summary.total, 321);
                    assert_eq!(summary.submitted, 1);
                    assert_eq!(summary.filled, 1);
                    assert_eq!(summary.unsubmitted, 320);
                    let CloseBatchOutcome::Submitted(ref btc_report) = batch.items[0].outcome else {
                        panic!("expected BTC Submitted receipt preserved at index 0");
                    };
                    assert_eq!(btc_report.venue_order_id.as_str(), "95000");
                    assert_eq!(btc_report.filled_qty, Quantity::from("0.0100"));

                    // Truncation indicator MUST honestly report persistence timeout/failure!
                    let indicator = batch
                        .items
                        .iter()
                        .find_map(|item| match &item.outcome {
                            CloseBatchOutcome::Failed(err)
                                if err.code == CLOSE_RESPONSE_TRUNCATED_CODE =>
                            {
                                Some(err)
                            }
                            _ => None,
                        })
                        .expect("truncated batch must emit Failed(close_response_truncated)");
                    assert!(
                        indicator
                            .message
                            .contains("durable receipt persistence failed")
                            && indicator.message.contains("timed out")
                            && !indicator.message.contains("durably persisted at"),
                        "contended lock timeout must honestly report failure, got: {:?}",
                        indicator.message
                    );
                }
                CloseAllIpcScenario::HungWriteBoundedShutdown => {
                    // Trigger a `close all` whose durable journal write ENTERS the active
                    // write/sync step (`write_hook`) and hangs indefinitely on `hook_release_rx`.
                    venue_state.hold_eth_l2.store(true, Ordering::SeqCst);
                    let close_started = tokio::time::Instant::now();
                    let mut close_client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut close_client,
                        &IpcRequest::Command(Request {
                            expression: "close all --account".into(),
                            instrument: None,
                            workdir: None,
                        }),
                    )
                    .await
                    .unwrap();

                    // Wait until the dedicated OS writer thread has genuinely ENTERED the active
                    // write/sync step (distinct from pre-lock contention).
                    tokio::task::spawn_blocking(move || {
                        hook_entered_rx
                            .recv_timeout(Duration::from_secs(5))
                            .expect("journal writer must enter active write/sync hook")
                    })
                    .await
                    .unwrap();

                    // (a) `close all` MUST return on time within budget honestly marking
                    // persistence timed out / unconfirmed while preserving BTC's filled receipt
                    // and legacy 8e9a681f v7.0 non-zero exit!
                    let close_reply: Reply =
                        timeout(Duration::from_secs(2), read_frame(&mut close_client))
                            .await
                            .expect("close all must return on time even when write/sync is hung")
                            .expect("bounded frame must decode")
                            .expect("non-empty reply");
                    assert!(
                        close_started.elapsed() < Duration::from_secs(2),
                        "close all must stay strictly bounded, elapsed={:?}",
                        close_started.elapsed()
                    );

                    // Release mock quote hold so server shutdown is clean, while keeping the
                    // journal write/sync hook STILL HUNG!
                    venue_state.hold_eth_l2.store(false, Ordering::SeqCst);
                    venue_state.eth_l2_release.notify_waiters();

                    let wire_bytes = serde_json::to_vec(&close_reply).unwrap();
                    assert!(wire_bytes.len() <= MAX_FRAME_BYTES);
                    let Reply::CommandResult { simulated, result } = close_reply else {
                        panic!("expected CloseBatch CommandResult, got: {close_reply:?}");
                    };
                    assert!(!simulated);
                    let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
                        panic!("expected CloseBatch, got: {:?}", result.exchange);
                    };
                    assert!(batch.is_incomplete());
                    assert!(batch.omitted > 0);
                    let summary = batch.summary.expect("summary must be populated");
                    assert_eq!(summary.total, 321);
                    assert_eq!(summary.submitted, 1);
                    assert_eq!(summary.filled, 1);
                    assert_eq!(summary.unsubmitted, 320);
                    let CloseBatchOutcome::Submitted(ref btc_report) = batch.items[0].outcome else {
                        panic!("expected BTC Submitted receipt preserved at index 0");
                    };
                    assert_eq!(btc_report.venue_order_id.as_str(), "95000");
                    assert_eq!(btc_report.filled_qty, Quantity::from("0.0100"));
                    let indicator = batch
                        .items
                        .iter()
                        .find_map(|item| match &item.outcome {
                            CloseBatchOutcome::Failed(err)
                                if err.code == CLOSE_RESPONSE_TRUNCATED_CODE =>
                            {
                                Some(err)
                            }
                            _ => None,
                        })
                        .expect("truncated batch must emit Failed(close_response_truncated)");
                    assert!(
                        indicator
                            .message
                            .contains("durable receipt persistence failed")
                            && indicator.message.contains("timed out")
                            && !indicator.message.contains("durably persisted at"),
                        "hung write/sync timeout must honestly report failure, got: {:?}",
                        indicator.message
                    );

                    // Verify exact 8e9a681f v7.0 client schema deserializes & exits non-zero.
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "event", rename_all = "snake_case")]
                    enum Legacy8e9a681fReply {
                        CommandResult {
                            result: Legacy8e9a681fCommandResult,
                        },
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCommandResult {
                        exchange: Option<Legacy8e9a681fExchangeResult>,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "kind", content = "data", rename_all = "snake_case")]
                    enum Legacy8e9a681fExchangeResult {
                        CloseBatch(Legacy8e9a681fCloseBatchResult),
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCloseBatchResult {
                        items: Vec<Legacy8e9a681fCloseBatchItem>,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    struct Legacy8e9a681fCloseBatchItem {
                        #[expect(dead_code)]
                        instrument: InstrumentId,
                        outcome: Legacy8e9a681fCloseBatchOutcome,
                    }
                    #[derive(Debug, serde::Deserialize)]
                    #[serde(tag = "status", content = "data", rename_all = "snake_case")]
                    #[expect(
                        clippy::large_enum_variant,
                        reason = "Exact mirror of 8e9a681f v7.0 CloseBatchOutcome"
                    )]
                    enum Legacy8e9a681fCloseBatchOutcome {
                        Flat,
                        Submitted(#[expect(dead_code)] nautilus_model::reports::OrderStatusReport),
                        Failed(CommandError),
                        Unknown(#[expect(dead_code)] CommandError),
                    }
                    let Legacy8e9a681fReply::CommandResult { result: legacy_res } =
                        serde_json::from_slice(&wire_bytes).unwrap();
                    let Some(Legacy8e9a681fExchangeResult::CloseBatch(legacy_batch)) =
                        legacy_res.exchange
                    else {
                        panic!("expected legacy CloseBatch");
                    };
                    assert!(legacy_batch.items.iter().any(|item| matches!(
                        &item.outcome,
                        Legacy8e9a681fCloseBatchOutcome::Failed(err)
                            if err.code == CLOSE_RESPONSE_TRUNCATED_CODE
                    )));

                    // (b) While the write/sync hook is STILL hung, concurrent IPC requests on the
                    // same `LocalSet` MUST succeed promptly!
                    let mut info_client = connect(&endpoint).await.unwrap();
                    write_frame(
                        &mut info_client,
                        &IpcRequest::Control(ControlRequest::DaemonInfo),
                    )
                    .await
                    .unwrap();
                    let info_reply: Reply =
                        timeout(Duration::from_millis(250), read_frame(&mut info_client))
                            .await
                            .expect("DaemonInfo must succeed promptly while write/sync is hung")
                            .unwrap()
                            .unwrap();
                    assert!(matches!(info_reply, Reply::DaemonInfo { .. }));
                }
            }

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match scenario {
                CloseAllIpcScenario::DeadlineBudget => {
                    // The deliberately unanswered ETH submission remains unresolved at shutdown
                    // (proving it was genuinely in-flight/unknown while SOL was never submitted).
                    let err = hot_swap
                        .shutdown_active_host()
                        .await
                        .expect_err("deliberately unanswered ETH close must be flagged at shutdown");
                    assert!(
                        err.to_string().contains("VELO-CLS-"),
                        "expected unresolved ETH client order ID at shutdown, got: {err}"
                    );
                }
                CloseAllIpcScenario::ClientDisconnect
                | CloseAllIpcScenario::LargeBatch321Positions
                | CloseAllIpcScenario::ResponseFrameBudget250Positions
                | CloseAllIpcScenario::ContendedJournalLockNonBlocking
                | CloseAllIpcScenario::HungWriteBoundedShutdown => {
                    hot_swap.shutdown_active_host().await.unwrap();
                }
            }
            http_task.abort();
            ws_task.abort();
        }));

        // (c) Mirror apps/velod/src/main.rs:782-786: drop(local), drop(runtime), reporter.finish(true)
        // MUST complete promptly within the bounded shutdown window EVEN WHILE the write/sync hook
        // is still blocked/hung (proving zero Tokio spawn_blocking runtime-drop hang)!
        let shutdown_drop_started = std::time::Instant::now();
        drop(local);
        drop(rt);
        if let Some(reporter) = reporter_for_finish {
            reporter.finish(true).unwrap();
        }
        if scenario == CloseAllIpcScenario::HungWriteBoundedShutdown {
            let shutdown_drop_elapsed = shutdown_drop_started.elapsed();
            assert!(
                shutdown_drop_elapsed < Duration::from_millis(500),
                "daemon shutdown + drop(runtime) + reporter.finish must complete promptly within bounded shutdown window while write/sync is hung, elapsed={shutdown_drop_elapsed:?}"
            );
            // Release the test barrier now so the detached OS writer thread exits cleanly before
            // `dir` is removed.
            let _ = hook_release_tx.send(());
            let _ = hook_exited_rx.recv_timeout(Duration::from_secs(2));
        }
    }

    #[test]
    fn close_all_deadline_budget_returns_verifiable_submitted_unknown_and_unsubmitted_before_client_timeout()
     {
        run_close_all_ipc_scenario("close-all-budget", CloseAllIpcScenario::DeadlineBudget);
    }

    #[test]
    fn close_all_client_disconnect_prevents_post_disconnect_order_submissions() {
        run_close_all_ipc_scenario(
            "close-all-disconnect",
            CloseAllIpcScenario::ClientDisconnect,
        );
    }

    #[test]
    fn close_all_large_321_position_batch_fits_64kib_ipc_frame_and_preserves_filled_receipt() {
        run_close_all_ipc_scenario(
            "close-all-large-321",
            CloseAllIpcScenario::LargeBatch321Positions,
        );
    }

    #[test]
    fn close_all_pre_submission_response_budget_stops_before_64kib_and_preserves_all_submitted_receipts()
     {
        run_close_all_ipc_scenario(
            "close-all-resp-budget",
            CloseAllIpcScenario::ResponseFrameBudget250Positions,
        );
    }

    #[test]
    fn close_all_contended_journal_lock_does_not_stall_localset_and_returns_bounded_receipt() {
        run_close_all_ipc_scenario(
            "close-all-contended-lock",
            CloseAllIpcScenario::ContendedJournalLockNonBlocking,
        );
    }

    #[test]
    fn close_all_hung_in_progress_write_allows_prompt_daemon_shutdown_and_runtime_drop() {
        run_close_all_ipc_scenario(
            "close-all-hung-write",
            CloseAllIpcScenario::HungWriteBoundedShutdown,
        );
    }

    #[test]
    fn hot_swap_slow_startup_intent_cleanup_connects_degraded_allows_safe_actions_and_promotes_to_ready()
     {
        use std::sync::atomic::AtomicUsize;

        use futures_util::{SinkExt, StreamExt};
        use nautilus_common::cache::database::CacheDatabaseAdapter;
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            identifiers::{
                AccountId, ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId, Venue,
            },
            orders::{LimitOrder, OrderAny},
            types::{Price, Quantity},
        };
        use rusqlite::{Connection, OpenFlags};
        use serde_json::{Value, json};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };
        use tokio_tungstenite::{accept_async, tungstenite::Message};
        use velo_command::protocol::RecoveryState;
        use velo_venues::{VenueCredentials, VenueEnvironment, VenueLiveOptions};
        use velod::{
            intent_db::{VeloIntentDatabase, deterministic_cloid_hex},
            live_host::{LiveNodeHost, LiveNodeHostConfig},
            risk_gate::ProposedRiskOrder,
        };

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("slow_startup_cleanup_ipc.sqlite3");
            let account_id = AccountId::from("HYPERLIQUID-001");
            let inst_id = InstrumentId::new(Symbol::from("BTC-USD-PERP"), Venue::from("HYPERLIQUID"));

            // Seed one pre-crash persisted reduce-only IOC order intent in SQLite.
            let cid = ClientOrderId::from("VELO-IPC-SLOW-CLEANUP-1");
            let cloid = deterministic_cloid_hex(cid);
            {
                let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
                let order = OrderAny::Limit(LimitOrder::new(
                    TraderId::from("TRADER-SLOW-CLEANUP"),
                    StrategyId::from("VELO-MANUAL-001"),
                    inst_id,
                    cid,
                    OrderSide::Sell,
                    Quantity::from("0.01000"),
                    Price::from("49900.0"),
                    TimeInForce::Ioc,
                    None,
                    false,
                    true,
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_000_000_000_000u64),
                ));
                db.add_order(&order, None).unwrap();
                db.flush_writes().unwrap();
                assert_eq!(db.list_order_intents().unwrap().len(), 1);
            }

            let order_submit_count = Arc::new(AtomicUsize::new(0));
            let cloid_for_http = cloid.clone();
            let submits_for_http = Arc::clone(&order_submit_count);
            let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_addr = http_listener.local_addr().unwrap();
            let http_task = tokio::spawn(async move {
                while let Ok((mut stream, _)) = http_listener.accept().await {
                    let cloid = cloid_for_http.clone();
                    let submits = Arc::clone(&submits_for_http);
                    tokio::spawn(async move {
                        let mut buf = Vec::with_capacity(4096);
                        let mut tmp = [0u8; 2048];
                        let mut header_end = None;
                        let mut content_len = 0usize;
                        while let Ok(n) = stream.read(&mut tmp).await {
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let headers = String::from_utf8_lossy(&buf[..pos]);
                                for line in headers.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.eq_ignore_ascii_case("content-length")
                                    {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(hend) = header_end
                                && buf.len() >= hend + content_len
                            {
                                break;
                            }
                        }
                        let Some(hend) = header_end else {
                            return;
                        };
                        let req_line = String::from_utf8_lossy(&buf[..hend])
                            .lines()
                            .next()
                            .unwrap_or("")
                            .to_owned();
                        if req_line.contains("/exchange") {
                            submits.fetch_add(1, Ordering::SeqCst);
                        }
                        let req: Value =
                            serde_json::from_slice(&buf[hend..buf.len().min(hend + content_len)])
                                .unwrap_or(Value::Null);
                        let req_type = req.get("type").and_then(Value::as_str).unwrap_or("");
                        let resp = match req_type {
                            "allPerpMetas" => json!([{
                                "universe": [
                                    { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                                ]
                            }]),
                            "perpDexs" => json!([null]),
                            "meta" => json!({
                                "universe": [
                                    { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                                ]
                            }),
                            "spotMeta" => json!({
                                "tokens": [{
                                    "name": "USDC",
                                    "szDecimals": 8,
                                    "weiDecimals": 8,
                                    "index": 0,
                                    "tokenId": "0x00000000000000000000000000000000",
                                    "isCanonical": true
                                }],
                                "universe": []
                            }),
                            "metaAndAssetCtxs" => json!([
                                {
                                    "universe": [
                                        { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                                    ]
                                },
                                [{
                                    "funding": "0.0001",
                                    "openInterest": "1000.0",
                                    "prevDayPx": "50000.0",
                                    "dayNtlVlm": "10000000.0",
                                    "premium": "0.0001",
                                    "oraclePx": "50000.0",
                                    "markPx": "50000.0",
                                    "midPx": "50000.0",
                                    "impactPxs": ["49999.0", "50001.0"]
                                }]
                            ]),
                            "l2Book" => json!({
                                "coin": "BTC",
                                "time": std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap()
                                    .as_millis() as u64,
                                "levels": [
                                    [{ "px": "49999.0", "sz": "2.0", "n": 1 }],
                                    [{ "px": "50001.0", "sz": "2.0", "n": 1 }]
                                ]
                            }),
                            "clearinghouseState" => json!({
                                "assetPositions": [{
                                    "type": "oneWay",
                                    "position": {
                                        "coin": "BTC",
                                        "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                        "entryPx": "50000.0",
                                        "leverage": { "type": "cross", "value": 10 },
                                        "liquidationPx": "25000.0",
                                        "marginUsed": "500.0",
                                        "maxLeverage": 50,
                                        "positionValue": "1128.5",
                                        "returnOnEquity": "0.0",
                                        "szi": "0.02257",
                                        "unrealizedPnl": "0.0"
                                    }
                                }],
                                "crossMaintenanceMarginUsed": "0.0",
                                "crossMarginSummary": {
                                    "accountValue": "100000.0",
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": "100000.0"
                                },
                                "marginSummary": {
                                    "accountValue": "100000.0",
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": "100000.0"
                                },
                                "time": 1_700_000_000_000u64,
                                "withdrawable": "100000.0"
                            }),
                            "frontendOpenOrders" | "openOrders" => json!([]),
                            "historicalOrders" => json!([{
                                "order": {
                                    "coin": "BTC",
                                    "side": "A",
                                    "limitPx": "49900.0",
                                    "sz": "0.00257",
                                    "oid": 70001u64,
                                    "timestamp": 1_700_000_000_500u64,
                                    "origSz": "0.01000",
                                    "cloid": cloid,
                                    "orderType": "Limit",
                                    "tif": "Ioc",
                                    "reduceOnly": true,
                                    "isTrigger": false,
                                    "isPositionTpsl": false,
                                    "triggerPx": "0.0",
                                    "triggerCondition": "N/A",
                                    "children": []
                                },
                                "status": "filled",
                                "statusTimestamp": 1_700_000_000_600u64
                            }]),
                            "userFills" => json!([{
                                "coin": "BTC",
                                "px": "50000.0",
                                "sz": "0.00743",
                                "side": "A",
                                "time": 1_700_000_000_550u64,
                                "startPosition": "0.03000",
                                "dir": "Close Long",
                                "closedPnl": "0.0",
                                "hash": "0xabc70001",
                                "oid": 70001u64,
                                "crossed": true,
                                "fee": "0.18575",
                                "tid": 97001u64,
                                "feeToken": "USDC",
                                "cloid": cloid
                            }]),
                            "spotClearinghouseState" => json!({ "balances": [] }),
                            "userAbstraction" => json!("disabled"),
                            "userFillsByTime" | "userFunding" | "twapHistory" => json!([]),
                            "orderStatus" => json!({ "status": "unknownOid" }),
                            _ => json!({}),
                        };
                        let body = serde_json::to_vec(&resp).unwrap();
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                        let _ = stream.shutdown().await;
                    });
                }
            });

            let submits_for_ws = Arc::clone(&order_submit_count);
            let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_addr = ws_listener.local_addr().unwrap();
            let ws_task = tokio::spawn(async move {
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let submits = Arc::clone(&submits_for_ws);
                    tokio::spawn(async move {
                        let Ok(mut ws) = accept_async(stream).await else {
                            return;
                        };
                        while let Some(Ok(msg)) = ws.next().await {
                            let Message::Text(text) = msg else {
                                if let Message::Ping(p) = msg {
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                continue;
                            };
                            let Ok(val) = serde_json::from_str::<Value>(&text) else {
                                continue;
                            };
                            match val.get("method").and_then(Value::as_str).unwrap_or("") {
                                "ping" => {
                                    let _ = ws
                                        .send(Message::Text(
                                            json!({"channel": "pong"}).to_string().into(),
                                        ))
                                        .await;
                                }
                                "subscribe" => {
                                    let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                                    let ack = json!({
                                        "channel": "subscriptionResponse",
                                        "data": { "method": "subscribe", "subscription": sub }
                                    });
                                    let _ = ws.send(Message::Text(ack.to_string().into())).await;
                                }
                                "post" => {
                                    let action_type = val
                                        .pointer("/request/payload/action/type")
                                        .and_then(Value::as_str)
                                        .unwrap_or("");
                                    if action_type == "order" {
                                        submits.fetch_add(1, Ordering::SeqCst);
                                    }
                                }
                                _ => {}
                            }
                        }
                    });
                }
            });

            struct SlowCleanupFactory {
                registry: Arc<VenueRegistry>,
                db_path: PathBuf,
                http_url: String,
                exchange_url: String,
                ws_url: String,
                initial_grace: Duration,
                startup_timeout: Duration,
                arm_barrier_tx: std::sync::Mutex<Option<mpsc::Sender<()>>>,
                locked_rx: std::sync::Mutex<Option<mpsc::Receiver<()>>>,
                barrier_started: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
            }

            impl LiveHostFactory for SlowCleanupFactory {
                fn load_credentials(
                    &self,
                    _environment: Environment,
                ) -> Result<VenueCredentials, CommandError> {
                    Ok(VenueCredentials {
                        api_key: None,
                        api_secret: "0x0000000000000000000000000000000000000000000000000000000000000001"
                            .to_owned(),
                        account_address: Some(
                            "0x0000000000000000000000000000000000000001".to_owned(),
                        ),
                        vault_address: None,
                    })
                }

                fn open_intent_db(
                    &self,
                    _environment: Environment,
                ) -> Result<Option<VeloIntentDatabase>, CommandError> {
                    VeloIntentDatabase::open(&self.db_path, Environment::Testnet, AccountId::from("HYPERLIQUID-001"))
                        .map(Some)
                        .map_err(|e| CommandError::new("db_error", e.to_string()))
                }

                fn build_host(
                    &self,
                    req: LiveHostBuildRequest,
                ) -> Result<LiveNodeHost, CommandError> {
                    let trader_id = TraderId::from("TRADER-SLOW-CLEANUP");
                    let venue = Venue::from("HYPERLIQUID");
                    let account_id = AccountId::from("HYPERLIQUID-001");
                    if !req.connect_execution {
                        return LiveNodeHost::build_offline_live_for_test(
                            &self.registry,
                            trader_id,
                            venue,
                            account_id,
                            false,
                            None,
                            None,
                            None,
                            None,
                            false,
                            false,
                            Some(&req.max_order_submit_rate),
                            Some(&req.max_order_modify_rate),
                        )
                        .map_err(|e| CommandError::new("readonly_build_failed", e.to_string()));
                    }
                    let cfg = LiveNodeHostConfig {
                        trader_id,
                        venue,
                        venue_env: VenueEnvironment::Testnet,
                        account_id,
                        credentials: req.credentials,
                        live_options: VenueLiveOptions {
                            environment: VenueEnvironment::Testnet,
                            account_id: Some(account_id),
                            connect_execution: true,
                            ws_action_limit: req.ws_action_inflight,
                            book_feed: req.book_feed,
                            base_url_http: Some(self.http_url.clone()),
                            base_url_exchange: Some(self.exchange_url.clone()),
                            base_url_ws: Some(self.ws_url.clone()),
                            auto_open_recovery_on_connect: false,
                            ..VenueLiveOptions::default()
                        },
                        intent_db_path: None,
                        preopened_intent_db: req.preopened_intent_db,
                        max_order_notional: req.max_order_notional,
                        max_market_exposure: req.max_market_exposure,
                        max_account_exposure: req.max_account_exposure,
                        max_adverse_price_bps: req.max_adverse_price_bps,
                        max_spread_bps: req.max_spread_bps,
                        clear_risk_limits: req.clear_risk_limits,
                        defer_risk_limit_commit: req.defer_risk_limit_commit,
                        max_order_submit_rate: Some(req.max_order_submit_rate),
                        max_order_modify_rate: Some(req.max_order_modify_rate),
                    };
                    let mut host = LiveNodeHost::build(&self.registry, cfg).map_err(|e| {
                        CommandError::new("testnet_execution_init_failed", e.to_string())
                    })?;
                    host.set_initial_reconcile_grace(self.initial_grace);
                    host.set_startup_deadline(req.startup_deadline);
                    // Now that `VeloIntentDatabase::open()` (owner_epoch bump) and `build()` have
                    // completed, arm the dedicated control thread's SQLite BEGIN IMMEDIATE lock so
                    // WAL reads (`load_cache`, `list_order_intents_readonly`) proceed unimpeded
                    // while startup cleanup's FIFO delete pauses past the 200ms foreground grace.
                    if let Some(arm_tx) = self.arm_barrier_tx.lock().unwrap().take() {
                        arm_tx.send(()).unwrap();
                    }
                    if let Some(locked_rx) = self.locked_rx.lock().unwrap().take() {
                        locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                        *self.barrier_started.lock().unwrap() = Some(std::time::Instant::now());
                    }
                    Ok(host)
                }

                fn startup_timeout(&self) -> Duration {
                    self.startup_timeout
                }
            }

            let (arm_barrier_tx, arm_barrier_rx) = mpsc::channel();
            let (locked_tx, locked_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let (released_tx, released_rx) = mpsc::channel();
            let barrier_started = Arc::new(std::sync::Mutex::new(None));
            let barrier_db_path = db_path.clone();
            let barrier_thread = std::thread::spawn(move || {
                if arm_barrier_rx.recv().is_err() {
                    return;
                }
                let conn = Connection::open(&barrier_db_path).unwrap();
                conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
                locked_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                conn.execute_batch("ROLLBACK;").unwrap();
                drop(conn);
                let _ = released_tx.send(());
            });

            let registry = Arc::new(VenueRegistry::with_defaults());
            let presets = default_presets();
            let factory: Box<dyn LiveHostFactory> = Box::new(SlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: format!("http://{http_addr}/info"),
                exchange_url: format!("http://{http_addr}/exchange"),
                ws_url: format!("ws://{ws_addr}/ws"),
                initial_grace: Duration::from_millis(200),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(Some(arm_barrier_tx)),
                locked_rx: std::sync::Mutex::new(Some(locked_rx)),
                barrier_started: Arc::clone(&barrier_started),
            });

            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns("slow-cleanup-ipc");
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Real IPC `connect` MUST succeed into connected WaitingForReconciliation (NOT roll back!).
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected slow-cleanup connect to succeed into degraded connected state");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection result");
            };
            assert!(conn.connected, "connect must succeed and stay live");
            assert!(
                query_info(&endpoint).await.execute_enabled,
                "daemon must stay in live execute mode (must NOT roll back to read-only)"
            );

            // 2. Real IPC `query status` responds non-blockingly with WaitingForReconciliation & pending_count == 1.
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "query status").await
            else {
                panic!("expected query status ok");
            };
            let Some(ExchangeResult::RecoveryStatus(degraded)) = result.exchange else {
                panic!("expected RecoveryStatus");
            };
            assert_eq!(degraded.state, RecoveryState::WaitingForReconciliation);
            assert_eq!(degraded.pending_count, 1);
            assert!(degraded.last_error.is_some());

            // 3. Emergency safe action (`cancel all for BTC`) succeeds immediately over IPC, and
            //    `recovery_gate` + `risk_gate` admit reduce-only actions.
            let Reply::CommandResult { .. } =
                send_ipc_cmd(&endpoint, "cancel all for BTC").await
            else {
                panic!("emergency cancel must succeed while startup cleanup is pending");
            };
            {
                let slot_guard = shared_state.borrow();
                let LiveSlotState::Ready(slot) = &*slot_guard else {
                    panic!("expected Ready live slot");
                };
                assert!(slot.ctx.recovery_gate.as_ref().unwrap().state().ready);
                assert!(!slot.ctx.opening_gate.as_ref().unwrap().state().ready);
                assert!(slot.ctx.risk_gate.startup_intent_cleanup_blocked());
                let cache = slot.ctx.cache.borrow();
                slot.ctx
                    .risk_gate
                    .admit_with_leg_count(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from("VELO-REDUCE-EMERGENCY"),
                            instrument_id: inst_id,
                            reduce_only: true,
                            notional: Some(Decimal::from(100)),
                        }],
                        1,
                    )
                    .expect("reduce-only order must be admitted during slow startup cleanup");
            }

            // 4. Explicit opening order over real IPC is rejected with `reconciliation_required`
            //    and ZERO orders are dispatched to the venue.
            let Reply::CommandError { error: open_err } =
                send_ipc_cmd(&endpoint, "limit buy 0.001 at 49000 for BTC").await
            else {
                panic!("opening order must be rejected while startup cleanup is blocked");
            };
            assert_eq!(open_err.code, "reconciliation_required", "{open_err}");
            assert_eq!(order_submit_count.load(Ordering::SeqCst), 0);

            // Confirm the barrier stayed well below SQLite's 5s busy_timeout (zero retries).
            {
                let slot_guard = shared_state.borrow();
                let LiveSlotState::Ready(slot) = &*slot_guard else {
                    panic!("expected Ready live slot");
                };
                let diag = slot.ctx.startup_intent_cleanup_diagnostics();
                assert_eq!(diag.delete_attempts, 1);
                assert_eq!(diag.delete_failures, 0);
                assert!(diag.in_flight);
            }
            let hold_elapsed = barrier_started
                .lock()
                .unwrap()
                .expect("barrier must have been armed")
                .elapsed();
            assert!(
                hold_elapsed < Duration::from_secs(3),
                "barrier hold exceeded 3s safety margin: {hold_elapsed:?}"
            );

            // 5. Release the SQLite barrier -> background continuation commits the VERY FIRST
            //    delete and promotes status to Ready with pending_count == 0 and SQLite row gone!
            release_tx.send(()).unwrap();
            released_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            barrier_thread.join().unwrap();

            timeout(Duration::from_secs(5), async {
                loop {
                    let Reply::CommandResult { result, .. } =
                        send_ipc_cmd(&endpoint, "query status").await
                    else {
                        panic!("expected query status ok");
                    };
                    if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                        && st.state == RecoveryState::Ready
                        && st.pending_count == 0
                        && st.last_error.is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("background startup cleanup did not promote status to Ready after barrier release");

            {
                let slot_guard = shared_state.borrow();
                let LiveSlotState::Ready(slot) = &*slot_guard else {
                    panic!("expected Ready live slot");
                };
                let diag = slot.ctx.startup_intent_cleanup_diagnostics();
                assert_eq!(diag.delete_attempts, 1);
                assert_eq!(diag.delete_failures, 0);
                assert!(!diag.in_flight);
                assert!(slot.ctx.opening_gate.as_ref().unwrap().state().ready);
            }

            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "query pending").await
            else {
                panic!("expected query pending ok");
            };
            let Some(ExchangeResult::PendingOrders(pending)) = result.exchange else {
                panic!("expected PendingOrders");
            };
            assert_eq!(pending.total, 0);

            let ro_conn =
                Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let raw_count: i64 = ro_conn
                .query_row(
                    "SELECT COUNT(*) FROM order_intents WHERE account_id = 'HYPERLIQUID-001'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(raw_count, 0);
            let persisted_notional: Option<String> = ro_conn
                .query_row(
                    "SELECT max_order_notional FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(persisted_notional.as_deref(), Some("1000"));
            assert_eq!(order_submit_count.load(Ordering::SeqCst), 0);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
            http_task.abort();
            ws_task.abort();
        }));
    }

    #[derive(Clone)]
    struct MockRestingVenueOrder {
        coin: String,
        side: String,
        limit_px: String,
        sz: String,
        oid: u64,
        cloid: String,
    }

    struct SlowCleanupMockVenue {
        http_url: String,
        exchange_url: String,
        ws_url: String,
        open_orders: Arc<std::sync::Mutex<Vec<MockRestingVenueOrder>>>,
        order_submit_count: Arc<AtomicUsize>,
        cancel_request_count: Arc<AtomicUsize>,
        twap_submit_count: Arc<AtomicUsize>,
        http_task: tokio::task::JoinHandle<()>,
        ws_task: tokio::task::JoinHandle<()>,
    }

    impl SlowCleanupMockVenue {
        async fn start(
            terminal_cloid: String,
            initial_open_orders: Vec<MockRestingVenueOrder>,
            position_szi: &'static str,
        ) -> Self {
            use futures_util::{SinkExt, StreamExt};
            use serde_json::{Value, json};
            use std::sync::atomic::{AtomicU64, Ordering};
            use tokio::{
                io::{AsyncReadExt, AsyncWriteExt},
                net::TcpListener,
            };
            use tokio_tungstenite::{accept_async, tungstenite::Message};

            let open_orders = Arc::new(std::sync::Mutex::new(initial_open_orders));
            let order_submit_count = Arc::new(AtomicUsize::new(0));
            let cancel_request_count = Arc::new(AtomicUsize::new(0));
            let twap_submit_count = Arc::new(AtomicUsize::new(0));
            let next_twap_id = Arc::new(AtomicU64::new(90_001));
            let ws_clients: Arc<std::sync::Mutex<Vec<tokio::sync::mpsc::UnboundedSender<String>>>> =
                Arc::new(std::sync::Mutex::new(Vec::new()));

            let open_orders_http = Arc::clone(&open_orders);
            let submits_http = Arc::clone(&order_submit_count);
            let cancels_http = Arc::clone(&cancel_request_count);
            let twaps_http = Arc::clone(&twap_submit_count);
            let next_twap_http = Arc::clone(&next_twap_id);
            let ws_clients_http = Arc::clone(&ws_clients);
            let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_addr = http_listener.local_addr().unwrap();
            let http_task = tokio::spawn(async move {
                while let Ok((mut stream, _)) = http_listener.accept().await {
                    let cloid = terminal_cloid.clone();
                    let open_orders = Arc::clone(&open_orders_http);
                    let submits = Arc::clone(&submits_http);
                    let cancels = Arc::clone(&cancels_http);
                    let twaps = Arc::clone(&twaps_http);
                    let next_twap = Arc::clone(&next_twap_http);
                    let ws_clients = Arc::clone(&ws_clients_http);
                    tokio::spawn(async move {
                        let mut buf = Vec::with_capacity(4096);
                        let mut tmp = [0u8; 2048];
                        let mut header_end = None;
                        let mut content_len = 0usize;
                        while let Ok(n) = stream.read(&mut tmp).await {
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let headers = String::from_utf8_lossy(&buf[..pos]);
                                for line in headers.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.eq_ignore_ascii_case("content-length")
                                    {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(hend) = header_end
                                && buf.len() >= hend + content_len
                            {
                                break;
                            }
                        }
                        let Some(hend) = header_end else {
                            return;
                        };
                        let req_line = String::from_utf8_lossy(&buf[..hend])
                            .lines()
                            .next()
                            .unwrap_or("")
                            .to_owned();
                        let req: Value =
                            serde_json::from_slice(&buf[hend..buf.len().min(hend + content_len)])
                                .unwrap_or(Value::Null);
                        let resp = if req_line.contains("/exchange") {
                            let action = req.get("action").cloned().unwrap_or(Value::Null);
                            let action_type =
                                action.get("type").and_then(Value::as_str).unwrap_or("");
                            match action_type {
                                "order" => {
                                    submits.fetch_add(1, Ordering::SeqCst);
                                    json!({
                                        "status": "ok",
                                        "response": { "type": "order", "data": { "statuses": [] } }
                                    })
                                }
                                "cancel" | "cancelByCloid" => {
                                    let mut orders = open_orders.lock().unwrap();
                                    let mut statuses = Vec::new();
                                    let mut updates = Vec::new();
                                    if let Some(list) = action["cancels"].as_array() {
                                        for c in list {
                                            cancels.fetch_add(1, Ordering::SeqCst);
                                            let idx = orders.iter().position(|o| {
                                                c["o"].as_u64() == Some(o.oid)
                                                    || c["cloid"].as_str() == Some(o.cloid.as_str())
                                            });
                                            if let Some(idx) = idx {
                                                let canceled = orders.remove(idx);
                                                statuses.push(json!("success"));
                                                updates.push(json!({
                                                    "order": {
                                                        "coin": canceled.coin,
                                                        "side": canceled.side,
                                                        "limitPx": canceled.limit_px,
                                                        "sz": canceled.sz,
                                                        "oid": canceled.oid,
                                                        "cloid": canceled.cloid,
                                                        "origSz": canceled.sz,
                                                        "timestamp": 1_700_000_000_000u64
                                                    },
                                                    "status": "canceled",
                                                    "statusTimestamp": 1_700_000_000_900u64
                                                }));
                                            } else {
                                                statuses
                                                    .push(json!({ "error": "order not found" }));
                                            }
                                        }
                                    }
                                    drop(orders);
                                    if !updates.is_empty() {
                                        let push = json!({
                                            "channel": "orderUpdates",
                                            "data": updates
                                        })
                                        .to_string();
                                        let mut clients = ws_clients.lock().unwrap();
                                        clients.retain(|tx| tx.send(push.clone()).is_ok());
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "cancel",
                                            "data": { "statuses": statuses }
                                        }
                                    })
                                }
                                "twapOrder" => {
                                    twaps.fetch_add(1, Ordering::SeqCst);
                                    let tid = next_twap.fetch_add(1, Ordering::SeqCst);
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "twapOrder",
                                            "data": {
                                                "status": {
                                                    "running": { "twapId": tid }
                                                }
                                            }
                                        }
                                    })
                                }
                                _ => json!({ "status": "ok", "response": { "type": "default" } }),
                            }
                        } else {
                            let req_type = req.get("type").and_then(Value::as_str).unwrap_or("");
                            match req_type {
                                "allPerpMetas" => json!([{
                                    "universe": [
                                        { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                                    ]
                                }]),
                                "perpDexs" => json!([null]),
                                "meta" => json!({
                                    "universe": [
                                        { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                                    ]
                                }),
                                "spotMeta" => json!({
                                    "tokens": [{
                                        "name": "USDC",
                                        "szDecimals": 8,
                                        "weiDecimals": 8,
                                        "index": 0,
                                        "tokenId": "0x00000000000000000000000000000000",
                                        "isCanonical": true
                                    }],
                                    "universe": []
                                }),
                                "metaAndAssetCtxs" => json!([
                                    {
                                        "universe": [
                                            { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                                        ]
                                    },
                                    [{
                                        "funding": "0.0001",
                                        "openInterest": "1000.0",
                                        "prevDayPx": "50000.0",
                                        "dayNtlVlm": "10000000.0",
                                        "premium": "0.0001",
                                        "oraclePx": "50000.0",
                                        "markPx": "50000.0",
                                        "midPx": "50000.0",
                                        "impactPxs": ["49999.0", "50001.0"]
                                    }]
                                ]),
                                "l2Book" => json!({
                                    "coin": "BTC",
                                    "time": std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap()
                                        .as_millis() as u64,
                                    "levels": [
                                        [{ "px": "49999.0", "sz": "2.0", "n": 1 }],
                                        [{ "px": "50001.0", "sz": "2.0", "n": 1 }]
                                    ]
                                }),
                                "clearinghouseState" => {
                                    let asset_positions = if position_szi == "0.0" {
                                        json!([])
                                    } else {
                                        json!([{
                                            "type": "oneWay",
                                            "position": {
                                                "coin": "BTC",
                                                "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                                "entryPx": "50000.0",
                                                "leverage": { "type": "cross", "value": 10 },
                                                "liquidationPx": "25000.0",
                                                "marginUsed": "500.0",
                                                "maxLeverage": 50,
                                                "positionValue": "1128.5",
                                                "returnOnEquity": "0.0",
                                                "szi": position_szi,
                                                "unrealizedPnl": "0.0"
                                            }
                                        }])
                                    };
                                    json!({
                                        "assetPositions": asset_positions,
                                        "crossMaintenanceMarginUsed": "0.0",
                                        "crossMarginSummary": {
                                            "accountValue": "100000.0",
                                            "totalMarginUsed": "0.0",
                                            "totalNtlPos": "0.0",
                                            "totalRawUsd": "100000.0"
                                        },
                                        "marginSummary": {
                                            "accountValue": "100000.0",
                                            "totalMarginUsed": "0.0",
                                            "totalNtlPos": "0.0",
                                            "totalRawUsd": "100000.0"
                                        },
                                        "time": 1_700_000_000_000u64,
                                        "withdrawable": "100000.0"
                                    })
                                }
                                "frontendOpenOrders" | "openOrders" => {
                                    let orders = open_orders.lock().unwrap();
                                    let rows: Vec<Value> = orders
                                        .iter()
                                        .map(|o| {
                                            json!({
                                                "coin": o.coin,
                                                "side": o.side,
                                                "limitPx": o.limit_px,
                                                "sz": o.sz,
                                                "oid": o.oid,
                                                "timestamp": 1_700_000_000_200u64,
                                                "origSz": o.sz,
                                                "cloid": o.cloid,
                                                "orderType": "Limit",
                                                "tif": "Gtc",
                                                "reduceOnly": false,
                                                "isTrigger": false,
                                                "isPositionTpsl": false,
                                                "triggerPx": "0.0",
                                                "triggerCondition": "N/A",
                                                "children": []
                                            })
                                        })
                                        .collect();
                                    Value::Array(rows)
                                }
                                "historicalOrders" => json!([{
                                    "order": {
                                        "coin": "BTC",
                                        "side": "A",
                                        "limitPx": "49900.0",
                                        "sz": "0.00257",
                                        "oid": 70001u64,
                                        "timestamp": 1_700_000_000_500u64,
                                        "origSz": "0.01000",
                                        "cloid": cloid,
                                        "orderType": "Limit",
                                        "tif": "Ioc",
                                        "reduceOnly": true,
                                        "isTrigger": false,
                                        "isPositionTpsl": false,
                                        "triggerPx": "0.0",
                                        "triggerCondition": "N/A",
                                        "children": []
                                    },
                                    "status": "filled",
                                    "statusTimestamp": 1_700_000_000_600u64
                                }]),
                                "userFills" => json!([{
                                    "coin": "BTC",
                                    "px": "50000.0",
                                    "sz": "0.00743",
                                    "side": "A",
                                    "time": 1_700_000_000_550u64,
                                    "startPosition": "0.03000",
                                    "dir": "Close Long",
                                    "closedPnl": "0.0",
                                    "hash": "0xabc70001",
                                    "oid": 70001u64,
                                    "crossed": true,
                                    "fee": "0.18575",
                                    "tid": 97001u64,
                                    "feeToken": "USDC",
                                    "cloid": cloid
                                }]),
                                "spotClearinghouseState" => json!({ "balances": [] }),
                                "userAbstraction" => json!("disabled"),
                                "userFillsByTime" | "userFunding" | "twapHistory" => json!([]),
                                "orderStatus" => json!({ "status": "unknownOid" }),
                                _ => json!({}),
                            }
                        };
                        let body = serde_json::to_vec(&resp).unwrap();
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                        let _ = stream.shutdown().await;
                    });
                }
            });

            let open_orders_ws = Arc::clone(&open_orders);
            let submits_ws = Arc::clone(&order_submit_count);
            let cancels_ws = Arc::clone(&cancel_request_count);
            let twaps_ws = Arc::clone(&twap_submit_count);
            let next_twap_ws = Arc::clone(&next_twap_id);
            let ws_clients_ws = Arc::clone(&ws_clients);
            let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_addr = ws_listener.local_addr().unwrap();
            let ws_task = tokio::spawn(async move {
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let open_orders = Arc::clone(&open_orders_ws);
                    let submits = Arc::clone(&submits_ws);
                    let cancels = Arc::clone(&cancels_ws);
                    let twaps = Arc::clone(&twaps_ws);
                    let next_twap = Arc::clone(&next_twap_ws);
                    let ws_clients = Arc::clone(&ws_clients_ws);
                    tokio::spawn(async move {
                        let Ok(ws) = accept_async(stream).await else {
                            return;
                        };
                        let (mut sink, mut stream) = ws.split();
                        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
                        ws_clients.lock().unwrap().push(tx.clone());
                        let writer = tokio::spawn(async move {
                            while let Some(text) = rx.recv().await {
                                if sink.send(Message::Text(text.into())).await.is_err() {
                                    break;
                                }
                            }
                        });
                        while let Some(Ok(msg)) = stream.next().await {
                            let Message::Text(text) = msg else {
                                continue;
                            };
                            let Ok(val) = serde_json::from_str::<Value>(&text) else {
                                continue;
                            };
                            match val.get("method").and_then(Value::as_str).unwrap_or("") {
                                "ping" => {
                                    let _ = tx.send(json!({"channel": "pong"}).to_string());
                                }
                                "subscribe" => {
                                    let sub =
                                        val.get("subscription").cloned().unwrap_or(Value::Null);
                                    let ack = json!({
                                        "channel": "subscriptionResponse",
                                        "data": { "method": "subscribe", "subscription": sub }
                                    });
                                    let _ = tx.send(ack.to_string());
                                }
                                "post" => {
                                    let req_id = val["id"].as_u64().unwrap_or(1);
                                    let action = val
                                        .pointer("/request/payload/action")
                                        .cloned()
                                        .unwrap_or(Value::Null);
                                    let action_type =
                                        action.get("type").and_then(Value::as_str).unwrap_or("");
                                    let mut ws_pushes: Vec<Value> = Vec::new();
                                    let response_payload = match action_type {
                                        "order" => {
                                            submits.fetch_add(1, Ordering::SeqCst);
                                            json!({
                                                "status": "ok",
                                                "response": { "type": "order", "data": { "statuses": [] } }
                                            })
                                        }
                                        "cancel" | "cancelByCloid" => {
                                            let mut orders = open_orders.lock().unwrap();
                                            let mut statuses = Vec::new();
                                            let mut updates = Vec::new();
                                            if let Some(list) = action["cancels"].as_array() {
                                                for c in list {
                                                    cancels.fetch_add(1, Ordering::SeqCst);
                                                    let idx = orders.iter().position(|o| {
                                                        c["o"].as_u64() == Some(o.oid)
                                                            || c["cloid"].as_str()
                                                                == Some(o.cloid.as_str())
                                                    });
                                                    if let Some(idx) = idx {
                                                        let canceled = orders.remove(idx);
                                                        statuses.push(json!("success"));
                                                        updates.push(json!({
                                                            "order": {
                                                                "coin": canceled.coin,
                                                                "side": canceled.side,
                                                                "limitPx": canceled.limit_px,
                                                                "sz": canceled.sz,
                                                                "oid": canceled.oid,
                                                                "cloid": canceled.cloid,
                                                                "origSz": canceled.sz,
                                                                "timestamp": 1_700_000_000_000u64
                                                            },
                                                            "status": "canceled",
                                                            "statusTimestamp": 1_700_000_000_900u64
                                                        }));
                                                    } else {
                                                        statuses.push(
                                                            json!({ "error": "order not found" }),
                                                        );
                                                    }
                                                }
                                            }
                                            if !updates.is_empty() {
                                                ws_pushes.push(json!({
                                                    "channel": "orderUpdates",
                                                    "data": updates
                                                }));
                                            }
                                            json!({
                                                "status": "ok",
                                                "response": {
                                                    "type": "cancel",
                                                    "data": { "statuses": statuses }
                                                }
                                            })
                                        }
                                        "twapOrder" => {
                                            twaps.fetch_add(1, Ordering::SeqCst);
                                            let tid = next_twap.fetch_add(1, Ordering::SeqCst);
                                            json!({
                                                "status": "ok",
                                                "response": {
                                                    "type": "twapOrder",
                                                    "data": {
                                                        "status": {
                                                            "running": { "twapId": tid }
                                                        }
                                                    }
                                                }
                                            })
                                        }
                                        _ => json!({
                                            "status": "ok",
                                            "response": { "type": "default" }
                                        }),
                                    };
                                    let post_resp = json!({
                                        "channel": "post",
                                        "data": {
                                            "id": req_id,
                                            "response": {
                                                "type": "action",
                                                "payload": response_payload
                                            }
                                        }
                                    });
                                    let _ = tx.send(post_resp.to_string());
                                    for push in ws_pushes {
                                        let s = push.to_string();
                                        let mut clients = ws_clients.lock().unwrap();
                                        clients.retain(|c| c.send(s.clone()).is_ok());
                                    }
                                }
                                _ => {}
                            }
                        }
                        writer.abort();
                    });
                }
            });

            Self {
                http_url: format!("http://{http_addr}/info"),
                exchange_url: format!("http://{http_addr}/exchange"),
                ws_url: format!("ws://{ws_addr}/ws"),
                open_orders,
                order_submit_count,
                cancel_request_count,
                twap_submit_count,
                http_task,
                ws_task,
            }
        }

        fn abort(&self) {
            self.http_task.abort();
            self.ws_task.abort();
        }
    }

    struct SqliteWriteLockBarrier {
        arm_tx: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
        locked_rx: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        release_tx: Option<std::sync::mpsc::Sender<()>>,
        released_rx: Option<std::sync::mpsc::Receiver<()>>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl SqliteWriteLockBarrier {
        fn spawn(db_path: PathBuf) -> Self {
            use rusqlite::Connection;
            use std::sync::mpsc;

            let (arm_tx, arm_rx) = mpsc::channel();
            let (locked_tx, locked_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let (released_tx, released_rx) = mpsc::channel();
            let thread = std::thread::spawn(move || {
                if arm_rx.recv().is_err() {
                    return;
                }
                let conn = Connection::open(&db_path).unwrap();
                conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
                locked_tx.send(()).unwrap();
                let _ = release_rx.recv();
                let _ = conn.execute_batch("ROLLBACK;");
                drop(conn);
                let _ = released_tx.send(());
            });
            Self {
                arm_tx: std::sync::Mutex::new(Some(arm_tx)),
                locked_rx: std::sync::Mutex::new(Some(locked_rx)),
                release_tx: Some(release_tx),
                released_rx: Some(released_rx),
                thread: Some(thread),
            }
        }

        fn release(&mut self) {
            if let Some(tx) = self.release_tx.take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.released_rx.take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
            if let Some(handle) = self.thread.take() {
                let _ = handle.join();
            }
        }
    }

    impl Drop for SqliteWriteLockBarrier {
        fn drop(&mut self) {
            self.release();
        }
    }

    struct ConfigurableSlowCleanupFactory {
        registry: Arc<VenueRegistry>,
        db_path: PathBuf,
        http_url: String,
        exchange_url: String,
        ws_url: String,
        initial_grace: Duration,
        startup_timeout: Duration,
        arm_barrier_tx: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
        locked_rx: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl LiveHostFactory for ConfigurableSlowCleanupFactory {
        fn load_credentials(
            &self,
            _environment: Environment,
        ) -> Result<VenueCredentials, CommandError> {
            Ok(VenueCredentials {
                api_key: None,
                api_secret: "0x0000000000000000000000000000000000000000000000000000000000000001"
                    .to_owned(),
                account_address: Some("0x0000000000000000000000000000000000000001".to_owned()),
                vault_address: None,
            })
        }

        fn open_intent_db(
            &self,
            _environment: Environment,
        ) -> Result<Option<VeloIntentDatabase>, CommandError> {
            VeloIntentDatabase::open(
                &self.db_path,
                Environment::Testnet,
                AccountId::from("HYPERLIQUID-001"),
            )
            .map(Some)
            .map_err(|e| CommandError::new("db_error", e.to_string()))
        }

        fn build_host(&self, req: LiveHostBuildRequest) -> Result<LiveNodeHost, CommandError> {
            use nautilus_model::identifiers::{AccountId, TraderId, Venue};
            use velo_venues::{VenueEnvironment, VenueLiveOptions};
            use velod::live_host::{LiveNodeHost, LiveNodeHostConfig};

            let trader_id = TraderId::from("TRADER-SLOW-CLEANUP");
            let venue = Venue::from("HYPERLIQUID");
            let account_id = AccountId::from("HYPERLIQUID-001");
            if !req.connect_execution {
                return LiveNodeHost::build_offline_live_for_test(
                    &self.registry,
                    trader_id,
                    venue,
                    account_id,
                    false,
                    None,
                    None,
                    None,
                    None,
                    false,
                    false,
                    Some(&req.max_order_submit_rate),
                    Some(&req.max_order_modify_rate),
                )
                .map_err(|e| CommandError::new("readonly_build_failed", e.to_string()));
            }
            let cfg = LiveNodeHostConfig {
                trader_id,
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                credentials: req.credentials,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    ws_action_limit: req.ws_action_inflight,
                    book_feed: req.book_feed,
                    base_url_http: Some(self.http_url.clone()),
                    base_url_exchange: Some(self.exchange_url.clone()),
                    base_url_ws: Some(self.ws_url.clone()),
                    auto_open_recovery_on_connect: false,
                    ..VenueLiveOptions::default()
                },
                intent_db_path: None,
                preopened_intent_db: req.preopened_intent_db,
                max_order_notional: req.max_order_notional,
                max_market_exposure: req.max_market_exposure,
                max_account_exposure: req.max_account_exposure,
                max_adverse_price_bps: req.max_adverse_price_bps,
                max_spread_bps: req.max_spread_bps,
                clear_risk_limits: req.clear_risk_limits,
                defer_risk_limit_commit: req.defer_risk_limit_commit,
                max_order_submit_rate: Some(req.max_order_submit_rate),
                max_order_modify_rate: Some(req.max_order_modify_rate),
            };
            let mut host = LiveNodeHost::build(&self.registry, cfg)
                .map_err(|e| CommandError::new("testnet_execution_init_failed", e.to_string()))?;
            host.set_initial_reconcile_grace(self.initial_grace);
            host.set_startup_deadline(req.startup_deadline);
            if let Some(arm_tx) = self.arm_barrier_tx.lock().unwrap().take() {
                arm_tx.send(()).unwrap();
            }
            if let Some(locked_rx) = self.locked_rx.lock().unwrap().take() {
                locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            Ok(host)
        }

        fn startup_timeout(&self) -> Duration {
            self.startup_timeout
        }
    }

    fn seed_terminal_ioc_intent(db: &VeloIntentDatabase, cid_str: &str) -> String {
        use nautilus_common::cache::database::CacheDatabaseAdapter;
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            identifiers::{ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId, Venue},
            orders::{LimitOrder, OrderAny},
            types::{Price, Quantity},
        };
        use velod::intent_db::deterministic_cloid_hex;

        let cid = ClientOrderId::from(cid_str);
        let inst_id = InstrumentId::new(Symbol::from("BTC-USD-PERP"), Venue::from("HYPERLIQUID"));
        let order = OrderAny::Limit(LimitOrder::new(
            TraderId::from("TRADER-SLOW-CLEANUP"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            cid,
            OrderSide::Sell,
            Quantity::from("0.01000"),
            Price::from("49900.0"),
            TimeInForce::Ioc,
            None,
            false,
            true,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
        ));
        db.add_order(&order, None).unwrap();
        db.flush_writes().unwrap();
        deterministic_cloid_hex(cid)
    }

    /// Fix 1 loopback/IPC regression test: when degraded startup cleanup defers committing
    /// startup risk presets and an operator runs real IPC `halt` concurrently while the SQLite
    /// write lock is held, BOTH `paused == true` AND the newly applied risk limits are preserved
    /// in SQLite right after `halt` AND after a full daemon restart.
    #[test]
    fn degraded_connect_halt_and_deferred_risk_preset_preserve_both_across_restart() {
        use nautilus_model::identifiers::AccountId;
        use rusqlite::{Connection, OpenFlags};
        use velo_command::protocol::RecoveryState;
        use velod::intent_db::VeloIntentDatabase;

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("halt_vs_deferred_preset.sqlite3");
            let account_id = AccountId::from("HYPERLIQUID-001");

            let cloid = {
                let db =
                    VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
                seed_terminal_ioc_intent(&db, "VELO-IPC-HALT-RACE-1")
            };

            let venue = SlowCleanupMockVenue::start(cloid, Vec::new(), "0.02257").await;
            let mut barrier = SqliteWriteLockBarrier::spawn(db_path.clone());
            let registry = Arc::new(VenueRegistry::with_defaults());
            let mut presets = default_presets();
            presets.max_order_notional = Some(Decimal::from(1250));
            presets.max_market_exposure = Some(Decimal::from(6500));

            let factory: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: venue.http_url.clone(),
                exchange_url: venue.exchange_url.clone(),
                ws_url: venue.ws_url.clone(),
                initial_grace: Duration::from_millis(200),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(barrier.arm_tx.lock().unwrap().take()),
                locked_rx: std::sync::Mutex::new(barrier.locked_rx.lock().unwrap().take()),
            });

            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns("halt-vs-deferred-preset-1");
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Degraded IPC `connect` succeeds while SQLite write lock blocks cleanup + preset commit.
            let Reply::CommandResult { result, .. } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected degraded connect ok");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected);

            // 2. Send real IPC `halt` concurrently while deferred startup risk preset commit is queued
            //    behind the locked SQLite write; verify control-plane IPC remains responsive.
            let halt_endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let halt_task =
                tokio::task::spawn_local(async move { send_ipc_cmd(&halt_endpoint, "halt").await });
            tokio::time::sleep(Duration::from_millis(80)).await;
            let Reply::CommandResult { result: st_res, .. } =
                send_ipc_cmd(&endpoint, "query status").await
            else {
                panic!("query status must remain responsive while halt awaits DB lock");
            };
            let Some(ExchangeResult::RecoveryStatus(st)) = st_res.exchange else {
                panic!("expected RecoveryStatus");
            };
            assert_eq!(st.state, RecoveryState::WaitingForReconciliation);

            // 3. Release SQLite write lock -> both `halt` and deferred preset commit complete!
            barrier.release();

            let Reply::CommandResult {
                result: halt_res, ..
            } = timeout(Duration::from_secs(5), halt_task)
                .await
                .unwrap()
                .unwrap()
            else {
                panic!("expected halt ok");
            };
            let Some(ExchangeResult::RiskStatus(halt_risk)) = halt_res.exchange else {
                panic!("expected RiskStatus from halt");
            };
            assert!(halt_risk.paused);

            timeout(Duration::from_secs(5), async {
                loop {
                    let Reply::CommandResult { result, .. } =
                        send_ipc_cmd(&endpoint, "query status").await
                    else {
                        panic!("expected query status ok");
                    };
                    if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                        && st.state == RecoveryState::Ready
                        && st.pending_count == 0
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("cleanup + deferred risk preset did not finish");

            // 4. Verify BOTH `paused == true` AND applied risk limits directly in SQLite right now!
            {
                let ro_conn =
                    Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                        .unwrap();
                let (notional, exposure, paused_col): (Option<String>, Option<String>, i64) =
                    ro_conn
                        .query_row(
                            "SELECT max_order_notional, max_market_exposure, paused
                             FROM account_risk_settings
                             WHERE account_id = 'HYPERLIQUID-001'",
                            [],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                        )
                        .unwrap();
                assert_eq!(
                    paused_col, 1,
                    "deferred risk preset MUST NOT clobber paused=true"
                );
                assert_eq!(notional.as_deref(), Some("1250"));
                assert_eq!(exposure.as_deref(), Some("6500"));
            }

            // Shut down first daemon completely.
            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();

            // 5. Full daemon restart with NO startup risk presets -> connect + query risk MUST load
            //    BOTH `paused == true` AND `(1250, 6500)` from SQLite!
            let mut restart_presets = default_presets();
            restart_presets.max_order_notional = None;
            restart_presets.max_market_exposure = None;
            let factory2: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: venue.http_url.clone(),
                exchange_url: venue.exchange_url.clone(),
                ws_url: venue.ws_url.clone(),
                initial_grace: Duration::from_secs(2),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(None),
                locked_rx: std::sync::Mutex::new(None),
            });
            let (exit_tx2, exit_rx2) = tokio::sync::mpsc::unbounded_channel();
            let ro_host2 = factory2
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: restart_presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: restart_presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: restart_presets.max_order_modify_rate.clone(),
                    book_feed: restart_presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx2, mut ro_hosted2) = ro_host2.spawn_hosted(Some(exit_tx2.clone()));
            ro_hosted2
                .wait_until_ready(&ro_ctx2, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted2.arm_unexpected_exit();

            let shared_state2 = new_shared_live_state(ro_ctx2, false, None);
            let hot_swap2 = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                restart_presets.clone(),
                factory2,
                Rc::clone(&shared_state2),
                ro_hosted2,
                Some(exit_tx2),
            ));
            let ns2 = next_ns("halt-vs-deferred-preset-2");
            let endpoint2 = Endpoint::with_namespace(Environment::Testnet, &ns2).unwrap();
            let mut listener2 = LocalListener::bind(&endpoint2).unwrap();
            let reporter2 = Reporter::start().unwrap();
            let reports2 = reporter2.sender();
            let daemon_info2 = initial_daemon_info(Environment::Testnet, &restart_presets);
            let server2 = tokio::task::spawn_local({
                let shared_state2 = Rc::clone(&shared_state2);
                let hot_swap2 = Rc::clone(&hot_swap2);
                let backend2 = LocalBackend::Live {
                    state: Rc::clone(&shared_state2),
                    hot_swap: Some(Rc::clone(&hot_swap2)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener2,
                        Environment::Testnet,
                        std::future::pending(),
                        backend2,
                        reports2,
                        daemon_info2,
                        Some(exit_rx2),
                    )
                    .await
                }
            });

            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint2, "connect").await else {
                panic!("restart connect failed");
            };
            let Reply::CommandResult {
                result: risk_res, ..
            } = send_ipc_cmd(&endpoint2, "query risk").await
            else {
                panic!("restart query risk failed");
            };
            let Some(ExchangeResult::RiskStatus(restarted_risk)) = risk_res.exchange else {
                panic!("expected RiskStatus");
            };
            assert!(
                restarted_risk.paused,
                "paused=true MUST survive full daemon restart"
            );
            assert_eq!(restarted_risk.max_order_notional, Some(Decimal::from(1250)));
            assert_eq!(
                restarted_risk.max_market_exposure,
                Some(Decimal::from(6500))
            );

            send_shutdown(&endpoint2).await;
            timeout(Duration::from_secs(5), server2)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap2.shutdown_active_host().await.unwrap();
            venue.abort();
        }));
    }

    /// Fix 2 regression test 1: with BOTH an existing in-flight `nuke` task AND an active smart
    /// order parent persisted during a slow startup delete, real IPC `connect` completes into
    /// degraded `WaitingForReconciliation` and control-plane IPC (`query status` / `query recovery`
    /// / `query risk` / `query pending`) stays 100% responsive while the SQLite lock is held.
    #[test]
    fn degraded_connect_with_inflight_nuke_and_active_smart_parent_keeps_ipc_responsive() {
        use nautilus_model::{enums::OrderSide, identifiers::AccountId};
        use rusqlite::{Connection, OpenFlags};
        use smart_orders::{SmartOrderKind, SmartOrderParams, SmartOrderParent, SmartOrderStatus};
        use velo_command::protocol::{NukeReport, NukeScope, NukeTaskState, RecoveryState};
        use velod::intent_db::{PersistedNukeTask, VeloIntentDatabase, parent_to_persisted};

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("inflight_nuke_smart_slow_cleanup.sqlite3");
            let account_id = AccountId::from("HYPERLIQUID-001");

            let cloid = {
                let db =
                    VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
                let cloid = seed_terminal_ioc_intent(&db, "VELO-IPC-NUKE-SLOW-1");
                let owner_epoch = db.owner_epoch();
                let nuke_report = NukeReport {
                    task_id: "nuke-inflight-slow-1".into(),
                    account_id: account_id.to_string(),
                    state: NukeTaskState::Canceling,
                    force_close_all: false,
                    latched: true,
                    owner_epoch,
                    created_at_ms: 1_700_000_000_000,
                    updated_at_ms: 1_700_000_000_100,
                    verified_at_ms: None,
                    scope: NukeScope::All,
                    instrument_scope: None,
                    attributed_instruments: vec![],
                    attributed_positions: std::collections::BTreeMap::new(),
                    frozen_participants: vec![],
                    canceled_orders: vec![],
                    reconciled_fills: vec![],
                    close_attempts: vec![],
                    external_orders_untouched: vec![],
                    residual_positions: vec![],
                    pending_intents: vec![],
                    failure_reasons: vec![],
                };
                db.upsert_nuke_task(&PersistedNukeTask {
                    task_id: nuke_report.task_id.clone(),
                    account_id: account_id.to_string(),
                    state: NukeTaskState::Canceling,
                    force_close_all: false,
                    created_at_ms: nuke_report.created_at_ms,
                    updated_at_ms: nuke_report.updated_at_ms,
                    report_json: Some(serde_json::to_string(&nuke_report).unwrap()),
                })
                .unwrap();
                let smart_parent = SmartOrderParent::new_chase(
                    SmartOrderParams {
                        parent_id: "ALGO-INFLIGHT-SLOW-1".into(),
                        account_id: account_id.to_string(),
                        instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
                        side: OrderSide::Buy,
                        reduce_only: false,
                        total_qty: Decimal::from_str_exact("0.01").unwrap(),
                        size_increment: Decimal::from_str_exact("0.00001").unwrap(),
                        price_increment: Decimal::from_str_exact("0.1").unwrap(),
                        price_bound: None,
                        deadline_ms: None,
                        owner_epoch,
                        run_epoch: 0,
                        seed: 1,
                        now_ms: 1_700_000_000_000,
                    },
                    1,
                )
                .unwrap();
                assert_eq!(smart_parent.kind, SmartOrderKind::Chase);
                assert_eq!(smart_parent.status, SmartOrderStatus::Active);
                db.upsert_smart_order_parent(&parent_to_persisted(&smart_parent).unwrap())
                    .unwrap();
                cloid
            };

            let venue = SlowCleanupMockVenue::start(cloid, Vec::new(), "0.0").await;
            let mut barrier = SqliteWriteLockBarrier::spawn(db_path.clone());
            let registry = Arc::new(VenueRegistry::with_defaults());
            let presets = default_presets();

            let factory: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: venue.http_url.clone(),
                exchange_url: venue.exchange_url.clone(),
                ws_url: venue.ws_url.clone(),
                initial_grace: Duration::from_millis(200),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(barrier.arm_tx.lock().unwrap().take()),
                locked_rx: std::sync::Mutex::new(barrier.locked_rx.lock().unwrap().take()),
            });

            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns("inflight-nuke-slow-cleanup");
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Real IPC `connect` MUST succeed promptly while SQLite lock is held (must NOT
            //    starve on `LocalSet` behind in-flight nuke's `set_paused(true)` or smart parent!).
            let Reply::CommandResult { result, .. } =
                timeout(Duration::from_secs(4), send_ipc_cmd(&endpoint, "connect"))
                    .await
                    .expect("connect must not block LocalSet behind in-flight nuke + SQLite lock")
            else {
                panic!("expected connect ok into degraded state");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = result.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected);

            // 2. Control-plane IPC (`query status`, `query recovery`, `query risk`, `query pending`)
            //    MUST all respond immediately while SQLite write lock is held.
            let Reply::CommandResult { result: st_res, .. } = timeout(
                Duration::from_secs(2),
                send_ipc_cmd(&endpoint, "query status"),
            )
            .await
            .expect("query status must stay responsive") else {
                panic!("expected query status ok");
            };
            let Some(ExchangeResult::RecoveryStatus(st)) = st_res.exchange else {
                panic!("expected RecoveryStatus");
            };
            assert_eq!(st.state, RecoveryState::WaitingForReconciliation);
            assert!(
                st.nuke_task
                    .as_ref()
                    .is_some_and(|n| n.state.is_in_progress()),
                "expected active nuke task status while locked, got {:?}",
                st.nuke_task
            );

            let Reply::CommandResult { .. } = timeout(
                Duration::from_secs(2),
                send_ipc_cmd(&endpoint, "query recovery"),
            )
            .await
            .expect("query recovery must stay responsive") else {
                panic!("expected query recovery ok");
            };
            let Reply::CommandResult { .. } = timeout(
                Duration::from_secs(2),
                send_ipc_cmd(&endpoint, "query risk"),
            )
            .await
            .expect("query risk must stay responsive") else {
                panic!("expected query risk ok");
            };
            let Reply::CommandResult { .. } = timeout(
                Duration::from_secs(2),
                send_ipc_cmd(&endpoint, "query pending"),
            )
            .await
            .expect("query pending must stay responsive") else {
                panic!("expected query pending ok");
            };

            // 3. Release SQLite lock -> both startup cleanup and resumed in-flight nuke finish!
            barrier.release();

            timeout(Duration::from_secs(5), async {
                loop {
                    let Reply::CommandResult { result, .. } =
                        send_ipc_cmd(&endpoint, "query status").await
                    else {
                        panic!("expected query status ok");
                    };
                    if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                        && st.state == RecoveryState::Ready
                        && st.pending_count == 0
                        && st
                            .nuke_task
                            .as_ref()
                            .is_some_and(|n| n.state == NukeTaskState::CompletedLatched)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("expected startup cleanup and resumed nuke to complete cleanly");

            let ro_conn =
                Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let raw_intents: i64 = ro_conn
                .query_row(
                    "SELECT COUNT(*) FROM order_intents WHERE account_id = 'HYPERLIQUID-001'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(raw_intents, 0);
            let paused_col: i64 = ro_conn
                .query_row(
                    "SELECT paused FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(paused_col, 1);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
            venue.abort();
        }));
    }

    /// Fix 2 regression test 2: with a real resting open order on the mock venue while the
    /// SQLite write lock is held during slow startup cleanup, real IPC `cancel all for BTC`
    /// actually cancels the resting order on the venue and clears it from both venue and Cache.
    #[test]
    fn degraded_connect_cancel_all_actually_cancels_resting_venue_order_while_db_locked() {
        use nautilus_common::cache::database::CacheDatabaseAdapter;
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            identifiers::{
                AccountId, ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId, Venue,
            },
            orders::{LimitOrder, OrderAny},
            types::{Price, Quantity},
        };
        use std::sync::atomic::Ordering;
        use velo_command::protocol::RecoveryState;
        use velod::intent_db::{VeloIntentDatabase, deterministic_cloid_hex};

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("nonempty_cancel_slow_cleanup.sqlite3");
            let account_id = AccountId::from("HYPERLIQUID-001");
            let inst_id =
                InstrumentId::new(Symbol::from("BTC-USD-PERP"), Venue::from("HYPERLIQUID"));

            let resting_cid = ClientOrderId::from("VELO-RESTING-OPEN-1");
            let resting_cloid = deterministic_cloid_hex(resting_cid);
            let terminal_cloid = {
                let db =
                    VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
                let terminal_cloid = seed_terminal_ioc_intent(&db, "VELO-IPC-CANCEL-SLOW-TERM-1");
                let resting_order = OrderAny::Limit(LimitOrder::new(
                    TraderId::from("TRADER-SLOW-CLEANUP"),
                    StrategyId::from("VELO-MANUAL-001"),
                    inst_id,
                    resting_cid,
                    OrderSide::Buy,
                    Quantity::from("0.00200"),
                    Price::from("45000.0"),
                    TimeInForce::Gtc,
                    None,
                    false,
                    false,
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_000_200_000_000u64),
                ));
                db.add_order(&resting_order, None).unwrap();
                db.flush_writes().unwrap();
                terminal_cloid
            };

            let venue = SlowCleanupMockVenue::start(
                terminal_cloid,
                vec![MockRestingVenueOrder {
                    coin: "BTC".into(),
                    side: "B".into(),
                    limit_px: "45000.0".into(),
                    sz: "0.00200".into(),
                    oid: 888_001,
                    cloid: resting_cloid,
                }],
                "0.02257",
            )
            .await;
            let mut barrier = SqliteWriteLockBarrier::spawn(db_path.clone());
            let registry = Arc::new(VenueRegistry::with_defaults());
            let presets = default_presets();

            let factory: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: venue.http_url.clone(),
                exchange_url: venue.exchange_url.clone(),
                ws_url: venue.ws_url.clone(),
                initial_grace: Duration::from_millis(200),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(barrier.arm_tx.lock().unwrap().take()),
                locked_rx: std::sync::Mutex::new(barrier.locked_rx.lock().unwrap().take()),
            });

            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns("nonempty-cancel-slow-cleanup");
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Degraded `connect` succeeds while SQLite write lock is held.
            let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "connect").await else {
                panic!("expected degraded connect ok");
            };
            let Reply::CommandResult {
                result: orders_before,
                ..
            } = send_ipc_cmd(&endpoint, "query orders for BTC").await
            else {
                panic!("expected query orders ok");
            };
            let Some(ExchangeResult::Orders(open_before)) = orders_before.exchange else {
                panic!("expected Orders");
            };
            assert_eq!(
                open_before.len(),
                1,
                "expected 1 resting open order reconciled before cancel"
            );

            // 2. While SQLite write lock is STILL held, real IPC `cancel all for BTC` MUST reach
            //    the venue, cancel the resting order, and clear it from both venue and Cache!
            let Reply::CommandResult {
                result: cancel_res, ..
            } = send_ipc_cmd(&endpoint, "cancel all for BTC").await
            else {
                panic!("expected cancel all ok while SQLite lock is held");
            };
            let Some(ExchangeResult::CancelBatch(batch)) = cancel_res.exchange else {
                panic!("expected CancelBatch");
            };
            assert_eq!(
                batch.canceled, 1,
                "expected 1 resting order canceled: {batch:?}"
            );
            assert_eq!(batch.rejected, 0);
            assert_eq!(batch.unknown, 0);
            assert_eq!(
                venue.cancel_request_count.load(Ordering::SeqCst),
                1,
                "mock venue MUST receive real cancel request"
            );
            assert!(
                venue.open_orders.lock().unwrap().is_empty(),
                "mock venue open orders MUST be cleared"
            );

            let Reply::CommandResult {
                result: orders_after,
                ..
            } = send_ipc_cmd(&endpoint, "query orders for BTC").await
            else {
                panic!("expected query orders ok");
            };
            let Some(ExchangeResult::Orders(open_after)) = orders_after.exchange else {
                panic!("expected Orders");
            };
            assert!(open_after.is_empty(), "Cache open orders MUST be cleared");

            // 3. Release SQLite write lock -> startup cleanup finishes and promotes to Ready.
            barrier.release();
            timeout(Duration::from_secs(5), async {
                loop {
                    let Reply::CommandResult { result, .. } =
                        send_ipc_cmd(&endpoint, "query status").await
                    else {
                        panic!("expected query status ok");
                    };
                    if let Some(ExchangeResult::RecoveryStatus(st)) = result.exchange
                        && st.state == RecoveryState::Ready
                        && st.pending_count == 0
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("expected Ready after barrier release");

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
            venue.abort();
        }));
    }

    /// Fix 2 regression test 3: submitting a real reduce-only native TWAP (`record_native_attempt`)
    /// while the SQLite write lock is held keeps control-plane IPC responsive, emits 0 venue
    /// submits while locked (strict persist-before-send), submits to the venue ONLY AFTER DB
    /// commit succeeds once the lock is released, and returns an explicit `journal_error` with 0
    /// venue submits when DB commit fails.
    #[test]
    fn degraded_connect_reduce_only_native_twap_preserves_persist_before_send_and_ipc_responsiveness()
     {
        use nautilus_model::identifiers::AccountId;
        use rusqlite::{Connection, OpenFlags};
        use std::sync::atomic::Ordering;
        use velo_command::protocol::RecoveryState;
        use velod::intent_db::VeloIntentDatabase;

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();

        rt.block_on(
            local.run_until(async {
                let dir = tempfile::tempdir().unwrap();
                let db_path = dir.path().join("reduce_only_twap_slow_cleanup.sqlite3");
                let account_id = AccountId::from("HYPERLIQUID-001");

                let cloid = {
                    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id)
                        .unwrap();
                    seed_terminal_ioc_intent(&db, "VELO-IPC-TWAP-SLOW-1")
                };

                let venue = SlowCleanupMockVenue::start(cloid, Vec::new(), "0.02257").await;
                let mut barrier = SqliteWriteLockBarrier::spawn(db_path.clone());
                let registry = Arc::new(VenueRegistry::with_defaults());
                let presets = default_presets();

                let factory: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                    registry: Arc::clone(&registry),
                    db_path: db_path.clone(),
                    http_url: venue.http_url.clone(),
                    exchange_url: venue.exchange_url.clone(),
                    ws_url: venue.ws_url.clone(),
                    initial_grace: Duration::from_millis(200),
                    startup_timeout: Duration::from_secs(10),
                    arm_barrier_tx: std::sync::Mutex::new(barrier.arm_tx.lock().unwrap().take()),
                    locked_rx: std::sync::Mutex::new(barrier.locked_rx.lock().unwrap().take()),
                });

                let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
                let ro_host = factory
                    .build_host(LiveHostBuildRequest {
                        environment: Environment::Testnet,
                        connect_execution: false,
                        credentials: None,
                        preopened_intent_db: None,
                        ws_action_inflight: presets.ws_action_inflight,
                        max_order_notional: None,
                        max_market_exposure: None,
                        max_account_exposure: None,
                        max_adverse_price_bps: None,
                        max_spread_bps: None,
                        clear_risk_limits: false,
                        defer_risk_limit_commit: false,
                        max_order_submit_rate: presets.max_order_submit_rate.clone(),
                        max_order_modify_rate: presets.max_order_modify_rate.clone(),
                        book_feed: presets.book_feed,
                        startup_deadline: None,
                    })
                    .unwrap();
                let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
                ro_hosted
                    .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                    .await
                    .unwrap();
                ro_hosted.arm_unexpected_exit();

                let shared_state = new_shared_live_state(ro_ctx, false, None);
                let hot_swap = Rc::new(LiveHotSwapController::new(
                    Environment::Testnet,
                    presets.clone(),
                    factory,
                    Rc::clone(&shared_state),
                    ro_hosted,
                    Some(exit_tx),
                ));

                let ns = next_ns("reduce-only-twap-slow-cleanup");
                let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
                let mut listener = LocalListener::bind(&endpoint).unwrap();
                let reporter = Reporter::start().unwrap();
                let reports = reporter.sender();
                let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

                let server = tokio::task::spawn_local({
                    let shared_state = Rc::clone(&shared_state);
                    let hot_swap = Rc::clone(&hot_swap);
                    let backend = LocalBackend::Live {
                        state: Rc::clone(&shared_state),
                        hot_swap: Some(Rc::clone(&hot_swap)),
                    };
                    async move {
                        run_with_node_exit(
                            &mut listener,
                            Environment::Testnet,
                            std::future::pending(),
                            backend,
                            reports,
                            daemon_info,
                            Some(exit_rx),
                        )
                        .await
                    }
                });

                // 1. Degraded `connect` while SQLite write lock is held.
                let Reply::CommandResult { .. } = send_ipc_cmd(&endpoint, "connect").await else {
                    panic!("expected degraded connect ok");
                };

                // 2. Submit real reduce-only native TWAP requiring DB persistence (`record_native_attempt`)
                //    while the SQLite write lock is held.
                let twap_endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
                let twap_task = tokio::task::spawn_local(async move {
                    send_ipc_cmd(&twap_endpoint, "twap sell 0.01 over 5 reduce for BTC").await
                });

                // Give the TWAP handler time to reach `record_native_attempt` in `spawn_blocking`.
                tokio::time::sleep(Duration::from_millis(120)).await;

                // Control-plane IPC MUST remain responsive while reduce-only TWAP awaits DB commit.
                let Reply::CommandResult { result: st_res, .. } = timeout(
                    Duration::from_secs(2),
                    send_ipc_cmd(&endpoint, "query status"),
                )
                .await
                .expect(
                    "query status must remain responsive while reduce-only TWAP awaits DB commit",
                ) else {
                    panic!("expected query status ok");
                };
                let Some(ExchangeResult::RecoveryStatus(st)) = st_res.exchange else {
                    panic!("expected RecoveryStatus");
                };
                assert_eq!(st.state, RecoveryState::WaitingForReconciliation);

                let Reply::CommandResult { .. } = timeout(
                    Duration::from_secs(2),
                    send_ipc_cmd(&endpoint, "query pending"),
                )
                .await
                .expect(
                    "query pending must remain responsive while reduce-only TWAP awaits DB commit",
                ) else {
                    panic!("expected query pending ok");
                };

                // Strict persist-before-send: ZERO venue TWAP submits while SQLite write lock is held!
                assert_eq!(
                    venue.twap_submit_count.load(Ordering::SeqCst),
                    0,
                    "venue MUST receive 0 TWAP submits before SQLite commit succeeds"
                );
                assert!(
                    !twap_task.is_finished(),
                    "reduce-only TWAP MUST still be awaiting SQLite commit while lock is held"
                );

                // 3. Release SQLite write lock -> DB commit succeeds -> venue TWAP submit executes!
                barrier.release();

                let Reply::CommandResult {
                    result: twap_res, ..
                } = timeout(Duration::from_secs(5), twap_task)
                    .await
                    .unwrap()
                    .unwrap()
                else {
                    panic!("expected reduce-only native TWAP to succeed after DB lock release");
                };
                let Some(ExchangeResult::TwapPlaced(placed)) = twap_res.exchange else {
                    panic!("expected TwapPlaced");
                };
                assert!(placed.reduce_only);
                assert_eq!(placed.twap_id, 90_001);
                assert_eq!(venue.twap_submit_count.load(Ordering::SeqCst), 1);

                // Verify durable native_order_attempts row was committed & resolved with twap_id.
                {
                    let ro_conn =
                        Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                            .unwrap();
                    let resolved_id: Option<String> = ro_conn
                        .query_row(
                            "SELECT venue_order_id FROM native_order_attempts
                         WHERE account_id = 'HYPERLIQUID-001'
                         ORDER BY sequence DESC LIMIT 1",
                            [],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert_eq!(resolved_id.as_deref(), Some("90001"));
                }

                // 4. DB commit failure check: abort INSERT on `native_order_attempts` and verify the
                //    reduce-only TWAP returns an explicit `journal_error` with 0 additional venue submits!
                {
                    let conn = Connection::open(&db_path).unwrap();
                    conn.execute_batch(
                        "CREATE TRIGGER fail_native_attempt_insert
                     BEFORE INSERT ON native_order_attempts
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_native_attempt_failure');
                     END;",
                    )
                    .unwrap();
                }

                let Reply::CommandError { error: fail_err } =
                    send_ipc_cmd(&endpoint, "twap sell 0.01 over 5 reduce for BTC").await
                else {
                    panic!("DB commit failure MUST return explicit CommandError");
                };
                assert_eq!(fail_err.code, "journal_error", "{fail_err}");
                assert!(
                    fail_err.message.contains("injected_native_attempt_failure"),
                    "unexpected error message: {fail_err}"
                );
                assert_eq!(
                    venue.twap_submit_count.load(Ordering::SeqCst),
                    1,
                    "failed DB commit MUST result in 0 additional venue submits"
                );

                send_shutdown(&endpoint).await;
                timeout(Duration::from_secs(5), server)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                hot_swap.shutdown_active_host().await.unwrap();
                venue.abort();
            }),
        );
    }

    /// Fix 3 regression test: hold SQLite write lock -> degraded IPC `connect` with startup risk
    /// preset -> `disconnect` BEFORE delete/preset commits -> release SQLite write lock -> IPC
    /// `connect` again -> verify BOTH the first observed `Ready` (`query risk` / `query status`)
    /// AND an independent SQLite read have the startup risk preset applied!
    #[test]
    fn degraded_connect_disconnect_before_preset_commit_applies_startup_preset_on_next_connect() {
        use nautilus_model::identifiers::AccountId;
        use rusqlite::{Connection, OpenFlags};
        use velo_command::protocol::RecoveryState;
        use velod::intent_db::VeloIntentDatabase;

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("disconnect_before_preset_commit.sqlite3");
            let account_id = AccountId::from("HYPERLIQUID-001");

            // Seed existing old cap (`250`) + terminal order_intent row.
            let cloid = {
                let db =
                    VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
                db.configure_risk_limits(velod::risk_store::RiskLimitUpdate {
                    max_order_notional: Some(Decimal::from(250)),
                    ..velod::risk_store::RiskLimitUpdate::default()
                })
                .unwrap();
                seed_terminal_ioc_intent(&db, "VELO-IPC-DISCONNECT-PRESET-1")
            };

            let venue = SlowCleanupMockVenue::start(cloid, Vec::new(), "0.02257").await;
            let mut barrier = SqliteWriteLockBarrier::spawn(db_path.clone());
            let registry = Arc::new(VenueRegistry::with_defaults());
            let mut presets = default_presets();
            presets.max_order_notional = Some(Decimal::from(1000));
            presets.max_market_exposure = Some(Decimal::from(5000));

            let factory: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: venue.http_url.clone(),
                exchange_url: venue.exchange_url.clone(),
                ws_url: venue.ws_url.clone(),
                initial_grace: Duration::from_millis(200),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(barrier.arm_tx.lock().unwrap().take()),
                locked_rx: std::sync::Mutex::new(barrier.locked_rx.lock().unwrap().take()),
            });

            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));

            let ns = next_ns("disconnect-before-preset-commit");
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. Degraded IPC `connect` with startup risk presets while SQLite write lock is held.
            let Reply::CommandResult {
                result: conn1_res, ..
            } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected degraded connect ok");
            };
            let Some(ExchangeResult::AccountConnection(conn1)) = conn1_res.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn1.connected);

            let Reply::CommandResult {
                result: st1_res, ..
            } = send_ipc_cmd(&endpoint, "query status").await
            else {
                panic!("expected query status ok");
            };
            let Some(ExchangeResult::RecoveryStatus(st1)) = st1_res.exchange else {
                panic!("expected RecoveryStatus");
            };
            assert_eq!(st1.state, RecoveryState::WaitingForReconciliation);

            // 2. Run `disconnect` BEFORE delete/preset commits (SQLite write lock is STILL held!).
            let Reply::CommandResult {
                result: disc_res, ..
            } = send_ipc_cmd(&endpoint, "disconnect").await
            else {
                panic!("expected disconnect ok while cleanup was still blocked");
            };
            let Some(ExchangeResult::AccountConnection(disc)) = disc_res.exchange else {
                panic!("expected AccountConnection from disconnect");
            };
            assert!(!disc.connected);

            // SQLite MUST still hold the old `250 / NULL` limits (preset never committed!).
            {
                let ro_conn =
                    Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                        .unwrap();
                let (notional, exposure): (Option<String>, Option<String>) = ro_conn
                    .query_row(
                        "SELECT max_order_notional, max_market_exposure
                         FROM account_risk_settings
                         WHERE account_id = 'HYPERLIQUID-001'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap();
                assert_eq!(notional.as_deref(), Some("250"));
                assert_eq!(exposure, None);
            }

            // 3. Release SQLite write lock and run IPC `connect` again (NO inline overrides!).
            barrier.release();

            let Reply::CommandResult {
                result: conn2_res, ..
            } = send_ipc_cmd(&endpoint, "connect").await
            else {
                panic!("expected second connect ok after barrier release");
            };
            let Some(ExchangeResult::AccountConnection(conn2)) = conn2_res.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn2.connected);
            assert_eq!(conn2.max_order_notional, Some(Decimal::from(1000)));
            assert_eq!(conn2.max_market_exposure, Some(Decimal::from(5000)));

            // 4. Verify BOTH the first observed `Ready` (`query status` / `query risk`) AND an
            //    independent SQLite read have the one-shot startup risk preset applied!
            let Reply::CommandResult {
                result: st2_res, ..
            } = send_ipc_cmd(&endpoint, "query status").await
            else {
                panic!("expected query status ok");
            };
            let Some(ExchangeResult::RecoveryStatus(st2)) = st2_res.exchange else {
                panic!("expected RecoveryStatus");
            };
            assert_eq!(st2.state, RecoveryState::Ready);
            assert_eq!(st2.pending_count, 0);

            let Reply::CommandResult {
                result: risk2_res, ..
            } = send_ipc_cmd(&endpoint, "query risk").await
            else {
                panic!("expected query risk ok");
            };
            let Some(ExchangeResult::RiskStatus(risk2)) = risk2_res.exchange else {
                panic!("expected RiskStatus");
            };
            assert_eq!(risk2.max_order_notional, Some(Decimal::from(1000)));
            assert_eq!(risk2.max_market_exposure, Some(Decimal::from(5000)));

            let ro_conn =
                Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let (persisted_notional, persisted_exposure): (Option<String>, Option<String>) =
                ro_conn
                    .query_row(
                        "SELECT max_order_notional, max_market_exposure
                         FROM account_risk_settings
                         WHERE account_id = 'HYPERLIQUID-001'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap();
            assert_eq!(persisted_notional.as_deref(), Some("1000"));
            assert_eq!(persisted_exposure.as_deref(), Some("5000"));

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap.shutdown_active_host().await.unwrap();
            venue.abort();
        }));
    }

    /// Real IPC + controlled SQLite write lock with a restored **reduce-only** smart parent whose
    /// slice is immediately due during lock hold:
    /// - Part A: `connect`, `query status`/`query recovery`, and `cancel all` stay responsive
    ///   while locked; `0` child orders are dispatched while locked; releasing the lock commits
    ///   the parent (`active_child_id`) to SQLite and dispatches the child order to the venue.
    /// - Part B: When parent slice persistence fails in SQLite (`BEFORE UPDATE` trigger), the
    ///   parent surfaces the explicit persistence error and dispatches `0` child orders to the
    ///   venue (persist-before-send strictly preserved).
    #[test]
    fn degraded_connect_restored_reduce_only_smart_parent_offloads_slice_persist_and_preserves_persist_before_send()
     {
        use nautilus_model::{enums::OrderSide, identifiers::AccountId};
        use rusqlite::{Connection, OpenFlags};
        use smart_orders::{SmartOrderParams, SmartOrderParent, SmartOrderStatus};
        use std::sync::atomic::Ordering;
        use velo_command::protocol::RecoveryState;
        use velod::intent_db::{VeloIntentDatabase, parent_to_persisted};

        let _guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            // === Part A: Restored reduce-only smart parent due slice during SQLite lock hold ===
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("ro_smart_parent_lock.sqlite3");
            let account_id = AccountId::from("HYPERLIQUID-001");
            let ro_parent_id = "ALGO-RO-RECOVER-LOCK-1";

            let cloid = {
                let db =
                    VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
                let cloid = seed_terminal_ioc_intent(&db, "VELO-IPC-RO-SMART-1");
                let owner_epoch = db.owner_epoch();
                let ro_parent = SmartOrderParent::new_swarm(
                    SmartOrderParams {
                        parent_id: ro_parent_id.into(),
                        account_id: account_id.to_string(),
                        instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
                        side: OrderSide::Sell,
                        reduce_only: true,
                        total_qty: Decimal::from_str_exact("0.01").unwrap(),
                        size_increment: Decimal::from_str_exact("0.00001").unwrap(),
                        price_increment: Decimal::from_str_exact("0.1").unwrap(),
                        price_bound: Some(Decimal::from(49_000)),
                        deadline_ms: None,
                        owner_epoch,
                        run_epoch: 0,
                        seed: 7,
                        now_ms: 1_700_000_000_000,
                    },
                    2,
                    10_000,
                    false,
                )
                .unwrap();
                assert!(ro_parent.reduce_only);
                assert_eq!(ro_parent.status, SmartOrderStatus::Active);
                db.upsert_smart_order_parent(&parent_to_persisted(&ro_parent).unwrap())
                    .unwrap();
                cloid
            };

            let venue = SlowCleanupMockVenue::start(cloid, Vec::new(), "0.05").await;
            let mut barrier = SqliteWriteLockBarrier::spawn(db_path.clone());
            let registry = Arc::new(VenueRegistry::with_defaults());
            let presets = default_presets();

            let factory: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path.clone(),
                http_url: venue.http_url.clone(),
                exchange_url: venue.exchange_url.clone(),
                ws_url: venue.ws_url.clone(),
                initial_grace: Duration::from_millis(200),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(barrier.arm_tx.lock().unwrap().take()),
                locked_rx: std::sync::Mutex::new(barrier.locked_rx.lock().unwrap().take()),
            });

            let (exit_tx, exit_rx) = tokio::sync::mpsc::unbounded_channel();
            let ro_host = factory
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx, mut ro_hosted) = ro_host.spawn_hosted(Some(exit_tx.clone()));
            ro_hosted
                .wait_until_ready(&ro_ctx, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted.arm_unexpected_exit();

            let shared_state = new_shared_live_state(ro_ctx, false, None);
            let hot_swap = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory,
                Rc::clone(&shared_state),
                ro_hosted,
                Some(exit_tx),
            ));
            let ns = next_ns("ro-smart-parent-lock");
            let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let daemon_info = initial_daemon_info(Environment::Testnet, &presets);

            let server = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state);
                let hot_swap = Rc::clone(&hot_swap);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports,
                        daemon_info,
                        Some(exit_rx),
                    )
                    .await
                }
            });

            // 1. IPC `connect` MUST NOT stall at `recover_from_db()` while SQLite write lock is
            //    held, even though the restored reduce-only smart parent's slice 0 is due!
            let Reply::CommandResult {
                result: conn_res, ..
            } = timeout(Duration::from_secs(5), send_ipc_cmd(&endpoint, "connect"))
                .await
                .expect("degraded connect stalled on reduce-only smart-parent slice persistence")
            else {
                panic!("expected connect CommandResult");
            };
            let Some(ExchangeResult::AccountConnection(conn)) = conn_res.exchange else {
                panic!("expected AccountConnection");
            };
            assert!(conn.connected);

            // 2. While SQLite write lock is held: `query status`, `query recovery`, `query algos`,
            //    and `cancel all` IPC MUST stay responsive, and `0` child orders may be submitted!
            let Reply::CommandResult { result: st_res, .. } = timeout(
                Duration::from_secs(2),
                send_ipc_cmd(&endpoint, "query status"),
            )
            .await
            .expect("query status stalled while reduce-only slice persist awaited lock") else {
                panic!("expected query status ok");
            };
            let Some(ExchangeResult::RecoveryStatus(st)) = st_res.exchange else {
                panic!("expected RecoveryStatus");
            };
            assert_eq!(st.state, RecoveryState::WaitingForReconciliation);

            let Reply::CommandResult {
                result: rec_res, ..
            } = timeout(
                Duration::from_secs(2),
                send_ipc_cmd(&endpoint, "query recovery"),
            )
            .await
            .expect("query recovery stalled while locked")
            else {
                panic!("expected query recovery ok");
            };
            assert!(matches!(
                rec_res.exchange,
                Some(ExchangeResult::RecoveryStatus(_))
            ));

            let Reply::CommandResult {
                result: cancel_all_res,
                ..
            } = timeout(
                Duration::from_secs(2),
                send_ipc_cmd(&endpoint, "cancel all for BTC"),
            )
            .await
            .expect("cancel all stalled while locked")
            else {
                panic!("expected cancel all ok");
            };
            assert!(cancel_all_res.exchange.is_some());

            // Give the driver a brief moment to prove 0 child orders leak while locked!
            tokio::time::sleep(Duration::from_millis(80)).await;
            assert_eq!(
                venue.order_submit_count.load(Ordering::SeqCst),
                0,
                "persist-before-send violated: child order submitted while SQLite lock held!"
            );

            // 3. Release SQLite write lock -> startup cleanup finishes, parent row commits with
            //    `active_child_id`, and the reduce-only child order dispatches to the venue!
            barrier.release();
            let committed_and_dispatched = timeout(Duration::from_secs(5), async {
                loop {
                    let submitted = venue.order_submit_count.load(Ordering::SeqCst);
                    let has_active_child = {
                        let ro_conn =
                            Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                                .unwrap();
                        let state_json: String = ro_conn
                            .query_row(
                                "SELECT state_json FROM smart_order_parents WHERE parent_id = ?1",
                                [ro_parent_id],
                                |row| row.get(0),
                            )
                            .unwrap();
                        let payload: serde_json::Value = serde_json::from_str(&state_json).unwrap();
                        payload
                            .get("active_child_id")
                            .and_then(serde_json::Value::as_str)
                            .is_some()
                    };
                    if submitted >= 1 && has_active_child {
                        break true;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("reduce-only smart parent did not commit & dispatch child after unlock");
            assert!(committed_and_dispatched);

            send_shutdown(&endpoint).await;
            timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            // The stub mock venue returns empty `"statuses": []` for `"order"`, so the freshly
            // dispatched child order intentionally has no synthetic ack before teardown.
            let _ = hot_swap.shutdown_active_host().await;
            venue.abort();

            // === Part B: SQLite write failure on reduce-only slice persist -> explicit error + 0 venue submits ===
            let dir_b = tempfile::tempdir().unwrap();
            let db_path_b = dir_b.path().join("ro_smart_parent_fail.sqlite3");
            let ro_fail_id = "ALGO-RO-RECOVER-FAIL-1";
            {
                let db =
                    VeloIntentDatabase::open(&db_path_b, Environment::Testnet, account_id).unwrap();
                let owner_epoch = db.owner_epoch();
                let ro_parent = SmartOrderParent::new_swarm(
                    SmartOrderParams {
                        parent_id: ro_fail_id.into(),
                        account_id: account_id.to_string(),
                        instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
                        side: OrderSide::Sell,
                        reduce_only: true,
                        total_qty: Decimal::from_str_exact("0.01").unwrap(),
                        size_increment: Decimal::from_str_exact("0.00001").unwrap(),
                        price_increment: Decimal::from_str_exact("0.1").unwrap(),
                        price_bound: Some(Decimal::from(49_000)),
                        deadline_ms: None,
                        owner_epoch,
                        run_epoch: 0,
                        seed: 9,
                        now_ms: 1_700_000_000_000,
                    },
                    2,
                    10_000,
                    false,
                )
                .unwrap();
                db.upsert_smart_order_parent(&parent_to_persisted(&ro_parent).unwrap())
                    .unwrap();
            }
            // Inject SQLite write failure on non-terminal slice persistence (`NEW.status = 'active'`)
            // so the pre-dispatch child-slice persist fails closed while allowing the resulting
            // terminal `failed` state + explicit error to commit cleanly.
            {
                let fault_conn = Connection::open(&db_path_b).unwrap();
                fault_conn
                    .execute_batch(
                        "CREATE TRIGGER reject_ro_slice_persist
                         BEFORE UPDATE ON smart_order_parents
                         WHEN NEW.status = 'active'
                         BEGIN
                             SELECT RAISE(ABORT, 'injected_reduce_only_slice_write_fail');
                         END;",
                    )
                    .unwrap();
            }

            let venue_b = SlowCleanupMockVenue::start("0x00".into(), Vec::new(), "0.05").await;
            let factory_b: Box<dyn LiveHostFactory> = Box::new(ConfigurableSlowCleanupFactory {
                registry: Arc::clone(&registry),
                db_path: db_path_b.clone(),
                http_url: venue_b.http_url.clone(),
                exchange_url: venue_b.exchange_url.clone(),
                ws_url: venue_b.ws_url.clone(),
                initial_grace: Duration::from_millis(200),
                startup_timeout: Duration::from_secs(10),
                arm_barrier_tx: std::sync::Mutex::new(None),
                locked_rx: std::sync::Mutex::new(None),
            });

            let (exit_tx_b, exit_rx_b) = tokio::sync::mpsc::unbounded_channel();
            let ro_host_b = factory_b
                .build_host(LiveHostBuildRequest {
                    environment: Environment::Testnet,
                    connect_execution: false,
                    credentials: None,
                    preopened_intent_db: None,
                    ws_action_inflight: presets.ws_action_inflight,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    clear_risk_limits: false,
                    defer_risk_limit_commit: false,
                    max_order_submit_rate: presets.max_order_submit_rate.clone(),
                    max_order_modify_rate: presets.max_order_modify_rate.clone(),
                    book_feed: presets.book_feed,
                    startup_deadline: None,
                })
                .unwrap();
            let (ro_ctx_b, mut ro_hosted_b) = ro_host_b.spawn_hosted(Some(exit_tx_b.clone()));
            ro_hosted_b
                .wait_until_ready(&ro_ctx_b, Duration::from_secs(5))
                .await
                .unwrap();
            ro_hosted_b.arm_unexpected_exit();

            let shared_state_b = new_shared_live_state(ro_ctx_b, false, None);
            let hot_swap_b = Rc::new(LiveHotSwapController::new(
                Environment::Testnet,
                presets.clone(),
                factory_b,
                Rc::clone(&shared_state_b),
                ro_hosted_b,
                Some(exit_tx_b),
            ));
            let ns_b = next_ns("ro-smart-parent-fail");
            let endpoint_b = Endpoint::with_namespace(Environment::Testnet, &ns_b).unwrap();
            let mut listener_b = LocalListener::bind(&endpoint_b).unwrap();
            let reporter_b = Reporter::start().unwrap();
            let reports_b = reporter_b.sender();
            let daemon_info_b = initial_daemon_info(Environment::Testnet, &presets);

            let server_b = tokio::task::spawn_local({
                let shared_state = Rc::clone(&shared_state_b);
                let hot_swap = Rc::clone(&hot_swap_b);
                let backend = LocalBackend::Live {
                    state: Rc::clone(&shared_state),
                    hot_swap: Some(Rc::clone(&hot_swap)),
                };
                async move {
                    run_with_node_exit(
                        &mut listener_b,
                        Environment::Testnet,
                        std::future::pending(),
                        backend,
                        reports_b,
                        daemon_info_b,
                        Some(exit_rx_b),
                    )
                    .await
                }
            });

            let Reply::CommandResult {
                result: conn_b_res, ..
            } = send_ipc_cmd(&endpoint_b, "connect").await
            else {
                panic!("expected connect ok in Part B");
            };
            assert!(matches!(
                conn_b_res.exchange,
                Some(ExchangeResult::AccountConnection(c)) if c.connected
            ));

            // Wait for the offloaded slice persistence failure to surface explicitly on the parent.
            let observed_err = timeout(Duration::from_secs(5), async {
                loop {
                    let Reply::CommandResult {
                        result: algos_res, ..
                    } = send_ipc_cmd(&endpoint_b, "query algos").await
                    else {
                        panic!("expected query algos ok");
                    };
                    if let Some(ExchangeResult::SmartOrders(algos)) = algos_res.exchange
                        && let Some(row) = algos.iter().find(|a| a.parent_id == ro_fail_id)
                        && let Some(err) = &row.last_error
                        && err.contains("injected_reduce_only_slice_write_fail")
                    {
                        break err.clone();
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("expected explicit slice persistence error on parent");
            assert!(observed_err.contains("injected_reduce_only_slice_write_fail"));
            assert_eq!(
                venue_b.order_submit_count.load(Ordering::SeqCst),
                0,
                "write failure MUST NOT dispatch any child order to venue"
            );

            send_shutdown(&endpoint_b).await;
            timeout(Duration::from_secs(5), server_b)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            hot_swap_b.shutdown_active_host().await.unwrap();
            venue_b.abort();
        }));
    }
}
