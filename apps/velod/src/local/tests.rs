use std::{fs::File, path::Path, sync::mpsc};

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
            Arc::new(Int64Array::from(vec![1000, 1000, 60_000])) as _,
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
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment,
                jobs: jobs.clone(),
            });
            let instrument = jobs.resolve_instrument("BTC").unwrap();
            let input_command = |path: &Path| {
                format!(
                    "replay input \"{}\" from 1000 to 61000 speed 1",
                    path.display()
                )
            };
            let dispatch = |expression: String| {
                dispatch_request(
                    replay_request(expression),
                    environment,
                    &backend,
                    &supervisor,
                )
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
            let test_info = DaemonInfo {
                pid: std::process::id(),
                environment,
                execute_enabled: true,
                offline: false,
                book_feed: "l2Book".into(),
                log_path: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
                ws_action_inflight: None,
                db_health: None,
            };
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
                execute_enabled: true,
                offline: false,
                book_feed: "l2Book".into(),
                log_path: Some("velod-replay.log".into()),
                max_order_notional: None,
                max_market_exposure: None,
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
    let base = DaemonInfo {
        pid: 123,
        environment: Environment::Paper,
        execute_enabled: false,
        offline: true,
        book_feed: "l2Book".into(),
        log_path: None,
        // Deliberately unset in static base to verify dynamic RiskAdmissionGate lookup.
        max_order_notional: None,
        max_market_exposure: None,
        max_order_submit_rate: Some("100/00:00:01".into()),
        max_order_modify_rate: Some("100/00:00:01".into()),
        ws_action_inflight: None,
        db_health: None,
    };
    let effective = effective_daemon_info(
        &base,
        &LocalBackend::Live {
            ctx: host.ctx.clone(),
            execute_enabled: true,
        },
    );
    assert_eq!(effective.max_order_notional, Some(Decimal::from(2500)));
    assert_eq!(effective.max_market_exposure, Some(Decimal::from(10_000)));
    assert_eq!(effective.db_health, None);
}
