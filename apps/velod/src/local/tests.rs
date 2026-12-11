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
    backtest_host::MountedBacktestStrategy,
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
            let jobs = Arc::new(
                BacktestJobManager::new(environment, registry, true, reports.clone(), None, None)
                    .unwrap(),
            );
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
                telemetry: BridgeTelemetry::default(),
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
async fn daemon_info_and_shutdown_complete_without_deadlock_under_concurrent_connections() {
    LocalSet::new()
        .run_until(async {
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let environment = Environment::Paper;
            let endpoint = Endpoint::with_namespace(
                environment,
                &format!("local-shutdown-{}", std::process::id()),
            )
            .unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let expected_info = DaemonInfo {
                pid: std::process::id(),
                environment,
                execute_enabled: false,
                offline: true,
                book_feed: "l2Book".into(),
                log_path: Some("velod-paper.log".into()),
                max_order_notional: None,
                max_market_exposure: None,
                max_order_submit_rate: Some("100/00:00:01".into()),
                max_order_modify_rate: Some("100/00:00:01".into()),
                ws_action_inflight: None,
            };

            let server = tokio::task::spawn_local({
                let info = expected_info.clone();
                async move {
                    run(
                        &mut listener,
                        environment,
                        std::future::pending(),
                        LocalBackend::OfflinePaperFixture,
                        reports,
                        info,
                    )
                    .await
                }
            });

            // Occupy ALL 32 DSL slots simultaneously to verify control requests are never starved.
            let mut occupied_clients = Vec::new();
            for _ in 0..MAX_CONNECTIONS {
                occupied_clients.push(connect(&endpoint).await.unwrap());
            }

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

            let mut cmd_client = connect(&endpoint).await.unwrap();
            write_frame(&mut cmd_client, &replay_request("query instruments"))
                .await
                .unwrap();
            let cmd_reply: Reply = timeout(FRAME_TIMEOUT, read_frame(&mut cmd_client))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(cmd_reply, Reply::CommandResult { .. }));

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

            // Server must exit promptly without deadlocking on permits held by 32 occupied clients.
            let run_result = timeout(FRAME_TIMEOUT, server).await.unwrap().unwrap();
            assert!(run_result.is_ok(), "{run_result:?}");
            drop((occupied_clients, info_client, cmd_client, shutdown_client));
        })
        .await;
}
