use std::{collections::HashMap, io::Write as _, time::Instant as StdInstant};

use futures_util::FutureExt as _;
use nautilus_model::data::Bar;
use velo_command::{
    ipc::connect_sync,
    strategy_wire::{SyncWireReader, SyncWireWriter, decode_token_hex},
};

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    ffi::OsString,
    io,
    path::Path,
    process::Stdio,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::stream::FuturesUnordered;
use nautilus_common::cache::Cache;
use nautilus_model::{
    data::BarType,
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    types::{Price, Quantity},
};
use tokio::{
    process::Command,
    sync::{mpsc, oneshot, watch},
    time::{Instant, timeout},
};
use velo_command::{
    dsl::StrategyCommand,
    ipc::{Endpoint, LocalListener},
    protocol::Environment,
    strategy::{
        SIMULATED_PENDING_TRADES, StrategyExecutionEvent, StrategyIndicatorSubscriptions,
        StrategyMarketCallbacks, StrategyQuery, StrategyQueryResult, StrategyState, StrategyStatus,
        StrategyTrade, StrategyTradeResult,
    },
    strategy_wire::{
        STRATEGY_ENDPOINT_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV, WIRE_TOKEN_BYTES,
        WireReply, WireRequest, encode_token_hex,
    },
};
use velo_engine_core::strategy_staging::StagedStrategy;
use velod::{
    backtest_host::{MountedBacktestStrategy, MountedHandler},
    bridge::{
        BacktestStepHandler, BacktestStepInput, BacktestStepOutput, BridgeMarketEvent,
        BridgeSubscriptions, BridgeTelemetry, BufferedStrategyCommand,
    },
};

use crate::replay_manager::ReplayJobManager;

use super::{
    CALLBACK_TIMEOUT, SubprocessBacktestStepHandler, SupervisorBackend, VeloStrategySupervisor,
    async_host::AsyncHost,
    execution::{execute_strategy_trade, offline_paper_fixture_default_quote},
    live_loop::MarketFeedStream,
    process::{
        build_strategy_host_command, collect_whitelisted_host_env, complete_host_handshake,
        generate_wire_token, next_strategy_endpoint,
    },
    registry::{Control, ControlAction, ManagedRun, ReplayHostControl, check_run_epoch},
};

#[test]
fn live_market_feed_prioritizes_bars_and_keeps_each_open_input_readable() {
    let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let bar = Bar::new(
        BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"),
        Price::from("50000.0"),
        Price::from("50001.0"),
        Price::from("49999.0"),
        Price::from("50000.0"),
        Quantity::from("0.001"),
        60_000_000_000u64.into(),
        60_000_000_000u64.into(),
    );
    let quote = offline_paper_fixture_default_quote(instrument);

    for close_bars_first in [true, false] {
        let (market_tx, market_rx) = mpsc::channel(1);
        let (bar_tx, bar_rx) = mpsc::channel(1);
        let mut feed = MarketFeedStream::Live {
            market_rx,
            market_closed: false,
            bar_rx: Some(bar_rx),
        };
        market_tx.try_send(BridgeMarketEvent::Quote(quote)).unwrap();
        bar_tx.try_send(bar).unwrap();

        assert!(matches!(
            feed.next_market().now_or_never(),
            Some(Some(BridgeMarketEvent::Bar(actual))) if actual == bar
        ));

        if close_bars_first {
            drop(bar_tx);
            assert!(matches!(
                feed.next_market().now_or_never(),
                Some(Some(BridgeMarketEvent::Quote(actual))) if actual == quote
            ));
            assert!(feed.next_market().now_or_never().is_none());
            drop(market_tx);
        } else {
            drop(market_tx);
            assert!(matches!(
                feed.next_market().now_or_never(),
                Some(Some(BridgeMarketEvent::Quote(actual))) if actual == quote
            ));
            assert!(feed.next_market().now_or_never().is_none());
            bar_tx.try_send(bar).unwrap();
            assert!(matches!(
                feed.next_market().now_or_never(),
                Some(Some(BridgeMarketEvent::Bar(actual))) if actual == bar
            ));
            drop(bar_tx);
        }
        assert!(matches!(feed.next_market().now_or_never(), Some(None)));
    }
}

#[test]
fn host_env_whitelist_preserves_xdg_runtime_dir_on_unix_and_drops_secrets() {
    let mut fake_parent = HashMap::<&str, OsString>::new();
    fake_parent.insert("PATH", OsString::from("/usr/bin"));
    fake_parent.insert("XDG_RUNTIME_DIR", OsString::from("/run/user/1000/custom"));
    fake_parent.insert("LD_LIBRARY_PATH", OsString::from("/opt/lib"));
    fake_parent.insert("HYPERLIQUID_PRIVATE_KEY", OsString::from("0xdeadbeef"));
    fake_parent.insert("AWS_SECRET_ACCESS_KEY", OsString::from("secret"));

    let unix_env = collect_whitelisted_host_env(|k| fake_parent.get(k).cloned(), true);
    assert!(unix_env.iter().any(|(k, v)| {
        *k == "XDG_RUNTIME_DIR" && v == &OsString::from("/run/user/1000/custom")
    }));
    assert!(unix_env.iter().any(|(k, _)| *k == "PATH"));
    assert!(unix_env.iter().any(|(k, _)| *k == "LD_LIBRARY_PATH"));
    assert!(
        !unix_env
            .iter()
            .any(|(k, _)| *k == "HYPERLIQUID_PRIVATE_KEY")
    );
    assert!(!unix_env.iter().any(|(k, _)| *k == "AWS_SECRET_ACCESS_KEY"));

    let win_env = collect_whitelisted_host_env(|k| fake_parent.get(k).cloned(), false);
    assert!(!win_env.iter().any(|(k, _)| *k == "XDG_RUNTIME_DIR"));
}

#[test]
#[ignore]
fn child_exit_immediately_helper() {
    std::process::exit(42);
}

#[test]
#[ignore]
fn child_wrong_token_helper() {
    let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
    let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
    let mut stream = connect_sync(&ep).expect("connect_sync");
    let bad_token = [0xEEu8; WIRE_TOKEN_BYTES];
    let _ = stream.write_all(&bad_token);
    let _ = stream.flush();
    std::thread::sleep(Duration::from_secs(5));
}

#[test]
#[ignore]
fn child_stdout_noise_helper() {
    // Spam raw bytes to stdout before and after connecting to prove Stdio::null() isolation.
    println!("RAW STDOUT GARBAGE BEFORE CONNECT 1234567890");
    let _ = io::stdout().flush();

    let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
    let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token env");
    let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
    let token = decode_token_hex(&token_hex).expect("valid token hex");

    let mut stream = connect_sync(&ep).expect("connect_sync");
    stream.write_all(&token).expect("write token");
    stream.flush().expect("flush token");

    println!("RAW STDOUT GARBAGE AFTER TOKEN");
    let _ = io::stdout().flush();

    let write_stream = stream.try_clone().expect("try_clone");
    let mut preface = [0; 2];
    std::io::Read::read_exact(&mut stream, &mut preface).unwrap();
    assert_eq!(preface, velo_command::strategy_wire::PREFACE);
    let mut reader = SyncWireReader::new(stream);
    let mut writer = SyncWireWriter::new(write_stream);

    writer
        .write_reply(&WireReply::Ready {
            callbacks: StrategyMarketCallbacks {
                quote: true,
                ..Default::default()
            },
            indicators: StrategyIndicatorSubscriptions::default(),
            execution_callbacks: false,
            param_schema: BTreeMap::new(),
            initial_params: BTreeMap::new(),
            commands: Vec::new(),
        })
        .expect("send Ready");

    println!("RAW STDOUT GARBAGE AFTER READY");
    let _ = io::stdout().flush();

    assert!(matches!(
        reader.read_request().expect("read Start"),
        Some(WireRequest::Start { .. })
    ));
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .expect("send CompletedEmpty");

    assert_eq!(
        reader.read_request().expect("read Stop"),
        Some(WireRequest::Stop)
    );
    writer
        .write_reply(&WireReply::Completed {
            logs: vec!["clean-stop".into()],
        })
        .expect("send CompletedWithLogs");

    assert_eq!(
        reader.read_request().expect("read FinishStop"),
        Some(WireRequest::FinishStop)
    );
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .expect("send final CompletedEmpty");
}

#[tokio::test(flavor = "current_thread")]
async fn early_child_crash_fails_fast_without_waiting_for_handshake_timeout() {
    let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
    let token = generate_wire_token();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let exe = env::current_exe().unwrap();

    let mut cmd = build_strategy_host_command(
        &exe,
        Path::new("unused.ts"),
        None,
        SIMULATED_PENDING_TRADES,
        &endpoint,
        &token,
    );
    cmd.args([
        "--exact",
        "strategy_supervisor::tests::child_exit_immediately_helper",
        "--ignored",
    ]);
    let child = cmd.spawn().unwrap();

    let started = StdInstant::now();
    let err = match complete_host_handshake(child, listener, token, None).await {
        Ok(_) => panic!("early crashing child must fail handshake"),
        Err(err) => err,
    };
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "expected fast failure on early crash, took {elapsed:?}: {err}"
    );
    assert!(
        err.to_string().contains("exited during startup"),
        "unexpected error message: {err}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wrong_token_is_rejected_immediately_and_child_is_killed() {
    let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
    let token = [0x11u8; WIRE_TOKEN_BYTES];
    let listener = LocalListener::bind(&endpoint).unwrap();
    let exe = env::current_exe().unwrap();

    let mut cmd = build_strategy_host_command(
        &exe,
        Path::new("unused.ts"),
        None,
        SIMULATED_PENDING_TRADES,
        &endpoint,
        &token,
    );
    cmd.args([
        "--exact",
        "strategy_supervisor::tests::child_wrong_token_helper",
        "--ignored",
    ]);
    let child = cmd.spawn().unwrap();

    let started = StdInstant::now();
    let err = match complete_host_handshake(child, listener, token, None).await {
        Ok(_) => panic!("wrong token must be rejected"),
        Err(err) => err,
    };
    let elapsed = started.elapsed();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert!(
        elapsed < Duration::from_secs(2),
        "expected immediate token rejection, took {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn child_stdout_noise_does_not_corrupt_strategy_wire_frames() {
    let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
    let token = generate_wire_token();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let exe = env::current_exe().unwrap();

    let mut cmd = build_strategy_host_command(
        &exe,
        Path::new("unused.ts"),
        None,
        SIMULATED_PENDING_TRADES,
        &endpoint,
        &token,
    );
    cmd.args([
        "--exact",
        "strategy_supervisor::tests::child_stdout_noise_helper",
        "--ignored",
        "--nocapture",
    ]);
    let child = cmd.spawn().unwrap();

    let mut hs = complete_host_handshake(child, listener, token, None)
        .await
        .expect("handshake should succeed despite child stdout noise");
    assert!(hs.callbacks.quote);

    let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    hs.writer
        .write_request(&WireRequest::Start {
            session: velo_command::strategy_wire::Session::all(instrument_id),
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: Vec::new(),
            initial_params: BTreeMap::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        hs.reader.read_reply().await.unwrap(),
        Some(WireReply::Completed { logs: Vec::new() })
    );

    hs.writer.write_request(&WireRequest::Stop).await.unwrap();
    assert_eq!(
        hs.reader.read_reply().await.unwrap(),
        Some(WireReply::Completed {
            logs: vec!["clean-stop".into()],
        })
    );

    hs.writer
        .write_request(&WireRequest::FinishStop)
        .await
        .unwrap();
    assert_eq!(
        hs.reader.read_reply().await.unwrap(),
        Some(WireReply::Completed { logs: Vec::new() })
    );
    let status = timeout(CALLBACK_TIMEOUT, hs.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
}

#[test]
#[ignore]
fn child_slow_ready_helper() {
    let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
    let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token env");
    let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
    let token = decode_token_hex(&token_hex).expect("valid token hex");
    let mut stream = connect_sync(&ep).expect("connect_sync");
    stream.write_all(&token).expect("write token");
    stream.flush().expect("flush token");
    // Stall before Ready until killed by parent shutdown.
    std::thread::sleep(Duration::from_secs(10));
}

#[test]
fn replay_shutdown_during_in_flight_startup_prevents_mount_and_kills_child() {
    struct DropTrackerHandler {
        dropped: Arc<AtomicBool>,
    }

    impl BacktestStepHandler for DropTrackerHandler {
        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            BacktestStepOutput::default()
        }
    }

    impl Drop for DropTrackerHandler {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Backtest {
            environment: Environment::Replay,
            jobs: Arc::clone(&jobs),
        }));

        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let make_initial = |run_id: &str| StrategyStatus {
            name: "slow_replay".into(),
            instrument_id: Some(instrument_id),
            run_id: run_id.into(),
            version: "v1".into(),
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };

        // Case A: Real child process mid-handshake when shutdown() fires -> interrupted fast,
        // child killed & reaped, nothing mounted or published as Running.
        let (child_spawned_tx, child_spawned_rx) = oneshot::channel::<u32>();
        let exe = env::current_exe().unwrap();
        let sup_a = Rc::clone(&supervisor);
        let jobs_a = Arc::clone(&jobs);
        let initial_a = make_initial("1-1000000000000000001");
        let start_a = tokio::task::spawn_local(async move {
            sup_a
                .start_replay_run(
                    &jobs_a,
                    1,
                    initial_a,
                    None,
                    None,
                    StrategyId::from("VELO-STRAT-SHUTDOWN-A"),
                    move |_status_tx, _paused, cancel| {
                        let inner_rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()?;
                        inner_rt.block_on(async move {
                            let endpoint = next_strategy_endpoint(Environment::Replay)?;
                            let token = generate_wire_token();
                            let listener = LocalListener::bind(&endpoint)?;
                            let mut cmd = build_strategy_host_command(
                                &exe,
                                Path::new("unused.ts"),
                                None,
                                SIMULATED_PENDING_TRADES,
                                &endpoint,
                                &token,
                            );
                            cmd.args([
                                "--exact",
                                "strategy_supervisor::tests::child_slow_ready_helper",
                                "--ignored",
                            ]);
                            let child = cmd.spawn()?;
                            let pid = child.id().unwrap_or(0);
                            let _ = child_spawned_tx.send(pid);
                            let _ = complete_host_handshake(child, listener, token, Some(cancel))
                                .await?;
                            unreachable!("cancelled handshake must not succeed")
                        })
                    },
                )
                .await
        });

        // Wait until the child is spawned and inside the handshake.
        let child_pid = timeout(Duration::from_secs(2), child_spawned_rx)
            .await
            .expect("child spawn timeout")
            .unwrap();
        assert_ne!(child_pid, 0);
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Case B: Startup thread that ignores cancellation and returns a ready handler
        // right after shutdown() sets closing = true -> handler must be dropped, never mounted.
        let dropped_b = Arc::new(AtomicBool::new(false));
        let dropped_b_clone = Arc::clone(&dropped_b);
        let (entered_b_tx, entered_b_rx) = oneshot::channel::<()>();
        let (release_b_tx, release_b_rx) = std::sync::mpsc::channel::<()>();
        let sup_b = Rc::clone(&supervisor);
        let jobs_b = Arc::clone(&jobs);
        let initial_b = make_initial("1-1000000000000000002");
        let start_b = tokio::task::spawn_local(async move {
            sup_b
                .start_replay_run(
                    &jobs_b,
                    2,
                    initial_b,
                    None,
                    None,
                    StrategyId::from("VELO-STRAT-SHUTDOWN-B"),
                    move |_status_tx, _paused, _cancel| {
                        let _ = entered_b_tx.send(());
                        let _ = release_b_rx.recv();
                        Ok((
                            Box::new(DropTrackerHandler {
                                dropped: dropped_b_clone,
                            }),
                            BridgeSubscriptions {
                                instrument_id,
                                quotes: true,
                                trades: false,
                                book_deltas: true,
                                bar_types: vec![],
                            },
                        ))
                    },
                )
                .await
        });
        timeout(Duration::from_secs(2), entered_b_rx)
            .await
            .expect("case B thread start timeout")
            .unwrap();

        // Release Case B shortly after shutdown() begins so it returns right into the closing check.
        let release_task = tokio::task::spawn_local(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = release_b_tx.send(());
        });

        let shutdown_started = StdInstant::now();
        supervisor.shutdown().await;
        let shutdown_elapsed = shutdown_started.elapsed();
        assert!(
            shutdown_elapsed < Duration::from_secs(2),
            "shutdown waited too long for cancelled replay starts: {shutdown_elapsed:?}"
        );
        release_task.await.unwrap();

        let err_a = start_a.await.unwrap().unwrap_err();
        assert_eq!(err_a.code, "strategy_control_unavailable");

        let err_b = start_b.await.unwrap().unwrap_err();
        assert_eq!(err_b.code, "strategy_control_unavailable");
        assert!(
            dropped_b.load(Ordering::Acquire),
            "returning handler after shutdown must be dropped, not mounted into ReplayJobManager"
        );

        // Verify zero strategies are registered or published as Running.
        let statuses = supervisor
            .handle(&StrategyCommand::Status { target: None }, None, None, None)
            .await
            .unwrap();
        assert!(
            statuses.is_empty(),
            "expected no strategy statuses after shutdown, got {statuses:?}"
        );
    }));
}

#[test]
#[ignore]
fn child_stall_in_on_start_helper() {
    let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
    let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token env");
    let marker_path = env::var(STRATEGY_SOURCE_ENV).expect("marker path env");
    let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
    let token = decode_token_hex(&token_hex).expect("valid token hex");

    let mut stream = connect_sync(&ep).expect("connect_sync");
    stream.write_all(&token).expect("write token");
    stream.flush().expect("flush token");

    let write_stream = stream.try_clone().expect("try_clone");
    let mut preface = [0; 2];
    std::io::Read::read_exact(&mut stream, &mut preface).unwrap();
    assert_eq!(preface, velo_command::strategy_wire::PREFACE);
    let mut reader = SyncWireReader::new(stream);
    let mut writer = SyncWireWriter::new(write_stream);

    writer
        .write_reply(&WireReply::Ready {
            callbacks: StrategyMarketCallbacks {
                quote: true,
                ..Default::default()
            },
            indicators: StrategyIndicatorSubscriptions::default(),
            execution_callbacks: false,
            param_schema: BTreeMap::new(),
            initial_params: BTreeMap::new(),
            commands: Vec::new(),
        })
        .expect("send Ready");

    assert!(matches!(
        reader.read_request().expect("read Start"),
        Some(WireRequest::Start { .. })
    ));
    std::fs::write(&marker_path, "entered_on_start").expect("write marker");

    // Stall inside on_start until killed by parent shutdown.
    std::thread::sleep(Duration::from_secs(10));
}

#[test]
fn replay_shutdown_during_on_start_kills_child_and_never_mounts() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let instrument = jobs.resolve_instrument("BTC").unwrap();
        let instrument_id = instrument.id();
        let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Backtest {
            environment: Environment::Replay,
            jobs: Arc::clone(&jobs),
        }));

        let marker_dir = tempfile::tempdir().unwrap();
        let marker_path = marker_dir.path().join("on_start_marker.txt");
        let marker_path_child = marker_path.clone();

        let initial = StrategyStatus {
            name: "stalled_on_start".into(),
            instrument_id: Some(instrument_id),
            run_id: "1-1000000000000000010".into(),
            version: "v1".into(),
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };

        let exe = env::current_exe().unwrap();
        let sup_clone = Rc::clone(&supervisor);
        let jobs_clone = Arc::clone(&jobs);
        let start_task = tokio::task::spawn_local(async move {
            sup_clone
                .start_replay_run(
                    &jobs_clone,
                    10,
                    initial,
                    None,
                    None,
                    StrategyId::from("VELO-STRAT-ON-START-CANCEL"),
                    move |status_tx, paused, cancel| {
                        let inner_rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()?;
                        let handshake = inner_rt.block_on(async {
                            let endpoint = next_strategy_endpoint(Environment::Replay)?;
                            let token = generate_wire_token();
                            let listener = LocalListener::bind(&endpoint)?;
                            let mut cmd = build_strategy_host_command(
                                &exe,
                                &marker_path_child,
                                None,
                                SIMULATED_PENDING_TRADES,
                                &endpoint,
                                &token,
                            );
                            cmd.args([
                                "--exact",
                                "strategy_supervisor::tests::child_stall_in_on_start_helper",
                                "--ignored",
                            ]);
                            let child = cmd.spawn()?;
                            complete_host_handshake(
                                child,
                                listener,
                                token,
                                Some(Arc::clone(&cancel)),
                            )
                            .await
                        })?;
                        let staged = StagedStrategy {
                            source: tempfile::NamedTempFile::new()?,
                            indicators: None,
                        };
                        let (handler, subs) =
                            SubprocessBacktestStepHandler::finish_start_from_handshake(
                                staged,
                                inner_rt,
                                handshake,
                                StrategyId::from("VELO-STRAT-ON-START-CANCEL"),
                                instrument,
                                status_tx,
                                paused,
                                Some(&cancel),
                            )?;
                        Ok((Box::new(handler), subs))
                    },
                )
                .await
        });

        // Wait deterministically until the child has sent Ready AND received WireRequest::Start.
        timeout(Duration::from_secs(3), async {
            loop {
                if std::fs::read_to_string(&marker_path).ok().as_deref() == Some("entered_on_start")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("child never reached on_start");

        let shutdown_started = StdInstant::now();
        supervisor.shutdown().await;
        let elapsed = shutdown_started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "shutdown stalled on blocked on_start: {elapsed:?}"
        );

        let err = start_task.await.unwrap().unwrap_err();
        assert_eq!(err.code, "strategy_control_unavailable");

        let statuses = supervisor
            .handle(&StrategyCommand::Status { target: None }, None, None, None)
            .await
            .unwrap();
        assert!(statuses.is_empty());
    }));
}

#[test]
fn replay_start_preserves_terminal_state_published_before_or_during_mount() {
    struct NoopHandler;
    impl BacktestStepHandler for NoopHandler {
        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            BacktestStepOutput::default()
        }
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let instrument_id = jobs.resolve_instrument("BTC").unwrap().id();
        let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
            environment: Environment::Replay,
            jobs: Arc::clone(&jobs),
        });

        for (idx, (terminal_state, last_err)) in [
            (StrategyState::Faulted, Some("immediate fault".to_owned())),
            (StrategyState::Stopped, None),
        ]
        .into_iter()
        .enumerate()
        {
            let run_id = format!("1-100000000000000002{idx}");
            let initial = StrategyStatus {
                name: format!("terminal_{idx}"),
                instrument_id: Some(instrument_id),
                run_id: run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Starting,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let err_clone = last_err.clone();
            let returned = supervisor
                .start_replay_run(
                    &jobs,
                    20 + idx as u128,
                    initial,
                    None,
                    None,
                    StrategyId::from(format!("VELO-STRAT-TERM-{idx}").as_str()),
                    move |status_tx, _paused, _cancel| {
                        status_tx.send_modify(|s| {
                            s.state = terminal_state;
                            s.last_error = err_clone;
                        });
                        Ok((
                            Box::new(NoopHandler),
                            BridgeSubscriptions {
                                instrument_id,
                                quotes: true,
                                trades: false,
                                book_deltas: true,
                                bar_types: vec![],
                            },
                        ))
                    },
                )
                .await
                .unwrap();
            assert_eq!(returned.state, terminal_state);
            assert_eq!(returned.last_error, last_err);

            let queried = supervisor
                .handle(
                    &StrategyCommand::Status {
                        target: Some(run_id),
                    },
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(queried.len(), 1);
            assert_eq!(queried[0].state, terminal_state);
            assert_eq!(queried[0].last_error, last_err);
        }

        supervisor.shutdown().await;
    }));
}

#[test]
fn stale_run_epoch_trade_intent_is_deterministically_rejected() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let gate = AtomicU64::new(1);
        assert!(check_run_epoch(1, &gate).is_ok());

        // Handover advances run_epoch from 1 -> 2.
        gate.store(2, Ordering::Release);
        let err = check_run_epoch(1, &gate).unwrap_err();
        assert_eq!(err.code, "stale_run_epoch");
        assert!(err.message.contains("stale run_epoch 1"), "{}", err.message);

        // Late/in-flight trade intent carrying old epoch 1 MUST fail before execution!
        let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        );
        let trade = StrategyTrade::Market {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            side: nautilus_model::enums::OrderSide::Buy,
            amount: "0.01".into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only: false,
        };
        let err = execute_strategy_trade(
            &SupervisorBackend::OfflinePaperFixture,
            StrategyId::from("VELO-STRAT-STALE"),
            &inst,
            trade,
            None,
            1,
            &gate,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "stale_run_epoch");
    });
}

#[test]
fn handover_full_control_queue_leaves_source_running_with_original_epoch() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let workdir = tempfile::tempdir().unwrap();
        let strat_dir = workdir.path().join("strategies");
        std::fs::create_dir_all(&strat_dir).unwrap();
        std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
        std::fs::write(
            strat_dir.join("target_ok.ts"),
            r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
        )
        .unwrap();

        let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
        let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        );
        let inst_id = inst.id();
        let run_id = "test-saturated-source".to_owned();
        let epoch_gate = Arc::new(AtomicU64::new(1));
        let initial = StrategyStatus {
            name: "source_ok".into(),
            instrument_id: Some(inst_id),
            run_id: run_id.clone(),
            version: "v1".into(),
            state: StrategyState::Running,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };
        let (status_tx, status_rx) = watch::channel(initial);
        // Bounded channel of size 1, pre-filled so `try_reserve()` fails with `Full`.
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let (dummy_reply, _dummy_rx) = oneshot::channel();
        cmd_tx
            .try_send(Control::Lifecycle {
                action: ControlAction::Pause,
                reply: dummy_reply,
            })
            .unwrap();

        {
            let mut runs = supervisor.runs.lock().await;
            runs.entries.push_front(ManagedRun {
                started: 1,
                candle_interval: None,
                workdir: Some(workdir.path().to_path_buf()),
                epoch_gate: Arc::clone(&epoch_gate),
                status: status_rx,
                telemetry: None,
                commands: cmd_tx,
                shutdown: None,
                supervisor: None,
            });
        }

        let exe = env::current_exe().unwrap();
        let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
        let runner_bin = exe
            .ancestors()
            .find_map(|dir| {
                let candidate = dir.join(&runner_name);
                candidate.is_file().then_some(candidate)
            })
            .expect("built velo-runner binary in target directory");

        let err = supervisor
            .handover_with_options(
                &Default::default(),
                &run_id,
                "target_ok",
                None,
                Some(workdir.path()),
                Some(runner_bin),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, "strategy_control_unavailable", "{}", err.message);
        assert!(
            err.message.contains("control queue is full"),
            "{}",
            err.message
        );

        // Critical Fix 4 invariants: epoch gate and instrument epoch are UNTOUCHED,
        // source remains Running, and trades carrying epoch 1 still pass `check_run_epoch`!
        assert_eq!(epoch_gate.load(Ordering::Acquire), 1);
        assert_eq!(supervisor.runs.lock().await.current_epoch(inst_id), 1);
        assert_eq!(status_tx.borrow().state, StrategyState::Running);
        assert!(check_run_epoch(1, &epoch_gate).is_ok());

        // Draining the saturated control message leaves no leaked handover state.
        assert!(cmd_rx.try_recv().is_ok());
        assert!(supervisor.runs.lock().await.active_handovers.is_empty());
    }));
}

#[test]
fn handover_slow_multi_twap_timeout_aborts_fail_closed_without_stopping_source() {
    let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    use std::sync::Mutex as StdMutex;

    use nautilus_model::{
        enums::OrderSide,
        types::{Currency, Money, Quantity},
    };
    use velo_venues::{
        VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry, VenueTwapParams,
        VenueTwapStatus,
    };

    #[derive(Debug)]
    struct VerySlowTwapExt {
        venue: nautilus_model::identifiers::Venue,
        next_id: AtomicU64,
        statuses: StdMutex<HashMap<u64, VenueTwapStatus>>,
    }

    #[async_trait::async_trait]
    impl VenueExtension for VerySlowTwapExt {
        fn venue(&self) -> nautilus_model::identifiers::Venue {
            self.venue
        }

        async fn submit_native_twap(
            &self,
            _instrument: &InstrumentAny,
            _params: VenueTwapParams,
        ) -> VenueResult<u64> {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            self.statuses
                .lock()
                .unwrap()
                .insert(id, VenueTwapStatus::Activated);
            Ok(id)
        }

        async fn cancel_native_twap(
            &self,
            _instrument: &InstrumentAny,
            twap_id: u64,
        ) -> VenueResult<()> {
            // Exceeds the daemon handover budget below (250ms).
            tokio::time::sleep(Duration::from_millis(650)).await;
            self.statuses
                .lock()
                .unwrap()
                .insert(twap_id, VenueTwapStatus::Terminated);
            Ok(())
        }

        async fn query_twap_history(
            &self,
            instrument: &InstrumentAny,
            _limit: Option<usize>,
        ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
            let rows = self
                .statuses
                .lock()
                .unwrap()
                .iter()
                .map(|(&twap_id, &status)| VenueTwapHistoryEntry {
                    twap_id: Some(twap_id),
                    instrument_id: instrument.id(),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.01"),
                    executed_qty: Quantity::from("0"),
                    executed_notional: rust_decimal::Decimal::ZERO,
                    minutes: 5,
                    reduce_only: false,
                    randomize: false,
                    status,
                    ts_created: nautilus_core::UnixNanos::from(1),
                    ts_event: nautilus_core::UnixNanos::from(2),
                })
                .collect();
            Ok(rows)
        }
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let workdir = tempfile::tempdir().unwrap();
        let strat_dir = workdir.path().join("strategies");
        std::fs::create_dir_all(&strat_dir).unwrap();
        std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
        std::fs::write(
            strat_dir.join("target_never_start.ts"),
            r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
        )
        .unwrap();

        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = velod::live_host::LiveNodeHost::build_paper(
            &registry,
            nautilus_model::identifiers::TraderId::from("TRADER-HO-TO"),
            venue,
            Money::new(10_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let mock_ext = Arc::new(VerySlowTwapExt {
            venue,
            next_id: AtomicU64::new(9001),
            statuses: StdMutex::new(HashMap::new()),
        });
        let exe = env::current_exe().unwrap();
        let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
        let runner_bin = exe
            .ancestors()
            .find_map(|dir| {
                let candidate = dir.join(&runner_name);
                candidate.is_file().then_some(candidate)
            })
            .expect("built velo-runner binary in target directory");
        let wd_path = workdir.path().to_path_buf();

        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            ctx.extensions.insert(venue, mock_ext.clone());
            let inst = ctx.resolve_instrument("btc").unwrap();
            let run_id = "test-slow-twap-src".to_owned();
            let strat_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());

            // Submit two active strategy native TWAPs whose cancellations exceed the budget.
            let trade = StrategyTrade::Twap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                minutes: 5,
                randomize: false,
                reduce_only: false,
            };
            ctx.execute_strategy_trade(strat_id, &trade, &inst)
                .await
                .unwrap();
            ctx.execute_strategy_trade(strat_id, &trade, &inst)
                .await
                .unwrap();

            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Paper,
                state: crate::local::new_shared_live_state(ctx.clone(), true, Some(24)),
            });
            let epoch_gate = Arc::new(AtomicU64::new(1));
            let initial = StrategyStatus {
                name: "slow_twap_src".into(),
                instrument_id: Some(inst.id()),
                run_id: run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let (status_tx, status_rx) = watch::channel(initial);
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
            let stop_seen = Arc::new(AtomicBool::new(false));
            let stop_seen_task = Arc::clone(&stop_seen);
            let status_task = status_tx.clone();
            let supervisor_task = tokio::task::spawn_local(async move {
                while let Some(ctrl) = cmd_rx.recv().await {
                    match ctrl {
                        Control::FreezeForHandover { reply, .. } => {
                            status_task.send_modify(|s| s.state = StrategyState::Paused);
                            let _ = reply.send(Ok(status_task.borrow().clone()));
                        }
                        Control::Lifecycle {
                            action: ControlAction::Stop,
                            reply,
                        } => {
                            stop_seen_task.store(true, Ordering::SeqCst);
                            status_task.send_modify(|s| s.state = StrategyState::Stopped);
                            let _ = reply.send(Ok(status_task.borrow().clone()));
                            break;
                        }
                        _ => {}
                    }
                }
            });

            {
                let mut runs = supervisor.runs.lock().await;
                runs.entries.push_front(ManagedRun {
                    started: 1,
                    candle_interval: None,
                    workdir: Some(wd_path.clone()),
                    epoch_gate: Arc::clone(&epoch_gate),
                    status: status_rx,
                    telemetry: None,
                    commands: cmd_tx,
                    shutdown: None,
                    supervisor: Some(supervisor_task),
                });
            }

            // Enforce a short 250ms daemon handover budget (strictly shorter than the 650ms
            // TWAP cancel latency) and confirm immediate fail-closed abort!
            let err = supervisor
                .handover_with_options(
                    &Default::default(),
                    &run_id,
                    "target_never_start",
                    None,
                    Some(&wd_path),
                    Some(runner_bin),
                    Some(Duration::from_millis(250)),
                )
                .await
                .unwrap_err();
            assert_eq!(err.code, "handover_unresolved_orders", "{}", err.message);
            assert!(
                err.message.to_ascii_lowercase().contains("timed out"),
                "{}",
                err.message
            );

            // Critical Fix 3 safety invariant: source stays Paused (NEVER stopped), and
            // target strategy was NEVER launched — even after waiting past the venue delay!
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(
                !stop_seen.load(Ordering::SeqCst),
                "source must NOT be stopped after handover timeout"
            );
            assert_eq!(status_tx.borrow().state, StrategyState::Paused);
            let runs = supervisor.runs.lock().await;
            assert_eq!(
                runs.entries.len(),
                1,
                "target strategy must NOT be launched after timeout"
            );
            assert_eq!(runs.entries[0].status.borrow().run_id, run_id);
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn handover_live_target_startup_timeout_aborts_target_and_blocks_late_orders() {
    let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    use nautilus_model::types::{Currency, Money};
    use velo_venues::VenueRegistry;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let workdir = tempfile::tempdir().unwrap();
        let strat_dir = workdir.path().join("strategies");
        std::fs::create_dir_all(&strat_dir).unwrap();
        std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
        // Target passes `Ready` handshake fast, then stalls `on_start` past the handover
        // deadline and tries to submit a resting limit order on completion + on quote.
        std::fs::write(
            strat_dir.join("slow_start_trader.ts"),
            r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start(ctx) {
    const until = Date.now() + 1200;
    while (Date.now() < until) {}
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "50000.0", tif: "gtc" });
  },
  on_quote(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "50000.0", tif: "gtc" });
  },
});
"#,
        )
        .unwrap();

        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let host = velod::live_host::LiveNodeHost::build_paper(
            &registry,
            nautilus_model::identifiers::TraderId::from("TRADER-HO-START-TO"),
            venue,
            Money::new(10_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let exe = env::current_exe().unwrap();
        let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
        let runner_bin = exe
            .ancestors()
            .find_map(|dir| {
                let candidate = dir.join(&runner_name);
                candidate.is_file().then_some(candidate)
            })
            .expect("built velo-runner binary in target directory");
        let wd_path = workdir.path().to_path_buf();

        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let inst = ctx.resolve_instrument("btc").unwrap();
            let run_id = "test-live-start-to-src".to_owned();

            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Paper,
                state: crate::local::new_shared_live_state(ctx.clone(), true, Some(24)),
            });
            let epoch_gate = Arc::new(AtomicU64::new(1));
            let initial = StrategyStatus {
                name: "src_strat".into(),
                instrument_id: Some(inst.id()),
                run_id: run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let (status_tx, status_rx) = watch::channel(initial);
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
            let status_task = status_tx.clone();
            let supervisor_task = tokio::task::spawn_local(async move {
                while let Some(ctrl) = cmd_rx.recv().await {
                    match ctrl {
                        Control::FreezeForHandover { reply, .. } => {
                            status_task.send_modify(|s| s.state = StrategyState::Paused);
                            let _ = reply.send(Ok(status_task.borrow().clone()));
                        }
                        Control::Lifecycle {
                            action: ControlAction::Stop,
                            reply,
                        } => {
                            status_task.send_modify(|s| s.state = StrategyState::Stopped);
                            let _ = reply.send(Ok(status_task.borrow().clone()));
                            break;
                        }
                        _ => {}
                    }
                }
            });
            {
                let mut runs = supervisor.runs.lock().await;
                runs.entries.push_front(ManagedRun {
                    started: 1,
                    candle_interval: None,
                    workdir: Some(wd_path.clone()),
                    epoch_gate: Arc::clone(&epoch_gate),
                    status: status_rx,
                    telemetry: None,
                    commands: cmd_tx,
                    shutdown: None,
                    supervisor: Some(supervisor_task),
                });
            }

            // 650ms total budget: Ready handshake finishes fast (~100ms), source stops,
            // then target `on_start` stalls 1200ms past the deadline -> must timeout,
            // fence/kill/reap target BEFORE returning `handover_target_start_failed`.
            let err = supervisor
                .handover_with_options(
                    &Default::default(),
                    &run_id,
                    "slow_start_trader",
                    None,
                    Some(&wd_path),
                    Some(runner_bin),
                    Some(Duration::from_millis(650)),
                )
                .await
                .unwrap_err();
            assert_eq!(err.code, "handover_target_start_failed", "{}", err.message);
            assert!(
                err.message.contains("cleanly stopped")
                    && err
                        .message
                        .contains("timed out waiting for target strategy"),
                "{}",
                err.message
            );

            // Target MUST already be removed/terminated when handover returns error.
            {
                let runs = supervisor.runs.lock().await;
                assert!(
                    runs.entries
                        .iter()
                        .all(|r| r.status.borrow().name != "slow_start_trader"),
                    "timed-out target must be aborted and removed before returning error"
                );
            }

            // Wait past the 1200ms `on_start` delay and verify target NEVER becomes Running
            // and submits ZERO orders!
            tokio::time::sleep(Duration::from_millis(750)).await;
            {
                let runs = supervisor.runs.lock().await;
                assert!(
                    runs.entries
                        .iter()
                        .all(|r| r.status.borrow().state != StrategyState::Running),
                    "aborted target must never reach Running"
                );
            }
            assert!(
                ctx.cache
                    .borrow()
                    .orders(None, None, None, None, None)
                    .is_empty(),
                "aborted target must submit zero orders after handover timeout"
            );
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn handover_preflight_timeout_leaves_source_running_with_original_epoch() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let workdir = tempfile::tempdir().unwrap();
        let strat_dir = workdir.path().join("strategies");
        std::fs::create_dir_all(&strat_dir).unwrap();
        std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
        // Slow top-level module evaluation blocks `WireReply::Ready` past the handover deadline.
        std::fs::write(
            strat_dir.join("slow_preflight.ts"),
            r#"
import { VeloStrategy } from "@velo/strategy-sdk";
const until = Date.now() + 800;
while (Date.now() < until) {}
export default VeloStrategy({ on_quote() {} });
"#,
        )
        .unwrap();

        let exe = env::current_exe().unwrap();
        let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
        let runner_bin = exe
            .ancestors()
            .find_map(|dir| {
                let candidate = dir.join(&runner_name);
                candidate.is_file().then_some(candidate)
            })
            .expect("built velo-runner binary in target directory");

        let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let run_id = "test-preflight-timeout-src".to_owned();
        let epoch_gate = Arc::new(AtomicU64::new(1));
        let initial = StrategyStatus {
            name: "src_strat".into(),
            instrument_id: Some(instrument_id),
            run_id: run_id.clone(),
            version: "v1".into(),
            state: StrategyState::Running,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };
        let (status_tx, status_rx) = watch::channel(initial);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
        {
            let mut runs = supervisor.runs.lock().await;
            runs.entries.push_front(ManagedRun {
                started: 1,
                candle_interval: None,
                workdir: Some(workdir.path().to_path_buf()),
                epoch_gate: Arc::clone(&epoch_gate),
                status: status_rx,
                telemetry: None,
                commands: cmd_tx,
                shutdown: None,
                supervisor: None,
            });
        }

        let started = StdInstant::now();
        let err = supervisor
            .handover_with_options(
                &Default::default(),
                &run_id,
                "slow_preflight",
                None,
                Some(workdir.path()),
                Some(runner_bin),
                Some(Duration::from_millis(120)),
            )
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        assert_eq!(err.code, "handover_timeout", "{}", err.message);
        assert!(
            elapsed < Duration::from_secs(2),
            "preflight timeout must abort promptly within budget, took {elapsed:?}"
        );
        // Source was NEVER touched: epoch gate unchanged, status Running, no Freeze sent!
        assert_eq!(epoch_gate.load(Ordering::Acquire), 1);
        assert_eq!(status_tx.borrow().state, StrategyState::Running);
        assert!(
            cmd_rx.try_recv().is_err(),
            "source must not receive FreezeForHandover after preflight timeout"
        );
        assert!(supervisor.runs.lock().await.active_handovers.is_empty());
    }));
}

#[test]
fn handover_replay_mount_timeout_cancels_late_attachment_after_engine_resumes() {
    use std::{fs::File, sync::mpsc as std_mpsc};

    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use parquet::arrow::ArrowWriter;
    use velo_command::dsl::{ReplayCommand, ReplayInput};
    use velod::bridge::{BacktestStepInput, BacktestStepOutput};

    struct StallingHandler {
        entered: Option<oneshot::Sender<()>>,
        release: std_mpsc::Receiver<()>,
    }

    impl BacktestStepHandler for StallingHandler {
        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            if let Some(tx) = self.entered.take() {
                let _ = tx.send(());
                let _ = self.release.recv();
            }
            BacktestStepOutput::default()
        }
    }

    struct CancelledTargetHandler {
        stepped: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    impl BacktestStepHandler for CancelledTargetHandler {
        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            self.stepped.store(true, Ordering::SeqCst);
            BacktestStepOutput::default()
        }
    }

    impl Drop for CancelledTargetHandler {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("replay_mount_timeout.parquet");
    {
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
                Arc::new(Int64Array::from(vec![1000, 2000, 3000])) as _,
            ),
            ("levels", Arc::new(levels.finish()) as _),
        ])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
            environment: Environment::Replay,
            jobs: Arc::clone(&jobs),
        });
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Mount a stalling strategy before `replay start` so the engine stalls on frame 1.
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std_mpsc::channel();
        jobs.mount_strategy(MountedBacktestStrategy {
            strategy_id: StrategyId::from("VELO-STRAT-STALLER"),
            handler: MountedHandler::Ready {
                subscriptions: BridgeSubscriptions {
                    instrument_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: vec![],
                },
                handler: Box::new(StallingHandler {
                    entered: Some(entered_tx),
                    release: release_rx,
                }),
            },
            telemetry: BridgeTelemetry::default(),
            activation_gate: velod::bridge::MountActivationGate::committed(),
        })
        .await
        .unwrap();

        jobs.handle_replay(&ReplayCommand::Input {
            spec: ReplayInput {
                path: parquet_path.clone(),
                from: 0,
                to: 10_000,
                speed: rust_decimal::Decimal::from(1000),
            },
        })
        .await
        .unwrap();
        jobs.handle_replay(&ReplayCommand::Start).await.unwrap();

        // Wait until the BacktestEngine thread is actively stalled inside `on_step`.
        timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("stalling handler did not enter")
            .unwrap();

        // Attempt to mount a handover target strategy with a short 150ms deadline while the
        // engine is stalled -> must time out within budget and cancel the queued mount!
        let target_stepped = Arc::new(AtomicBool::new(false));
        let target_dropped = Arc::new(AtomicBool::new(false));
        let stepped_clone = Arc::clone(&target_stepped);
        let dropped_clone = Arc::clone(&target_dropped);
        let target_initial = StrategyStatus {
            name: "late_target".into(),
            instrument_id: Some(instrument_id),
            run_id: "replay-late-target".into(),
            version: "v1".into(),
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 2,
        };
        let mount_deadline = Instant::now() + Duration::from_millis(150);
        let started = StdInstant::now();
        let err = supervisor
            .start_replay_run_with_controls(
                &jobs,
                99,
                target_initial,
                None,
                None,
                StrategyId::from("VELO-STRAT-LATE-TARGET"),
                Arc::new(AtomicU64::new(2)),
                None,
                Some(mount_deadline),
                move |_status_tx, _paused, _cancel| {
                    Ok((
                        Box::new(CancelledTargetHandler {
                            stepped: stepped_clone,
                            dropped: dropped_clone,
                        }),
                        BridgeSubscriptions {
                            instrument_id,
                            quotes: true,
                            trades: false,
                            book_deltas: true,
                            bar_types: vec![],
                        },
                    ))
                },
            )
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        assert_eq!(err.code, "handover_timeout", "{}", err.message);
        assert!(
            elapsed < Duration::from_secs(2),
            "replay mount must abort promptly at deadline, took {elapsed:?}"
        );

        // Release the stalled engine so it drains the queued `AttachStrategy` and runs
        // all remaining frames to completion.
        let _ = release_tx.send(());
        for _ in 0..50 {
            let st = jobs
                .handle_replay(&ReplayCommand::Status { watch: false })
                .await
                .unwrap();
            if matches!(
                st.state,
                velo_command::protocol::ReplayState::Completed
                    | velo_command::protocol::ReplayState::Stopped
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Cancelled target must have been dropped cleanly without EVER stepping or attaching!
        assert!(
            target_dropped.load(Ordering::SeqCst),
            "cancelled mount target must be dropped when engine drains control queue"
        );
        assert!(
            !target_stepped.load(Ordering::SeqCst),
            "cancelled mount target must NEVER attach or receive frames after timeout"
        );
        assert!(
            supervisor.runs.lock().await.entries.is_empty(),
            "timed-out replay target must not be registered in active runs"
        );
    }));
}

#[test]
fn handover_runs_lock_contention_past_deadline_leaves_source_running_and_untouched() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let workdir = tempfile::tempdir().unwrap();
        let strat_dir = workdir.path().join("strategies");
        std::fs::create_dir_all(&strat_dir).unwrap();
        std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
        // Small top-level delay lets Step 1 release `self.runs` so a concurrent task
        // (simulating an ordinary replay `strat start` blocked in mount) acquires `self.runs`
        // while handover preflights.
        std::fs::write(
            strat_dir.join("contended_target.ts"),
            r#"
import { VeloStrategy } from "@velo/strategy-sdk";
const until = Date.now() + 80;
while (Date.now() < until) {}
export default VeloStrategy({ on_quote() {} });
"#,
        )
        .unwrap();

        let exe = env::current_exe().unwrap();
        let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
        let runner_bin = exe
            .ancestors()
            .find_map(|dir| {
                let candidate = dir.join(&runner_name);
                candidate.is_file().then_some(candidate)
            })
            .expect("built velo-runner binary in target directory");

        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs = Arc::new(
            ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap(),
        );
        let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Backtest {
            environment: Environment::Replay,
            jobs,
        }));
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let run_id = "test-lock-contention-src".to_owned();
        let epoch_gate = Arc::new(AtomicU64::new(1));
        let initial = StrategyStatus {
            name: "src_strat".into(),
            instrument_id: Some(instrument_id),
            run_id: run_id.clone(),
            version: "v1".into(),
            state: StrategyState::Running,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };
        let (status_tx, status_rx) = watch::channel(initial);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
        {
            let mut runs = supervisor.runs.lock().await;
            runs.entries.push_front(ManagedRun {
                started: 1,
                candle_interval: None,
                workdir: Some(workdir.path().to_path_buf()),
                epoch_gate: Arc::clone(&epoch_gate),
                status: status_rx,
                telemetry: None,
                commands: cmd_tx,
                shutdown: None,
                supervisor: None,
            });
        }

        // Spawn handover with a 350ms deadline; after 30ms (once Step 1 has released `runs`
        // and Step 2 preflight is running), hold `supervisor.runs.lock()` for 700ms (past
        // handover_deadline) simulating an ordinary `strat start` stalled in replay mount.
        let sup_for_ho = Rc::clone(&supervisor);
        let wd_path = workdir.path().to_path_buf();
        let run_id_ho = run_id.clone();
        let ho_task = tokio::task::spawn_local(async move {
            sup_for_ho
                .handover_with_options(
                &Default::default(),
                    &run_id_ho,
                    "contended_target",
                    None,
                    Some(&wd_path),
                    Some(runner_bin),
                    Some(Duration::from_millis(350)),
                )
                .await
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        let held_runs_guard = supervisor.runs.lock().await;
        let started_wait = StdInstant::now();
        let err = ho_task.await.unwrap().unwrap_err();
        let elapsed = started_wait.elapsed();
        assert_eq!(err.code, "handover_timeout", "{}", err.message);
        assert!(
            elapsed < Duration::from_millis(600),
            "handover must time out on runs.lock() instead of blocking indefinitely, took {elapsed:?}"
        );
        drop(held_runs_guard);

        // Allow HandoverGuard cleanup task to run, then verify source was NEVER frozen or mutated!
        tokio::task::yield_now().await;
        assert_eq!(
            epoch_gate.load(Ordering::Acquire),
            1,
            "expired handover must never mutate source epoch_gate"
        );
        assert_eq!(
            status_tx.borrow().state,
            StrategyState::Running,
            "expired handover must leave source Running"
        );
        assert!(
            cmd_rx.try_recv().is_err(),
            "expired handover must never enqueue FreezeForHandover"
        );
        assert!(supervisor.runs.lock().await.active_handovers.is_empty());
    }));
}

#[test]
fn handover_replay_late_attach_activation_gate_blocks_orders_across_frames_before_detach() {
    use std::{fs::File, rc::Rc, sync::mpsc as std_mpsc};

    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use nautilus_common::cache::Cache;
    use nautilus_model::{
        enums::{OrderSide, TimeInForce},
        identifiers::{ClientOrderId, TraderId},
        orders::{LimitOrder, OrderAny},
        types::{Price, Quantity},
    };
    use parquet::arrow::ArrowWriter;
    use velo_command::dsl::{ReplayCommand, ReplayInput};
    use velod::{
        bridge::{
            BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
            BufferedStrategyCommand, MountActivationGate,
        },
        risk_gate::ProposedRiskOrder,
    };

    struct LateGateStaller {
        frame1_entered: Option<oneshot::Sender<()>>,
        frame1_release: std_mpsc::Receiver<()>,
        frame2_entered: Option<oneshot::Sender<()>>,
        frame2_release: std_mpsc::Receiver<()>,
        steps: usize,
    }

    impl BacktestStepHandler for LateGateStaller {
        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            self.steps += 1;
            if self.steps == 1
                && let Some(tx) = self.frame1_entered.take()
            {
                let _ = tx.send(());
                let _ = self.frame1_release.recv();
            } else if self.steps == 2
                && let Some(tx) = self.frame2_entered.take()
            {
                let _ = tx.send(());
                let _ = self.frame2_release.recv();
            }
            BacktestStepOutput::default()
        }
    }

    struct LateAttachTargetHandler {
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        startup_order_emitted: bool,
        stepped: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    impl LateAttachTargetHandler {
        fn make_limit_cmd(&self, tag: &str) -> BufferedStrategyCommand {
            let cid = ClientOrderId::from(format!("LATE-ATTACH-{tag}").as_str());
            let order = OrderAny::Limit(LimitOrder::new(
                TraderId::from("TRADER-REPLAY"),
                self.strategy_id,
                self.instrument_id,
                cid,
                OrderSide::Buy,
                Quantity::from("0.01"),
                Price::from("50000.0"),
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
                nautilus_core::UUID4::new(),
                nautilus_core::UnixNanos::from(1),
            ));
            BufferedStrategyCommand::SubmitOrder {
                order,
                position_id: None,
                params: None,
                risk: vec![ProposedRiskOrder {
                    client_order_id: cid,
                    instrument_id: self.instrument_id,
                    reduce_only: false,
                    notional: Some(rust_decimal::Decimal::from(500)),
                }],
            }
        }
    }

    impl BacktestStepHandler for LateAttachTargetHandler {
        fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
            if self.startup_order_emitted {
                return Vec::new();
            }
            self.startup_order_emitted = true;
            vec![self.make_limit_cmd("STARTUP")]
        }

        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            self.stepped.store(true, Ordering::SeqCst);
            BacktestStepOutput {
                commands: vec![self.make_limit_cmd("STEP")],
                faulted: None,
            }
        }
    }

    impl Drop for LateAttachTargetHandler {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    struct DeterministicRaceFactory {
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        passed_initial_check: Option<oneshot::Sender<()>>,
        release_build: std_mpsc::Receiver<()>,
        stepped: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    impl BacktestStepHandlerFactory for DeterministicRaceFactory {
        fn build_on_engine_thread(
            mut self: Box<Self>,
            _cache: Rc<std::cell::RefCell<Cache>>,
        ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
            // This executes on the BacktestEngine thread strictly AFTER `AttachStrategy` has
            // passed its initial `activation_gate.is_cancelled()` check and BEFORE
            // `engine.add_strategy(bridge)` and `actor.start()`.
            if let Some(tx) = self.passed_initial_check.take() {
                let _ = tx.send(());
            }
            let _ = self.release_build.recv();
            Ok((
                Box::new(LateAttachTargetHandler {
                    instrument_id: self.instrument_id,
                    strategy_id: self.strategy_id,
                    startup_order_emitted: false,
                    stepped: self.stepped,
                    dropped: self.dropped,
                }),
                BridgeSubscriptions {
                    instrument_id: self.instrument_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: vec![],
                },
            ))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("replay_late_gate.parquet");
    {
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            10,
        )));
        for _ in 0..5 {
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
                Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000, 5000])) as _,
            ),
            ("levels", Arc::new(levels.finish()) as _),
        ])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let target_id = StrategyId::from("VELO-STRAT-GATE-RACE");

        let (f1_entered_tx, f1_entered_rx) = oneshot::channel();
        let (f1_release_tx, f1_release_rx) = std_mpsc::channel();
        let (f2_entered_tx, f2_entered_rx) = oneshot::channel();
        let (f2_release_tx, f2_release_rx) = std_mpsc::channel();
        jobs.mount_strategy(MountedBacktestStrategy {
            strategy_id: StrategyId::from("VELO-STRAT-GATE-STALLER"),
            handler: MountedHandler::Ready {
                subscriptions: BridgeSubscriptions {
                    instrument_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: vec![],
                },
                handler: Box::new(LateGateStaller {
                    frame1_entered: Some(f1_entered_tx),
                    frame1_release: f1_release_rx,
                    frame2_entered: Some(f2_entered_tx),
                    frame2_release: f2_release_rx,
                    steps: 0,
                }),
            },
            telemetry: BridgeTelemetry::default(),
            activation_gate: velod::bridge::MountActivationGate::committed(),
        })
        .await
        .unwrap();

        jobs.handle_replay(&ReplayCommand::Input {
            spec: ReplayInput {
                path: parquet_path.clone(),
                from: 0,
                to: 10_000,
                speed: rust_decimal::Decimal::from(10),
            },
        })
        .await
        .unwrap();
        jobs.handle_replay(&ReplayCommand::Start).await.unwrap();

        // Wait for frame 1 so `ran_any_chunk` will be true when AttachStrategy runs, then pause
        // replay or queue AttachStrategy while frame 1 is paused and release frame 1 so the
        // engine dequeues AttachStrategy between chunks!
        timeout(Duration::from_secs(5), f1_entered_rx)
            .await
            .expect("frame 1 staller entered")
            .unwrap();

        let (passed_check_tx, passed_check_rx) = oneshot::channel();
        let (release_build_tx, release_build_rx) = std_mpsc::channel();
        let target_stepped = Arc::new(AtomicBool::new(false));
        let target_dropped = Arc::new(AtomicBool::new(false));
        let gate = MountActivationGate::pending();

        let jobs_mount = Arc::clone(&jobs);
        let gate_mount = gate.clone();
        let stepped_clone = Arc::clone(&target_stepped);
        let dropped_clone = Arc::clone(&target_dropped);
        let mount_task = tokio::task::spawn_local(async move {
            jobs_mount
                .mount_strategy_with_gate(
                    MountedBacktestStrategy {
                        strategy_id: target_id,
                        handler: MountedHandler::Factory(Box::new(DeterministicRaceFactory {
                            instrument_id,
                            strategy_id: target_id,
                            passed_initial_check: Some(passed_check_tx),
                            release_build: release_build_rx,
                            stepped: stepped_clone,
                            dropped: dropped_clone,
                        })),
                        telemetry: BridgeTelemetry::default(),
                        activation_gate: gate_mount.clone(),
                    },
                    gate_mount,
                )
                .await
        });

        // Release frame 1 so the engine dequeues AttachStrategy and stops inside
        // `build_on_engine_thread` — STRICTLY AFTER the initial `is_cancelled()` check!
        let _ = f1_release_tx.send(());
        timeout(Duration::from_secs(5), passed_check_rx)
            .await
            .expect("engine must pass initial cancel check and enter factory build")
            .unwrap();

        // Now simulate handover deadline expiring AFTER the initial check and BEFORE actor
        // registration/start: cancel the gate (`Pending -> Cancelled`)!
        assert!(gate.cancel());
        assert!(gate.is_cancelled());

        // Release factory build WITHOUT sending DetachStrategy yet: the engine finishes
        // `engine.add_strategy(bridge)` + `actor.start()` AND advances frame 2..5!
        let _ = release_build_tx.send(());
        mount_task.await.unwrap().unwrap();

        // Wait for frame 2 to run on the engine while the cancelled target is STILL attached!
        timeout(Duration::from_secs(5), f2_entered_rx)
            .await
            .expect("frame 2 must run while cancelled actor is attached")
            .unwrap();
        let _ = f2_release_tx.send(());

        // Enqueue detach and wait for replay to finish all frames.
        jobs.enqueue_detach_strategy(target_id).await;
        for _ in 0..100 {
            let st = jobs
                .handle_replay(&ReplayCommand::Status { watch: false })
                .await
                .unwrap();
            if matches!(
                st.state,
                velo_command::protocol::ReplayState::Completed
                    | velo_command::protocol::ReplayState::Stopped
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Even though the actor was registered & started AFTER the initial check and multiple
        // frames ran before detach, the 3-state activation gate kept it 100% inert!
        assert!(
            !target_stepped.load(Ordering::SeqCst),
            "cancelled target must never step on subsequent frames"
        );
        assert!(
            target_dropped.load(Ordering::SeqCst),
            "cancelled target must be cleanly dropped on detach/shutdown"
        );
        let snap = jobs.latest_snapshot().await;
        assert!(
            snap.orders.is_empty(),
            "cancelled target must submit zero startup or frame orders, got {:?}",
            snap.orders
        );
    }));
}

#[test]
fn handover_replay_target_faulted_before_confirmation_reports_error_and_source_disposition() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
            environment: Environment::Replay,
            jobs: Arc::clone(&jobs),
        });
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Case 1: Active replay mount returns a directly Faulted snapshot (e.g., faulted in
        // `on_start` or an immediate frame before `start_replay_run_with_controls` snapshots).
        // Handover MUST reject it with `handover_target_start_failed` (never false Ok!).
        let faulted_target = StrategyStatus {
            name: "faulty_replay_target".into(),
            instrument_id: Some(instrument_id),
            run_id: "replay-faulted-target-1".into(),
            version: "v1".into(),
            state: StrategyState::Faulted,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: Some("replay target threw during immediate startup frame".into()),
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 2,
        };
        let err = supervisor
            .confirm_handover_target(
                "replay-source-1",
                "faulty_replay_target",
                &faulted_target,
                instrument_id,
                2,
                1,
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, "handover_target_start_failed", "{}", err.message);
        assert!(
            err.message.contains("replay-source-1")
                && err.message.contains("cleanly stopped")
                && err.message.contains("canceled_orders=1")
                && err.message.contains("state=faulted")
                && err
                    .message
                    .contains("replay target threw during immediate startup frame"),
            "error must detail source disposition and target fault: {}",
            err.message
        );

        // Case 2: Stopped replay target snapshot is also rejected (only `Running` succeeds).
        let mut stopped_target = faulted_target.clone();
        stopped_target.run_id = "replay-stopped-target-2".into();
        stopped_target.state = StrategyState::Stopped;
        stopped_target.last_error = None;
        let err_stopped = supervisor
            .confirm_handover_target(
                "replay-source-1",
                "faulty_replay_target",
                &stopped_target,
                instrument_id,
                2,
                0,
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap_err();
        assert_eq!(
            err_stopped.code, "handover_target_start_failed",
            "{}",
            err_stopped.message
        );
        assert!(
            err_stopped.message.contains("state=stopped"),
            "{}",
            err_stopped.message
        );

        // Case 3: End-to-end Replay `handover_with_options` where target throws in `on_start`
        // (after passing `Ready` preflight) returns `handover_target_start_failed` detailing
        // source disposition and target startup error.
        let workdir = tempfile::tempdir().unwrap();
        let strat_dir = workdir.path().join("strategies");
        std::fs::create_dir_all(&strat_dir).unwrap();
        std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
        std::fs::write(
            strat_dir.join("replay_on_start_boom.ts"),
            r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start() {
    throw new Error("replay target exploded in on_start");
  },
  on_quote() {},
});
"#,
        )
        .unwrap();

        let exe = env::current_exe().unwrap();
        let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
        let runner_bin = exe
            .ancestors()
            .find_map(|dir| {
                let candidate = dir.join(&runner_name);
                candidate.is_file().then_some(candidate)
            })
            .expect("built velo-runner binary in target directory");

        let src_run_id = "replay-src-for-faulty-target".to_owned();
        let src_initial = StrategyStatus {
            name: "replay_src".into(),
            instrument_id: Some(instrument_id),
            run_id: src_run_id.clone(),
            version: "v1".into(),
            state: StrategyState::Running,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };
        let (status_tx, status_rx) = watch::channel(src_initial);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
        let status_task = status_tx.clone();
        let sup_task = tokio::task::spawn_local(async move {
            while let Some(ctrl) = cmd_rx.recv().await {
                match ctrl {
                    Control::FreezeForHandover { reply, .. } => {
                        status_task.send_modify(|s| s.state = StrategyState::Paused);
                        let _ = reply.send(Ok(status_task.borrow().clone()));
                    }
                    Control::Lifecycle {
                        action: ControlAction::Stop,
                        reply,
                    } => {
                        status_task.send_modify(|s| s.state = StrategyState::Stopped);
                        let _ = reply.send(Ok(status_task.borrow().clone()));
                        break;
                    }
                    _ => {}
                }
            }
        });
        {
            let mut runs = supervisor.runs.lock().await;
            runs.entries.push_front(ManagedRun {
                started: 1,
                candle_interval: None,
                workdir: Some(workdir.path().to_path_buf()),
                epoch_gate: Arc::new(AtomicU64::new(1)),
                status: status_rx,
                telemetry: None,
                commands: cmd_tx,
                shutdown: None,
                supervisor: Some(sup_task),
            });
        }

        let e2e_err = supervisor
            .handover_with_options(
                &Default::default(),
                &src_run_id,
                "replay_on_start_boom",
                None,
                Some(workdir.path()),
                Some(runner_bin),
                Some(Duration::from_secs(10)),
            )
            .await
            .unwrap_err();
        assert_eq!(
            e2e_err.code, "handover_target_start_failed",
            "{}",
            e2e_err.message
        );
        assert!(
            e2e_err.message.contains("cleanly stopped")
                && e2e_err
                    .message
                    .contains("replay target exploded in on_start"),
            "{}",
            e2e_err.message
        );
    }));
}

#[test]
fn handover_premounted_replay_target_preserves_cancelled_activation_gate_across_replay_start() {
    use std::{fs::File, rc::Rc, sync::mpsc as std_mpsc};

    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use nautilus_common::cache::Cache;
    use nautilus_model::{
        enums::{OrderSide, TimeInForce},
        identifiers::{ClientOrderId, TraderId},
        orders::{LimitOrder, OrderAny},
        types::{Price, Quantity},
    };
    use parquet::arrow::ArrowWriter;
    use velo_command::dsl::{ReplayCommand, ReplayInput};
    use velod::{
        bridge::{
            BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
            BufferedStrategyCommand, MountActivationGate,
        },
        risk_gate::ProposedRiskOrder,
    };

    struct PreMountOrderHandler {
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        tag: &'static str,
        startup_emitted: bool,
        stepped: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    impl PreMountOrderHandler {
        fn make_order(&self, suffix: &str) -> BufferedStrategyCommand {
            let cid = ClientOrderId::from(format!("PREMOUNT-{}-{suffix}", self.tag).as_str());
            let order = OrderAny::Limit(LimitOrder::new(
                TraderId::from("TRADER-REPLAY"),
                self.strategy_id,
                self.instrument_id,
                cid,
                OrderSide::Buy,
                Quantity::from("0.01"),
                Price::from("50000.0"),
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
                nautilus_core::UUID4::new(),
                nautilus_core::UnixNanos::from(1),
            ));
            BufferedStrategyCommand::SubmitOrder {
                order,
                position_id: None,
                params: None,
                risk: vec![ProposedRiskOrder {
                    client_order_id: cid,
                    instrument_id: self.instrument_id,
                    reduce_only: false,
                    notional: Some(rust_decimal::Decimal::from(500)),
                }],
            }
        }
    }

    impl BacktestStepHandler for PreMountOrderHandler {
        fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
            if self.startup_emitted {
                return Vec::new();
            }
            self.startup_emitted = true;
            vec![self.make_order("START")]
        }

        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            self.stepped.store(true, Ordering::SeqCst);
            BacktestStepOutput {
                commands: vec![self.make_order("STEP")],
                faulted: None,
            }
        }
    }

    impl Drop for PreMountOrderHandler {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    struct PreMountRaceFactory {
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        entered_build: Option<oneshot::Sender<()>>,
        release_build: std_mpsc::Receiver<()>,
        stepped: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    impl BacktestStepHandlerFactory for PreMountRaceFactory {
        fn build_on_engine_thread(
            mut self: Box<Self>,
            _cache: Rc<std::cell::RefCell<Cache>>,
        ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
            if let Some(tx) = self.entered_build.take() {
                let _ = tx.send(());
            }
            let _ = self.release_build.recv();
            Ok((
                Box::new(PreMountOrderHandler {
                    instrument_id: self.instrument_id,
                    strategy_id: self.strategy_id,
                    tag: "B",
                    startup_emitted: false,
                    stepped: self.stepped,
                    dropped: self.dropped,
                }),
                BridgeSubscriptions {
                    instrument_id: self.instrument_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: vec![],
                },
            ))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("premount_cancelled_gate.parquet");
    {
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            8,
        )));
        for _ in 0..4 {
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
                Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000])) as _,
            ),
            ("levels", Arc::new(levels.finish()) as _),
        ])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Case A: Pre-mounted handover target whose gate is cancelled BEFORE `replay start`
        // drains `st.pre_mounted` -> must be filtered/dropped without ever entering engine.
        let gate_a = MountActivationGate::pending();
        let stepped_a = Arc::new(AtomicBool::new(false));
        let dropped_a = Arc::new(AtomicBool::new(false));
        let strat_a_id = StrategyId::from("VELO-STRAT-PREMOUNT-A");
        jobs.mount_strategy_with_gate(
            MountedBacktestStrategy {
                strategy_id: strat_a_id,
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id,
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                    handler: Box::new(PreMountOrderHandler {
                        instrument_id,
                        strategy_id: strat_a_id,
                        tag: "A",
                        startup_emitted: false,
                        stepped: Arc::clone(&stepped_a),
                        dropped: Arc::clone(&dropped_a),
                    }),
                },
                telemetry: BridgeTelemetry::default(),
                activation_gate: gate_a.clone(),
            },
            gate_a.clone(),
        )
        .await
        .unwrap();

        // Case B: Pre-mounted handover target whose gate is STILL PENDING when `replay start`
        // drains `st.pre_mounted`, then gets cancelled mid-initialization on the engine thread!
        let gate_b = MountActivationGate::pending();
        let stepped_b = Arc::new(AtomicBool::new(false));
        let dropped_b = Arc::new(AtomicBool::new(false));
        let strat_b_id = StrategyId::from("VELO-STRAT-PREMOUNT-B");
        let (entered_b_tx, entered_b_rx) = oneshot::channel();
        let (release_b_tx, release_b_rx) = std_mpsc::channel();
        jobs.mount_strategy_with_gate(
            MountedBacktestStrategy {
                strategy_id: strat_b_id,
                handler: MountedHandler::Factory(Box::new(PreMountRaceFactory {
                    instrument_id,
                    strategy_id: strat_b_id,
                    entered_build: Some(entered_b_tx),
                    release_build: release_b_rx,
                    stepped: Arc::clone(&stepped_b),
                    dropped: Arc::clone(&dropped_b),
                })),
                telemetry: BridgeTelemetry::default(),
                activation_gate: gate_b.clone(),
            },
            gate_b.clone(),
        )
        .await
        .unwrap();

        // Cancel Case A before `replay start` consumes `pre_mounted`.
        assert!(gate_a.cancel());

        jobs.handle_replay(&ReplayCommand::Input {
            spec: ReplayInput {
                path: parquet_path.clone(),
                from: 0,
                to: 10_000,
                speed: rust_decimal::Decimal::from(1000),
            },
        })
        .await
        .unwrap();
        jobs.handle_replay(&ReplayCommand::Start).await.unwrap();

        // Wait until BacktestEngine has already popped Case B from `cfg.strategies` and
        // entered `build_on_engine_thread`, then cancel `gate_b` BEFORE releasing build!
        timeout(Duration::from_secs(5), entered_b_rx)
            .await
            .expect("Case B factory build entered on engine thread")
            .unwrap();
        assert!(gate_b.cancel());
        let _ = release_b_tx.send(());

        for _ in 0..100 {
            let st = jobs
                .handle_replay(&ReplayCommand::Status { watch: false })
                .await
                .unwrap();
            if matches!(
                st.state,
                velo_command::protocol::ReplayState::Completed
                    | velo_command::protocol::ReplayState::Stopped
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert!(
            !stepped_a.load(Ordering::SeqCst),
            "pre-cancelled Case A must never step"
        );
        assert!(
            !stepped_b.load(Ordering::SeqCst),
            "mid-init cancelled Case B must remain inert via preserved MountActivationGate"
        );
        assert!(
            dropped_a.load(Ordering::SeqCst),
            "pre-cancelled Case A must be cleanly dropped"
        );
        let snap = jobs.latest_snapshot().await;
        assert!(
            snap.orders.is_empty(),
            "neither cancelled pre-mounted target may submit orders, got {:?}",
            snap.orders
        );
    }));
}

#[test]
fn handover_replay_atomic_commit_prevents_split_brain_orders_on_startup_order_and_first_frame_fault()
 {
    use std::{fs::File, sync::mpsc as std_mpsc};

    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use nautilus_model::{
        enums::{OrderSide, TimeInForce},
        identifiers::{ClientOrderId, TraderId},
        orders::{LimitOrder, OrderAny},
        types::{Price, Quantity},
    };
    use parquet::arrow::ArrowWriter;
    use velo_command::dsl::{ReplayCommand, ReplayInput};
    use velod::{
        bridge::{BacktestStepInput, BacktestStepOutput, BufferedStrategyCommand},
        risk_gate::ProposedRiskOrder,
    };

    struct StartupOrderHandler {
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        startup_emitted: bool,
        stepped: Arc<AtomicBool>,
    }

    impl BacktestStepHandler for StartupOrderHandler {
        fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
            if self.startup_emitted {
                return Vec::new();
            }
            self.startup_emitted = true;
            let cid = ClientOrderId::from("ATOMIC-COMMIT-FAIL-START");
            let order = OrderAny::Limit(LimitOrder::new(
                TraderId::from("TRADER-REPLAY"),
                self.strategy_id,
                self.instrument_id,
                cid,
                OrderSide::Buy,
                Quantity::from("0.01"),
                Price::from("50000.0"),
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
                nautilus_core::UUID4::new(),
                nautilus_core::UnixNanos::from(1),
            ));
            vec![BufferedStrategyCommand::SubmitOrder {
                order,
                position_id: None,
                params: None,
                risk: vec![ProposedRiskOrder {
                    client_order_id: cid,
                    instrument_id: self.instrument_id,
                    reduce_only: false,
                    notional: Some(rust_decimal::Decimal::from(500)),
                }],
            }]
        }

        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            self.stepped.store(true, Ordering::SeqCst);
            BacktestStepOutput::default()
        }
    }

    struct FramePauseStaller {
        entered: Option<oneshot::Sender<()>>,
        release: std_mpsc::Receiver<()>,
    }

    impl BacktestStepHandler for FramePauseStaller {
        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            if let Some(tx) = self.entered.take() {
                let _ = tx.send(());
                let _ = self.release.recv();
            }
            BacktestStepOutput::default()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("atomic_commit_replay.parquet");
    {
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            10,
        )));
        for _ in 0..5 {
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
                Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000, 5000])) as _,
            ),
            ("levels", Arc::new(levels.finish()) as _),
        ])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
        let reporter = crate::reporting::Reporter::start().unwrap();
        let jobs =
            Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
        let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
            environment: Environment::Replay,
            jobs: Arc::clone(&jobs),
        });
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Part A: Target emits a startup order and faults BEFORE atomic commit point
        // (`status_tx` is Faulted when `start_replay_run_with_controls` checks confirmation):
        // gate transitions `PENDING -> CANCELLED` (never committed!), handover returns error,
        // and 0 orders are ever submitted/resting/filled on the replay engine!
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std_mpsc::channel();
        jobs.mount_strategy(MountedBacktestStrategy {
            strategy_id: StrategyId::from("VELO-STRAT-atomic-src-1"),
            handler: MountedHandler::Ready {
                subscriptions: BridgeSubscriptions {
                    instrument_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: vec![],
                },
                handler: Box::new(FramePauseStaller {
                    entered: Some(entered_tx),
                    release: release_rx,
                }),
            },
            telemetry: BridgeTelemetry::default(),
            activation_gate: velod::bridge::MountActivationGate::committed(),
        })
        .await
        .unwrap();

        jobs.handle_replay(&ReplayCommand::Input {
            spec: ReplayInput {
                path: parquet_path.clone(),
                from: 0,
                to: 10_000,
                speed: rust_decimal::Decimal::from(5),
            },
        })
        .await
        .unwrap();
        jobs.handle_replay(&ReplayCommand::Start).await.unwrap();
        timeout(Duration::from_secs(5), entered_rx)
            .await
            .unwrap()
            .unwrap();
        let _ = release_tx.send(());
        jobs.handle_replay(&ReplayCommand::Pause).await.unwrap();

        let failed_stepped = Arc::new(AtomicBool::new(false));
        let failed_stepped_clone = Arc::clone(&failed_stepped);
        let fail_target_id = StrategyId::from("VELO-STRAT-ATOMIC-FAIL");
        let fail_initial = StrategyStatus {
            name: "atomic_fail_target".into(),
            instrument_id: Some(instrument_id),
            run_id: "atomic-fail-1".into(),
            version: "v1".into(),
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 2,
        };
        let fail_status = supervisor
            .start_replay_run_with_controls(
                &jobs,
                10,
                fail_initial,
                None,
                None,
                fail_target_id,
                Arc::new(AtomicU64::new(2)),
                None,
                Some(Instant::now() + Duration::from_secs(5)),
                move |status_tx, _paused, _cancel| {
                    // Simulate a target that emitted a startup order AND faulted before commit.
                    status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some("faulted before atomic handover commit".into());
                    });
                    Ok((
                        Box::new(StartupOrderHandler {
                            instrument_id,
                            strategy_id: fail_target_id,
                            startup_emitted: false,
                            stepped: failed_stepped_clone,
                        }),
                        BridgeSubscriptions {
                            instrument_id,
                            quotes: true,
                            trades: false,
                            book_deltas: true,
                            bar_types: vec![],
                        },
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(fail_status.state, StrategyState::Faulted);
        let ho_err = supervisor
            .confirm_handover_target(
                "src-1",
                "atomic_fail_target",
                &fail_status,
                instrument_id,
                2,
                0,
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap_err();
        assert_eq!(ho_err.code, "handover_target_start_failed");

        // Part B: Real end-to-end Replay handover where target emits a startup limit order in
        // `on_start` AND immediately throws on its very first `on_quote` callback!
        // Because `activation_gate` stays `PENDING` until atomic commit, handover MUST succeed
        // cleanly (never split-brain `Err` with a resting order!), and the startup order then
        // flushes post-handover on the next replay frame!
        let workdir = tempfile::tempdir().unwrap();
        let strat_dir = workdir.path().join("strategies");
        std::fs::create_dir_all(&strat_dir).unwrap();
        std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
        std::fs::write(
            strat_dir.join("startup_order_then_quote_fault.ts"),
            r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "50000.0", tif: "gtc" });
  },
  on_quote() {
    throw new Error("post-handover first-frame fault");
  },
});
"#,
        )
        .unwrap();

        let exe = env::current_exe().unwrap();
        let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
        let runner_bin = exe
            .ancestors()
            .find_map(|dir| {
                let candidate = dir.join(&runner_name);
                candidate.is_file().then_some(candidate)
            })
            .expect("built velo-runner binary in target directory");

        let src_run_id = "atomic-src-1".to_owned();
        let src_initial = StrategyStatus {
            name: "atomic_src".into(),
            instrument_id: Some(instrument_id),
            run_id: src_run_id.clone(),
            version: "v1".into(),
            state: StrategyState::Running,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };
        let (src_status_tx, src_status_rx) = watch::channel(src_initial);
        let (src_cmd_tx, mut src_cmd_rx) = mpsc::channel::<Control>(8);
        let src_status_task = src_status_tx.clone();
        let src_sup_task = tokio::task::spawn_local(async move {
            while let Some(ctrl) = src_cmd_rx.recv().await {
                match ctrl {
                    Control::FreezeForHandover { reply, .. } => {
                        src_status_task.send_modify(|s| s.state = StrategyState::Paused);
                        let _ = reply.send(Ok(src_status_task.borrow().clone()));
                    }
                    Control::Lifecycle {
                        action: ControlAction::Stop,
                        reply,
                    } => {
                        src_status_task.send_modify(|s| s.state = StrategyState::Stopped);
                        let _ = reply.send(Ok(src_status_task.borrow().clone()));
                        break;
                    }
                    _ => {}
                }
            }
        });
        {
            let mut runs = supervisor.runs.lock().await;
            runs.entries.push_front(ManagedRun {
                started: 1,
                candle_interval: None,
                workdir: Some(workdir.path().to_path_buf()),
                epoch_gate: Arc::new(AtomicU64::new(1)),
                status: src_status_rx,
                telemetry: None,
                commands: src_cmd_tx,
                shutdown: None,
                supervisor: Some(src_sup_task),
            });
        }

        let ho_ok = supervisor
            .handover_with_options(
                &Default::default(),
                &src_run_id,
                "startup_order_then_quote_fault",
                None,
                Some(workdir.path()),
                Some(runner_bin),
                Some(Duration::from_secs(10)),
            )
            .await
            .unwrap();
        assert_eq!(ho_ok.from_run_id, src_run_id);

        // Resume replay so frames 2..5 advance after handover commits!
        jobs.handle_replay(&ReplayCommand::Resume).await.unwrap();

        // Wait for replay to finish all frames.
        for _ in 0..100 {
            let st = jobs
                .handle_replay(&ReplayCommand::Status { watch: false })
                .await
                .unwrap();
            if matches!(
                st.state,
                velo_command::protocol::ReplayState::Completed
                    | velo_command::protocol::ReplayState::Stopped
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Part A failed target MUST have never stepped and submitted ZERO orders!
        assert!(!failed_stepped.load(Ordering::SeqCst));
        let snap = jobs.latest_snapshot().await;
        assert!(
            snap.orders
                .iter()
                .all(|o| o.client_order_id.map(|c| c.to_string()).as_deref()
                    != Some("ATOMIC-COMMIT-FAIL-START")),
            "failed pre-commit target must submit 0 orders, got {:?}",
            snap.orders
        );
        // Part B atomically-committed target flushed its startup order cleanly post-handover!
        assert!(
            !snap.orders.is_empty(),
            "committed handover target must flush its startup order on subsequent frames"
        );
    }));
}

/// Host policy denies smart orders even for an uncooperative v2 peer.
#[test]
#[ignore]
fn helper_restricted_runner() {
    use std::io::Write;

    let endpoint_name = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint");
    let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token");
    let token = decode_token_hex(&token_hex).expect("token hex");
    let mut stream =
        connect_sync(&Endpoint::from_raw_name(endpoint_name).expect("endpoint")).expect("connect");
    stream.write_all(&token).expect("write token");
    let write_stream = stream.try_clone().expect("try_clone");
    let mut preface = [0; 2];
    std::io::Read::read_exact(&mut stream, &mut preface).unwrap();
    assert_eq!(preface, velo_command::strategy_wire::PREFACE);
    let mut reader = SyncWireReader::new(stream);
    let mut writer = SyncWireWriter::new(write_stream);

    writer
        .write_reply(&WireReply::Ready {
            callbacks: StrategyMarketCallbacks {
                quote: true,
                ..Default::default()
            },
            indicators: StrategyIndicatorSubscriptions::default(),
            execution_callbacks: true,
            param_schema: BTreeMap::new(),
            initial_params: BTreeMap::new(),
            commands: Vec::new(),
        })
        .expect("write Ready");

    match reader.read_request().expect("read Start") {
        Some(WireRequest::Start { session, .. }) => assert_eq!(session.tradable_indices, [0]),
        other => panic!("Expected Start, got {other:?}"),
    }

    // 3. Even if a misbehaving restricted peer sends Query(Algos) + Trade(Chase), host MUST
    //    reject both with `unsupported_capability` and zero DSL fallback!
    writer
        .write_reply(&WireReply::Query {
            id: 1,
            query: StrategyQuery::Algos { instrument: None },
        })
        .expect("send Algos query");
    match reader.read_request().expect("read QueryResult") {
        Some(WireRequest::QueryResult {
            id: 1,
            result: StrategyQueryResult::Error { error },
        }) => {
            assert_eq!(error.code, "unsupported_capability");
        }
        other => panic!("Expected unsupported_capability QueryResult, got {other:?}"),
    }

    writer
        .write_reply(&WireReply::Trade {
            id: 1,
            trade: StrategyTrade::Chase {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: nautilus_model::enums::OrderSide::Buy,
                amount: "0.01".into(),
                target: "50000".into(),
                duration_ms: None,
                repeg_threshold_ticks: None,
                reduce_only: false,
            },
            after: None,
        })
        .expect("send Chase trade");
    // Bypass the SDK and try to cancel orders on the observe-only role.
    writer
        .write_reply(&WireReply::Trade {
            id: 2,
            trade: StrategyTrade::CancelAll {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "ETH-USD-PERP.HYPERLIQUID",
                ),
            },
            after: None,
        })
        .unwrap();
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .expect("send Completed");

    match reader.read_request().expect("read TradeResult") {
        Some(WireRequest::TradeResult {
            id: 1,
            result: StrategyTradeResult::Error { error },
        }) => {
            assert_eq!(error.code, "unsupported_capability");
        }
        other => panic!("Expected unsupported_capability TradeResult, got {other:?}"),
    }
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .expect("send TradeResult Completed");
    match reader.read_request().unwrap() {
        Some(WireRequest::TradeResult {
            id: 2,
            result: StrategyTradeResult::Error { error },
        }) => assert_eq!(error.code, "unauthorized_instrument"),
        other => panic!("Expected observer denial, got {other:?}"),
    }
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .unwrap();

    assert_eq!(
        reader.read_request().expect("read Stop"),
        Some(WireRequest::Stop)
    );
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .expect("send Stop Completed");
    assert_eq!(
        reader.read_request().expect("read FinishStop"),
        Some(WireRequest::FinishStop)
    );
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .expect("send FinishStop Completed");
}

#[tokio::test]
async fn restricted_v2_host_rejects_smart_orders() {
    let endpoint = Endpoint::with_namespace(
        Environment::Paper,
        &format!("legacy-runner-cap-{}", std::process::id()),
    )
    .unwrap();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let token = [0x3Cu8; WIRE_TOKEN_BYTES];
    let exe = env::current_exe().unwrap();
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg("strategy_supervisor::tests::helper_restricted_runner")
        .arg("--ignored")
        .arg("--nocapture")
        .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
        .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let child = cmd.spawn().unwrap();

    let hs = complete_host_handshake(child, listener, token, None)
        .await
        .expect("handshake with restricted runner");
    let mut hs = hs;
    hs.smart_orders_allowed = false;

    let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
        crate::command::instrument().unwrap(),
    );
    let strategy_id = StrategyId::from("VELO-STRAT-legacy-peer");
    let epoch_gate = Arc::new(AtomicU64::new(1));
    let mut host = AsyncHost::from_handshake(
        hs,
        strategy_id,
        1,
        inst.clone(),
        SupervisorBackend::OfflinePaperFixture,
        1,
        epoch_gate,
    );
    assert!(!host.smart_orders_allowed);
    let _ = host
        .callback(WireRequest::Start {
            session: {
                let mut session = velo_command::strategy_wire::Session::all(inst.id());
                session
                    .instrument_table
                    .push(nautilus_model::identifiers::InstrumentId::from(
                        "ETH-USD-PERP.HYPERLIQUID",
                    ));
                session.subscriptions.push(session.subscriptions[0]);
                session.roles = vec![("target".into(), 0), ("leader".into(), 1)];
                session
            },
            bar_type: None,
            indicator_bars: BTreeMap::new(),
            bar_type_table: Vec::new(),
            initial_params: BTreeMap::new(),
        })
        .await
        .expect("Start callback succeeded with Algos rejected");

    // Chase trade must be immediately marked rejected with `unsupported_capability`!
    let idx = host
        .rejected_trade()
        .expect("Chase trade rejected locally on host");
    let (tid, err) = host.pop_rejected_trade(idx);
    assert_eq!(tid, 1);
    assert_eq!(err.code, "unsupported_capability");
    let _ = host
        .trade_result(tid, StrategyTradeResult::Error { error: err }, true)
        .await
        .expect("TradeResult delivered");
    let (id, err) =
        host.pop_rejected_trade(host.rejected_trade().expect("observer rejected by host"));
    assert_eq!(id, 2);
    assert_eq!(err.code, "unauthorized_instrument");
    host.trade_result(id, StrategyTradeResult::Error { error: err }, true)
        .await
        .unwrap();

    // Host must NEVER deliver SmartOrderUpdated events to a restricted runner!
    let so_ev = StrategyExecutionEvent::SmartOrderUpdated(Box::new(
        velo_command::strategy::SmartOrderEvent {
            strategy_id,
            instrument_id: inst.id(),
            parent: velo_command::protocol::SmartOrderSummary {
                parent_id: "ALGO-1".into(),
                kind: "chase".into(),
                account_id: "ACC".into(),
                instrument_id: inst.id().to_string(),
                side: nautilus_model::enums::OrderSide::Buy,
                reduce_only: false,
                status: "active".into(),
                total_qty: rust_decimal::Decimal::ONE,
                filled_qty: rust_decimal::Decimal::ZERO,
                remaining_qty: rust_decimal::Decimal::ONE,
                slice_index: 0,
                total_slices: None,
                price_bound: None,
                deadline_ms: None,
                active_child_id: None,
                seed: 1,
                owner_epoch: 1,
                run_epoch: 1,
                owner_strategy_id: Some(strategy_id.to_string()),
                created_at_ms: 1,
                updated_at_ms: 1,
                last_error: None,
            },
        },
    ));
    assert!(
        !host.should_deliver_exec_event(&so_ev),
        "SmartOrderUpdated MUST be suppressed for restricted runner"
    );

    let (_logs, stop_res) = host.stop(strategy_id, FuturesUnordered::new()).await;
    stop_res.expect("graceful stop with restricted runner");
}

#[test]
#[ignore = "spawned by replay_peer_without_smart_orders_capability_blocked_across_all_paths"]
fn helper_replay_peer_without_smart_orders_capability() {
    use std::io::Write;

    let endpoint_name = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
    let token = decode_token_hex(&env::var(STRATEGY_TOKEN_ENV).expect("token env")).unwrap();
    let mut stream =
        connect_sync(&Endpoint::from_raw_name(endpoint_name).expect("endpoint")).expect("connect");
    stream.write_all(&token).expect("write token");
    let write_stream = stream.try_clone().expect("try_clone");
    let mut preface = [0; 2];
    std::io::Read::read_exact(&mut stream, &mut preface).unwrap();
    assert_eq!(preface, velo_command::strategy_wire::PREFACE);
    let mut reader = SyncWireReader::new(stream);
    let mut writer = SyncWireWriter::new(write_stream);

    writer
        .write_reply(&WireReply::Ready {
            callbacks: StrategyMarketCallbacks {
                quote: true,
                ..Default::default()
            },
            indicators: StrategyIndicatorSubscriptions::default(),
            execution_callbacks: true,
            param_schema: BTreeMap::new(),
            initial_params: BTreeMap::new(),
            commands: vec![velo_command::strategy::StrategyCustomCommandSpec {
                name: "cmd_smart".into(),
                description: Some("emit smart + plain trades".into()),
                args: BTreeMap::new(),
            }],
        })
        .expect("write Ready");

    match reader.read_request().expect("read Start") {
        Some(WireRequest::Start { session, .. }) => assert_eq!(session.instrument_table.len(), 1),
        other => panic!("Expected Start, got {other:?}"),
    }
    writer
        .write_reply(&WireReply::Completed { logs: Vec::new() })
        .expect("Start Completed");

    // Helper: loop handling Quote, TradeResult, InvokeCommand, Execution, Stop, FinishStop.
    let mut rejected_ids: BTreeSet<u32> = BTreeSet::new();
    let mut ok_ids: BTreeSet<u32> = BTreeSet::new();
    loop {
        match reader.read_request().expect("read request") {
            Some(WireRequest::Quote(_)) => {
                // Emit initial Chase (1), plain Limit (10), and dependent plain Limit (11 after 10).
                writer
                    .write_reply(&WireReply::Trade {
                        id: 1,
                        trade: StrategyTrade::Chase {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: nautilus_model::enums::OrderSide::Buy,
                            amount: "0.01".into(),
                            target: "50000".into(),
                            duration_ms: None,
                            repeg_threshold_ticks: None,
                            reduce_only: false,
                        },
                        after: None,
                    })
                    .expect("send Chase 1");
                writer
                    .write_reply(&WireReply::Trade {
                        id: 10,
                        trade: StrategyTrade::Limit {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: nautilus_model::enums::OrderSide::Buy,
                            amount: "0.01".into(),
                            price: "50000".into(),
                            tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                            reduce_only: false,
                            tp: None,
                            sl: None,
                        },
                        after: None,
                    })
                    .expect("send Limit 10");
                writer
                    .write_reply(&WireReply::Trade {
                        id: 11,
                        trade: StrategyTrade::Limit {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: nautilus_model::enums::OrderSide::Buy,
                            amount: "0.01".into(),
                            price: "49900".into(),
                            tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                            reduce_only: false,
                            tp: None,
                            sl: None,
                        },
                        after: Some(10),
                    })
                    .expect("send Limit 11 after 10");
                writer
                    .write_reply(&WireReply::Completed { logs: Vec::new() })
                    .expect("Quote Completed");
            }
            Some(WireRequest::TradeResult { id, result }) => {
                match result {
                    StrategyTradeResult::Error { error } => {
                        assert_eq!(
                            error.code, "unsupported_capability",
                            "trade {id} must be rejected with unsupported_capability, got {error:?}"
                        );
                        rejected_ids.insert(id);
                        if id == 1 {
                            // Path 1: Consecutive follow-up Swarm (2) after first rejection!
                            writer
                                .write_reply(&WireReply::Trade {
                                    id: 2,
                                    trade: StrategyTrade::Swarm {
                                        instrument_id:
                                            nautilus_model::identifiers::InstrumentId::from(
                                                "BTC-USD-PERP.HYPERLIQUID",
                                            ),
                                        side: nautilus_model::enums::OrderSide::Buy,
                                        amount: "0.02".into(),
                                        slices: 2,
                                        irregular: false,
                                        seed: Some(7),
                                        duration_ms: Some(1_000),
                                        limit_price: None,
                                        reduce_only: false,
                                    },
                                    after: None,
                                })
                                .expect("send follow-up Swarm 2");
                        } else if id == 2 {
                            // Path 1 (nested): Follow-up LocalTwap (3), CancelAlgo (4), and Query(Algos)!
                            writer
                                .write_reply(&WireReply::Query {
                                    id: 99,
                                    query: StrategyQuery::Algos { instrument: None },
                                })
                                .expect("send Algos query");
                            match reader.read_request().expect("read Algos QueryResult") {
                                Some(WireRequest::QueryResult {
                                    id: 99,
                                    result: StrategyQueryResult::Error { error },
                                }) => {
                                    assert_eq!(error.code, "unsupported_capability");
                                }
                                other => {
                                    panic!("Expected unsupported_capability Algos, got {other:?}")
                                }
                            }
                            writer
                                .write_reply(&WireReply::Trade {
                                    id: 3,
                                    trade: StrategyTrade::LocalTwap {
                                        instrument_id:
                                            nautilus_model::identifiers::InstrumentId::from(
                                                "BTC-USD-PERP.HYPERLIQUID",
                                            ),
                                        side: nautilus_model::enums::OrderSide::Buy,
                                        amount: "0.02".into(),
                                        slices: 2,
                                        duration_ms: Some(1_000),
                                        limit_price: None,
                                        reduce_only: false,
                                    },
                                    after: None,
                                })
                                .expect("send follow-up LocalTwap 3");
                            writer
                                .write_reply(&WireReply::Trade {
                                    id: 4,
                                    trade: StrategyTrade::CancelAlgo {
                                        instrument_id:
                                            nautilus_model::identifiers::InstrumentId::from(
                                                "BTC-USD-PERP.HYPERLIQUID",
                                            ),
                                        parent_id: "ALGO-R1".into(),
                                    },
                                    after: None,
                                })
                                .expect("send follow-up CancelAlgo 4");
                        } else if id == 20 {
                            // Path 3 follow-up: Chase (23) emitted from custom-command rejection!
                            writer
                                .write_reply(&WireReply::Trade {
                                    id: 23,
                                    trade: StrategyTrade::Chase {
                                        instrument_id:
                                            nautilus_model::identifiers::InstrumentId::from(
                                                "BTC-USD-PERP.HYPERLIQUID",
                                            ),
                                        side: nautilus_model::enums::OrderSide::Buy,
                                        amount: "0.01".into(),
                                        target: "50000".into(),
                                        duration_ms: None,
                                        repeg_threshold_ticks: None,
                                        reduce_only: false,
                                    },
                                    after: None,
                                })
                                .expect("send follow-up Chase 23");
                        }
                    }
                    StrategyTradeResult::Ok {
                        dependency_succeeded,
                        ..
                    } => {
                        assert!(dependency_succeeded, "plain trade {id} must succeed");
                        ok_ids.insert(id);
                        if id == 10 {
                            // Path 2: Plain-trade settlement callback emitting Chase (12) + LocalTwap (13)!
                            writer
                                .write_reply(&WireReply::Trade {
                                    id: 12,
                                    trade: StrategyTrade::Chase {
                                        instrument_id:
                                            nautilus_model::identifiers::InstrumentId::from(
                                                "BTC-USD-PERP.HYPERLIQUID",
                                            ),
                                        side: nautilus_model::enums::OrderSide::Buy,
                                        amount: "0.01".into(),
                                        target: "50000".into(),
                                        duration_ms: None,
                                        repeg_threshold_ticks: None,
                                        reduce_only: false,
                                    },
                                    after: None,
                                })
                                .expect("send settlement Chase 12");
                            writer
                                .write_reply(&WireReply::Trade {
                                    id: 13,
                                    trade: StrategyTrade::LocalTwap {
                                        instrument_id:
                                            nautilus_model::identifiers::InstrumentId::from(
                                                "BTC-USD-PERP.HYPERLIQUID",
                                            ),
                                        side: nautilus_model::enums::OrderSide::Buy,
                                        amount: "0.02".into(),
                                        slices: 2,
                                        duration_ms: Some(1_000),
                                        limit_price: None,
                                        reduce_only: false,
                                    },
                                    after: None,
                                })
                                .expect("send settlement LocalTwap 13");
                        }
                    }
                }
                writer
                    .write_reply(&WireReply::Completed { logs: Vec::new() })
                    .expect("TradeResult Completed");
            }
            Some(WireRequest::InvokeCommand {
                command,
                allow_trades,
                ..
            }) => {
                assert_eq!(command, "cmd_smart");
                assert!(allow_trades);
                // Path 3: Custom command emitting Swarm (20), CancelAlgo (21), and plain Limit (22)!
                writer
                    .write_reply(&WireReply::Trade {
                        id: 20,
                        trade: StrategyTrade::Swarm {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: nautilus_model::enums::OrderSide::Buy,
                            amount: "0.02".into(),
                            slices: 2,
                            irregular: false,
                            seed: Some(9),
                            duration_ms: Some(1_000),
                            limit_price: None,
                            reduce_only: false,
                        },
                        after: None,
                    })
                    .expect("send cmd Swarm 20");
                writer
                    .write_reply(&WireReply::Trade {
                        id: 21,
                        trade: StrategyTrade::CancelAlgo {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            parent_id: "ALGO-R1".into(),
                        },
                        after: None,
                    })
                    .expect("send cmd CancelAlgo 21");
                writer
                    .write_reply(&WireReply::Trade {
                        id: 22,
                        trade: StrategyTrade::Limit {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: nautilus_model::enums::OrderSide::Buy,
                            amount: "0.01".into(),
                            price: "49800".into(),
                            tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                            reduce_only: false,
                            tp: None,
                            sl: None,
                        },
                        after: None,
                    })
                    .expect("send cmd Limit 22");
                writer
                    .write_reply(&WireReply::CommandCompleted {
                        data: serde_json::json!({"ok": true}),
                        logs: Vec::new(),
                    })
                    .expect("CommandCompleted");
            }
            Some(WireRequest::Execution(ev)) => {
                assert!(
                    !ev.is_smart_order_event(),
                    "SmartOrderUpdated MUST NEVER be delivered to undeclared-capability peer: {ev:?}"
                );
                writer
                    .write_reply(&WireReply::Completed { logs: Vec::new() })
                    .expect("Execution Completed");
            }
            Some(WireRequest::Stop) => {
                writer
                    .write_reply(&WireReply::Completed { logs: Vec::new() })
                    .expect("Stop Completed");
            }
            Some(WireRequest::FinishStop) => {
                assert_eq!(
                    rejected_ids,
                    BTreeSet::from([1, 2, 3, 4, 12, 13, 20, 21, 23]),
                    "every smart-order attempt across all 3 paths must have received unsupported_capability"
                );
                assert_eq!(
                    ok_ids,
                    BTreeSet::from([10, 11, 22]),
                    "plain trades and after dependency chain must have succeeded normally"
                );
                writer
                    .write_reply(&WireReply::Completed { logs: Vec::new() })
                    .expect("FinishStop Completed");
                break;
            }
            other => panic!("Unexpected request in replay capability peer: {other:?}"),
        }
    }
}

#[test]
fn replay_peer_without_smart_orders_capability_blocked_across_all_paths() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let endpoint = Endpoint::with_namespace(
        Environment::Replay,
        &format!("replay-cap-all-paths-{}", std::process::id()),
    )
    .unwrap();
    let token = [0x5Au8; WIRE_TOKEN_BYTES];
    let exe = env::current_exe().unwrap();

    let handshake = rt.block_on(async {
        let listener = LocalListener::bind(&endpoint).unwrap();
        let mut cmd = Command::new(exe);
        cmd.arg("--exact")
            .arg("strategy_supervisor::tests::helper_replay_peer_without_smart_orders_capability")
            .arg("--ignored")
            .arg("--nocapture")
            .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
            .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let child = cmd.spawn().unwrap();
        complete_host_handshake(child, listener, token, None)
            .await
            .expect("handshake with simulated replay peer")
    });
    let mut handshake = handshake;
    handshake.smart_orders_allowed = false;

    let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
        crate::command::instrument().unwrap(),
    );
    let inst_id = inst.id();
    let strategy_id = StrategyId::from("VELO-STRAT-replay-nocap");
    let (status_tx, _status_rx) = watch::channel(StrategyStatus {
        run_id: "run-nocap".into(),
        name: "nocap".into(),
        version: "v1".into(),
        state: StrategyState::Starting,
        run_epoch: 1,
        instrument_id: Some(inst_id),
        candle_interval: None,
        quotes_processed: 0,
        trades_processed: 0,
        book_updates_processed: 0,
        bars_processed: 0,
        market_events_dropped: 0,
        bars_dropped: 0,
        last_error: None,
        recent_logs: Vec::new(),
        param_version: 1,
        params: BTreeMap::new(),
        param_schema: BTreeMap::new(),
        commands: Vec::new(),
    });
    let paused = Arc::new(AtomicBool::new(false));
    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
    let staged = StagedStrategy {
        source: tempfile::NamedTempFile::new().unwrap(),
        indicators: None,
    };

    let (mut handler, _subs) =
        SubprocessBacktestStepHandler::finish_start_from_handshake_with_bars(
            staged,
            rt,
            handshake,
            strategy_id,
            inst.clone(),
            None,
            BTreeMap::new(),
            status_tx,
            paused,
            None,
            Some(ctrl_rx),
        )
        .expect("start replay handler");
    assert!(!handler.smart_orders_allowed());

    let mut cache = Cache::default();
    cache.add_instrument(inst.clone()).unwrap();
    let quote = nautilus_model::data::QuoteTick::new(
        inst_id,
        Price::from("50000.0"),
        Price::from("50010.0"),
        Quantity::from("5.0000"),
        Quantity::from("5.0000"),
        nautilus_core::UnixNanos::from(1_000_000_000u64),
        nautilus_core::UnixNanos::from(1_000_000_000u64),
    );
    cache.add_quote(quote).unwrap();

    // Step 1 (Path 1): Quote callback emits Chase(1) + Limit(10) + Limit(11 after 10);
    // follow-up rejections emit Swarm(2), Algos query, LocalTwap(3), CancelAlgo(4).
    let out1 = handler.on_step_with_cache(
        BacktestStepInput {
            ts_event_ns: 1_000_000_000,
            execution_events: Vec::new(),
            rejected_commands: Vec::new(),
            smart_order_outcomes: Vec::new(),
            book_deltas: None,
            quote: Some(quote),
            trade: None,
            bar: None,
        },
        &cache,
    );
    assert!(out1.faulted.is_none(), "step 1 faulted: {:?}", out1.faulted);
    assert_eq!(
        out1.commands.len(),
        1,
        "ONLY plain trade 10 may be planned (zero smart orders): {:?}",
        out1.commands
    );
    let cid10 = match &out1.commands[0] {
        BufferedStrategyCommand::SubmitOrder { order, .. } => order.client_order_id(),
        other => panic!("expected SubmitOrder for trade 10, got {other:?}"),
    };

    // Step 2 (Path 2): Settle plain trade 10 + inject a SmartOrderUpdated (must be suppressed!).
    // Settlement callback emits Chase(12) + LocalTwap(13) -> both blocked; dependent Limit(11) plans!
    let accepted10 = nautilus_model::events::OrderAccepted::new(
        TraderId::from("TRADER-001"),
        strategy_id,
        inst_id,
        cid10,
        nautilus_model::identifiers::VenueOrderId::from("V-10"),
        nautilus_model::identifiers::AccountId::from("HYPERLIQUID-001"),
        nautilus_core::UUID4::new(),
        nautilus_core::UnixNanos::from(2_000_000_000u64),
        nautilus_core::UnixNanos::from(2_000_000_000u64),
        false,
    );
    let so_ev = StrategyExecutionEvent::SmartOrderUpdated(Box::new(
        velo_command::strategy::SmartOrderEvent {
            strategy_id,
            instrument_id: inst_id,
            parent: velo_command::protocol::SmartOrderSummary {
                parent_id: "ALGO-R1".into(),
                kind: "chase".into(),
                account_id: "HYPERLIQUID-001".into(),
                instrument_id: inst_id.to_string(),
                side: nautilus_model::enums::OrderSide::Buy,
                reduce_only: false,
                status: "active".into(),
                total_qty: rust_decimal::Decimal::ONE,
                filled_qty: rust_decimal::Decimal::ZERO,
                remaining_qty: rust_decimal::Decimal::ONE,
                slice_index: 0,
                total_slices: None,
                price_bound: None,
                deadline_ms: None,
                active_child_id: None,
                seed: 1,
                owner_epoch: 1,
                run_epoch: 1,
                owner_strategy_id: Some(strategy_id.to_string()),
                created_at_ms: 1,
                updated_at_ms: 1,
                last_error: None,
            },
        },
    ));
    let out2 = handler.on_step_with_cache(
        BacktestStepInput {
            ts_event_ns: 2_000_000_000,
            execution_events: vec![StrategyExecutionEvent::OrderAccepted(accepted10), so_ev],
            rejected_commands: Vec::new(),
            smart_order_outcomes: Vec::new(),
            book_deltas: None,
            quote: None,
            trade: None,
            bar: None,
        },
        &cache,
    );
    assert!(out2.faulted.is_none(), "step 2 faulted: {:?}", out2.faulted);
    assert_eq!(
        out2.commands.len(),
        1,
        "ONLY dependent plain trade 11 may be planned (zero smart orders): {:?}",
        out2.commands
    );
    let cid11 = match &out2.commands[0] {
        BufferedStrategyCommand::SubmitOrder { order, .. } => order.client_order_id(),
        other => panic!("expected SubmitOrder for trade 11, got {other:?}"),
    };

    // Step 3 (Path 3): Custom command `cmd_smart` emits Swarm(20), CancelAlgo(21), Limit(22),
    // and follow-up Chase(23) on rejection -> only plain Limit(22) plans!
    let (cmd_reply_tx, cmd_reply_rx) = oneshot::channel();
    ctrl_tx
        .send(ReplayHostControl::InvokeCommand {
            command: "cmd_smart".into(),
            args: BTreeMap::new(),
            allow_trades: true,
            reply: Arc::new(std::sync::Mutex::new(Some(cmd_reply_tx))),
        })
        .unwrap();
    let out3 = handler.poll_controls(&cache, 3_000_000_000);
    assert!(
        out3.faulted.is_none(),
        "poll_controls faulted: {:?}",
        out3.faulted
    );
    let cmd_exec = cmd_reply_rx.blocking_recv().unwrap().expect("cmd_smart ok");
    assert_eq!(cmd_exec.command, "cmd_smart");
    assert_eq!(
        out3.commands.len(),
        1,
        "ONLY plain trade 22 from custom command may be planned (zero smart orders): {:?}",
        out3.commands
    );
    let cid22 = match &out3.commands[0] {
        BufferedStrategyCommand::SubmitOrder { order, .. } => order.client_order_id(),
        other => panic!("expected SubmitOrder for trade 22, got {other:?}"),
    };

    // Settle plain trades 11 and 22, then finish cleanly so the peer verifies all IDs!
    let accepted11 = nautilus_model::events::OrderAccepted::new(
        TraderId::from("TRADER-001"),
        strategy_id,
        inst_id,
        cid11,
        nautilus_model::identifiers::VenueOrderId::from("V-11"),
        nautilus_model::identifiers::AccountId::from("HYPERLIQUID-001"),
        nautilus_core::UUID4::new(),
        nautilus_core::UnixNanos::from(4_000_000_000u64),
        nautilus_core::UnixNanos::from(4_000_000_000u64),
        false,
    );
    let accepted22 = nautilus_model::events::OrderAccepted::new(
        TraderId::from("TRADER-001"),
        strategy_id,
        inst_id,
        cid22,
        nautilus_model::identifiers::VenueOrderId::from("V-22"),
        nautilus_model::identifiers::AccountId::from("HYPERLIQUID-001"),
        nautilus_core::UUID4::new(),
        nautilus_core::UnixNanos::from(4_000_000_000u64),
        nautilus_core::UnixNanos::from(4_000_000_000u64),
        false,
    );
    let out4 = handler.on_step_with_cache(
        BacktestStepInput {
            ts_event_ns: 4_000_000_000,
            execution_events: vec![
                StrategyExecutionEvent::OrderAccepted(accepted11),
                StrategyExecutionEvent::OrderAccepted(accepted22),
            ],
            rejected_commands: Vec::new(),
            smart_order_outcomes: Vec::new(),
            book_deltas: None,
            quote: None,
            trade: None,
            bar: None,
        },
        &cache,
    );
    assert!(out4.faulted.is_none());
    assert!(out4.commands.is_empty());

    handler.on_finish_with_context(Vec::new(), Vec::new());
}
