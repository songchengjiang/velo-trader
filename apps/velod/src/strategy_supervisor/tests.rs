use std::{
    collections::{BTreeMap, HashMap},
    env,
    ffi::OsString,
    io::{self, Write as _},
    path::Path,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};

use futures_util::FutureExt as _;
use nautilus_model::{
    data::Bar,
    identifiers::{InstrumentId, StrategyId},
    instruments::Instrument,
    types::{Price, Quantity},
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};
use velo_command::{
    dsl::StrategyCommand,
    ipc::{Endpoint, LocalListener, connect_sync},
    protocol::Environment,
    strategy::{
        SIMULATED_PENDING_TRADES, StrategyIndicatorSubscriptions, StrategyMarketCallbacks,
        StrategyState, StrategyStatus, StrategyTrade,
    },
    strategy_wire::{
        STRATEGY_ENDPOINT_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV, SyncWireReader,
        SyncWireWriter, WIRE_TOKEN_BYTES, WireReply, WireRequest, decode_token_hex,
    },
};
use velo_engine_core::strategy_staging::StagedStrategy;
use velod::bridge::{
    BacktestStepHandler, BacktestStepInput, BacktestStepOutput, BridgeMarketEvent,
    BridgeSubscriptions,
};

use crate::replay_manager::ReplayJobManager;

use super::{
    CALLBACK_TIMEOUT, SubprocessBacktestStepHandler, SupervisorBackend, VeloStrategySupervisor,
    execution::{execute_strategy_trade, offline_paper_fixture_default_quote},
    live_loop::MarketFeedStream,
    process::{
        build_strategy_host_command, collect_whitelisted_host_env, complete_host_handshake,
        generate_wire_token, next_strategy_endpoint,
    },
    registry::check_run_epoch,
};

#[test]
fn live_market_feed_prioritizes_bars_and_keeps_each_open_input_readable() {
    let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let bar = Bar::new(
        nautilus_model::data::BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"),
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
            run_epoch: 1,
        };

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

        let child_pid = timeout(Duration::from_secs(2), child_spawned_rx)
            .await
            .expect("child spawn timeout")
            .unwrap();
        assert_ne!(child_pid, 0);
        tokio::time::sleep(Duration::from_millis(100)).await;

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
        })
        .expect("send Ready");

    assert!(matches!(
        reader.read_request().expect("read Start"),
        Some(WireRequest::Start { .. })
    ));
    std::fs::write(&marker_path, "entered_on_start").expect("write marker");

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

        gate.store(2, Ordering::Release);
        let err = check_run_epoch(1, &gate).unwrap_err();
        assert_eq!(err.code, "stale_run_epoch");
        assert!(err.message.contains("stale run_epoch 1"), "{}", err.message);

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
