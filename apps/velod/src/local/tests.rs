use rust_decimal::Decimal;
use tokio::{io::AsyncWriteExt, task::LocalSet, time::advance};
use velo_command::{
    command::Command,
    ipc::{Endpoint, connect},
};
use velo_venues::HyperliquidAdapter;

use super::*;
use crate::reporting::Reporter;

fn command_request(expression: impl AsRef<str>) -> IpcRequest {
    IpcRequest::Command(Request {
        command: Command::parse_repl(expression.as_ref()).unwrap(),
        instrument: None,
        project_scoped: false,
    })
}

fn paper_info() -> DaemonInfo {
    DaemonInfo {
        daemon_kind: velo_command::protocol::DaemonKind::Velod,
        daemon_version: env!("CARGO_PKG_VERSION").into(),
        ipc_schema_version: velo_command::protocol::IPC_SCHEMA_VERSION,
        engine_parity_version: velo_command::protocol::ENGINE_PARITY_VERSION,
        sdk_version: velo_command::sdk_assets::SDK_VERSION.into(),
        sdk_sha256: velo_command::sdk_assets::SDK_SHA256.clone(),
        capabilities: Vec::new(),
        server_instance_id: None,
        active_jobs: None,
        pid: std::process::id(),
        environment: Environment::Paper,
        execute_enabled: false,
        offline: false,
        book_feed: "l2Book".into(),
        log_path: Some("velod-paper.log".into()),
        max_order_notional: None,
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        max_order_submit_rate: Some("100/00:00:01".into()),
        max_order_modify_rate: Some("100/00:00:01".into()),
        perp_dexes: None,
        ws_action_inflight: None,
        dms_timeout_secs: None,
    }
}

#[tokio::test(start_paused = true)]
async fn close_observes_disconnect_before_a_slow_verification_can_submit() {
    let (client, stream) = tokio::io::duplex(512);
    let incoming = RefCell::new(Incoming::new(stream));
    let run = supervise_close(&incoming, |mut cancel| async move {
        tokio::time::timeout(
            velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET,
            cancel.changed(),
        )
        .await
        .unwrap()
        .unwrap();
        *cancel.borrow()
    });
    tokio::pin!(run);
    assert!(futures::poll!(&mut run).is_pending());
    advance(Duration::from_secs(25)).await;
    drop(client);
    assert!(run.await);
    assert!(incoming.borrow().closed);
}

#[tokio::test(start_paused = true)]
async fn stalled_header_disconnects_and_releases_the_connection_slot() {
    let (mut client, stream) = tokio::io::duplex(512);
    let slots = Semaphore::new(1);
    let reporter = Reporter::start().unwrap();
    let server = async {
        let _slot = slots.try_acquire().unwrap();
        let (_accepting, stopped) = watch::channel(());
        serve(
            stream,
            Environment::Paper,
            &LocalBackend::OfflinePaperFixture,
            &reporter.sender(),
            &Rc::new(VeloStrategySupervisor::new(
                SupervisorBackend::OfflinePaperFixture,
            )),
            &RefCell::new(paper_info()),
            &Semaphore::new(1),
            watch::channel(false).0,
            stopped,
        )
        .await;
    };
    tokio::pin!(server);
    client.write_all(&[12, 0, 0, 0]).await.unwrap();
    assert!(futures::poll!(&mut server).is_pending());
    assert_eq!(slots.available_permits(), 0);
    advance(FRAME_TIMEOUT).await;
    assert!(futures::poll!(&mut server).is_ready());
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    assert!(slots.try_acquire().is_ok());
}

#[tokio::test(start_paused = true)]
async fn header_and_trickling_body_share_the_first_byte_deadline() {
    let (mut client, mut stream) = tokio::io::duplex(512);
    let mut bytes = Vec::new();
    write_frame(&mut bytes, &command_request("query instruments"))
        .await
        .unwrap();
    let frame = read_request(&mut stream);
    tokio::pin!(frame);
    client.write_all(&bytes[..1]).await.unwrap();
    assert!(futures::poll!(&mut frame).is_pending());
    advance(FRAME_TIMEOUT / 2).await;
    client.write_all(&bytes[1..9]).await.unwrap();
    assert!(futures::poll!(&mut frame).is_pending());
    advance(FRAME_TIMEOUT / 4).await;
    client.write_all(&bytes[9..10]).await.unwrap();
    assert!(futures::poll!(&mut frame).is_pending());
    advance(FRAME_TIMEOUT / 4).await;
    assert!(matches!(
        futures::poll!(&mut frame),
        std::task::Poll::Ready(Ok(None))
    ));
}

#[tokio::test(start_paused = true)]
async fn persistent_connections_can_idle_before_each_frame() {
    let (mut client, mut stream) = tokio::io::duplex(512);
    for _ in 0..2 {
        let frame = read_request(&mut stream);
        tokio::pin!(frame);
        assert!(futures::poll!(&mut frame).is_pending());
        advance(FRAME_TIMEOUT * 10).await;
        write_frame(
            &mut client,
            &IpcRequest::Control(ControlRequest::DaemonInfo),
        )
        .await
        .unwrap();
        assert!(matches!(
            frame.await.unwrap(),
            Some(IpcRequest::Control(ControlRequest::DaemonInfo))
        ));
    }
}

#[tokio::test]
async fn trigger_orders_require_an_explicit_or_selected_instrument() {
    let supervisor = Rc::new(VeloStrategySupervisor::new(
        SupervisorBackend::OfflinePaperFixture,
    ));
    for kind in ["stop", "take"] {
        for (suffix, selected) in [("", None), (" -s BTC", None), ("", Some("BTC"))] {
            let expr = format!("{kind} sell 50000 --amount 0.001{suffix}");
            let IpcRequest::Command(mut request) = command_request(&expr) else {
                unreachable!()
            };
            request.instrument = selected.map(str::to_owned);
            let reply = dispatch_request(
                request,
                Environment::Paper,
                &LocalBackend::OfflinePaperFixture,
                &supervisor,
                &mut None,
                None,
            )
            .await;
            if selected.is_none() && suffix.is_empty() {
                assert_eq!(reply.unwrap_err().code, "instrument_required", "{expr}");
            } else {
                reply.unwrap();
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn daemon_info_and_shutdown_succeed_under_32_occupied_command_permits_without_starvation() {
    LocalSet::new()
        .run_until(async {
            let reporter = Reporter::start().unwrap();
            let reports = reporter.sender();
            let environment = Environment::Paper;
            let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
            let _saturated = permits.acquire_many(MAX_CONNECTIONS as u32).await.unwrap();
            let endpoint = Endpoint::with_namespace(
                environment,
                &format!("local-saturate-32-{}", std::process::id()),
            )
            .unwrap();
            let mut listener = LocalListener::bind(&endpoint).unwrap();
            let expected_info = paper_info();

            let (shutdown, mut ack_rx) = watch::channel(false);
            let (_accepting, stopped) = watch::channel(());
            let server = tokio::task::spawn_local({
                let permits = permits.clone();
                let info = RefCell::new(expected_info.clone());
                async move {
                    let supervisor = Rc::new(VeloStrategySupervisor::new(
                        SupervisorBackend::OfflinePaperFixture,
                    ));
                    for _ in 0..MAX_CONTROL_CONNECTIONS + 6 {
                        let stream = listener.accept().await.unwrap();
                        serve(
                            stream,
                            environment,
                            &LocalBackend::OfflinePaperFixture,
                            &reports,
                            &supervisor,
                            &info,
                            &permits,
                            shutdown.clone(),
                            stopped.clone(),
                        )
                        .await;
                    }
                }
            });
            for _ in 0..(MAX_CONTROL_CONNECTIONS + 4) {
                let mut overflow = connect(&endpoint).await.unwrap();
                write_frame(&mut overflow, &command_request("query instruments"))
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
            drop(info_client);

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

            ack_rx.changed().await.unwrap();
            assert!(*ack_rx.borrow());
            timeout(FRAME_TIMEOUT, server).await.unwrap().unwrap();
        })
        .await;
}

#[test]
fn effective_daemon_info_reads_live_risk_gate_settings() {
    let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let venue = HyperliquidAdapter::venue_id();
    let host = velod::live_host::LiveNodeHost::build_paper_with_rates(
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
        daemon_kind: velo_command::protocol::DaemonKind::Velod,
        daemon_version: env!("CARGO_PKG_VERSION").into(),
        ipc_schema_version: velo_command::protocol::IPC_SCHEMA_VERSION,
        engine_parity_version: velo_command::protocol::ENGINE_PARITY_VERSION,
        sdk_version: velo_command::sdk_assets::SDK_VERSION.into(),
        sdk_sha256: velo_command::sdk_assets::SDK_SHA256.clone(),
        capabilities: Vec::new(),
        server_instance_id: None,
        active_jobs: None,
        pid: 123,
        environment: Environment::Paper,
        execute_enabled: false,
        offline: true,
        book_feed: "l2Book".into(),
        log_path: None,
        max_order_notional: None,
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        max_order_submit_rate: Some("100/00:00:01".into()),
        max_order_modify_rate: Some("100/00:00:01".into()),
        perp_dexes: None,
        ws_action_inflight: None,
        dms_timeout_secs: None,
    });
    let effective = effective_daemon_info(
        &base,
        &LocalBackend::Live {
            state: new_shared_live_state(host.ctx.clone(), true, Some(24)),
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
}

fn with_readonly_host<F, Fut>(test: F)
where
    F: FnOnce(LiveNodeContext) -> Fut,
    Fut: Future<Output = ()>,
{
    use nautilus_model::identifiers::{AccountId, TraderId};

    let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&runtime, async {
        let host = velod::live_host::LiveNodeHost::build_offline_live_for_test(
            TraderId::from("TRADER-TESTNET"),
            HyperliquidAdapter::venue_id(),
            AccountId::from("HYPERLIQUID-001"),
            false,
            None,
            None,
            None,
            false,
            None,
            None,
            None,
        )
        .unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(5))
            .await
            .unwrap();
        test(ctx).await;
        hosted.stop_and_dispose().await.unwrap();
    });
}

#[test]
fn use_shares_streams_across_sessions_and_releases_them_on_switch_clear_and_disconnect() {
    with_readonly_host(|ctx| async move {
        let environment = Environment::Testnet;
        let state = new_shared_live_state(ctx.clone(), false, None);
        let backend = LocalBackend::Live {
            state: state.clone(),
        };
        let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Live {
            environment,
            state,
        }));
        let send =
            async |selection: &mut Option<Rc<ManualMarket>>, expr: &str, symbol: Option<&str>| {
                let IpcRequest::Command(mut request) = command_request(expr) else {
                    unreachable!()
                };
                request.instrument = symbol.map(str::to_owned);
                dispatch_request(request, environment, &backend, &supervisor, selection, None).await
            };
        let (mut first, mut second) = (None, None);
        for expr in [
            "query status",
            "query twap 42 -s BTC",
            "query positions",
            "query risk",
            "resume",
        ] {
            let _ = send(&mut first, expr, Some("BTC")).await;
            assert!(first.is_none(), "unexpected market subscription for {expr}");
        }
        send(&mut first, "use BTC", None).await.unwrap();
        let btc = Rc::downgrade(first.as_ref().unwrap());
        send(&mut first, "use btc", Some("BTC")).await.unwrap();
        send(&mut second, "use BTC", None).await.unwrap();
        assert_eq!(btc.strong_count(), 2);
        assert_eq!(
            send(&mut first, "use missing", Some("BTC"))
                .await
                .unwrap_err()
                .code,
            "unknown_instrument"
        );
        assert_eq!(btc.strong_count(), 2);
        send(&mut first, "use ETH", Some("BTC")).await.unwrap();
        let eth = Rc::downgrade(first.as_ref().unwrap());
        assert_eq!(btc.strong_count(), 1);
        for (expr, symbol) in [("query instrument BTC", "BTC"), ("query instrument", "ETH")] {
            let (_, result) = send(&mut first, expr, None).await.unwrap();
            let Some(ExchangeResult::Instrument(info)) = result.exchange else {
                panic!("{expr}")
            };
            assert_eq!(info.symbol, symbol);
        }
        send(&mut second, "use --clear", Some("BTC")).await.unwrap();
        assert!(second.is_none());
        assert!(btc.upgrade().is_none());
        // A CLI reconnect includes its current selection in the next request.
        send(&mut second, "query instrument", Some("ETH"))
            .await
            .unwrap();
        assert_eq!(eth.strong_count(), 2);
        drop(first);
        assert_eq!(eth.strong_count(), 1);
        drop(second);
        assert!(eth.upgrade().is_none());
    });
}

#[test]
fn readonly_instrument_query_prefers_its_symbol_to_session_selection() {
    with_readonly_host(|ctx| async move {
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
            let command = CommandResult {
                command: Command::parse_repl(expr).unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: None,
            };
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
    });
}
