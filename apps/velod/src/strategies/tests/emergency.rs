use std::{collections::BTreeMap, rc::Rc, sync::atomic::Ordering, time::Duration};

use futures_util::{FutureExt, SinkExt, StreamExt};
use nautilus_common::msgbus::{publish_quote, switchboard::get_quotes_topic};
use nautilus_model::{
    data::QuoteTick,
    identifiers::{InstrumentId, StrategyId, TraderId, Venue},
    orders::Order,
    types::{Money, Price},
};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, protocol::Role},
};
use velo_command::{
    command::{Command, StratCmd},
    protocol::{CommandError, Environment, NukeTaskState},
    strategy::{StrategyQueryResult, StrategyState, StrategyStatus},
};
use velo_strategy_step::{Session, StepReply, StepRequest};
use velod::{
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeContext, LiveNodeHost},
    nuke_manager::{EmergencyStopParticipant, execute_kill_switch},
};

use crate::{
    local::new_shared_live_state,
    strategies::{
        SupervisorBackend, VeloStrategySupervisor, driver::spawn_strategy_for_run,
        registry::check_run_epoch,
    },
};

fn start(dir: &tempfile::TempDir, name: &str) -> StratCmd {
    StratCmd::Start {
        artifact: None,
        expected_ipc_schema_version: Some(1),
        expected_engine_parity_version: Some(1),
        expected_sdk_sha256: Some(velo_command::sdk_assets::SDK_SHA256.clone()),
        decision_log: Default::default(),
        decision_sample: 1,
        log_level: Default::default(),
        prebuilt: false,
        bundle: Some(Box::new(velo_command::test_project::bundle(
            dir.path().join("strategies").join(name),
        ))),
        name: name.into(),
        symbol: Some("BTC".into()),
        bind: vec![],
        candle: None,
        bar_source: None,
        params: vec![],
    }
}

#[tokio::test]
async fn emergency_freeze_fences_starts_before_the_registry_has_a_status() {
    let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("strategies")).unwrap();
    velo_command::test_project::write_test_strategy_project(
        dir.path().join("strategies/starting"),
        "while (true) {}",
    )
    .unwrap();
    let mut cmd = start(&dir, "starting");
    if let StratCmd::Start { params, .. } = &mut cmd {
        params.push("size=1".parse().unwrap()); // forces the pre-launch probe
    }
    let mut launch = Box::pin(supervisor.handle(&cmd, None, false));
    assert!(futures_util::poll!(&mut launch).is_pending());
    assert!(supervisor.runs.borrow().entries.is_empty());
    let freeze = supervisor
        .freeze_and_cancel_pending()
        .now_or_never()
        .unwrap();
    assert_eq!(freeze.frozen_count, 1);
    assert_eq!(launch.await.unwrap_err().code, "strategy_start_cancelled");
    assert_eq!(supervisor.freeze_and_cancel_pending().await.frozen_count, 0);
}

#[tokio::test]
async fn emergency_cancel_interrupts_an_active_isolate_before_its_watchdog_timeout() {
    check_driver_interruption(false).await;
}

#[tokio::test]
async fn emergency_during_on_stop_interrupts_v8_and_observes_worker_exit() {
    check_driver_interruption(true).await;
}

fn driver_start() -> StepRequest {
    StepRequest::Start {
        session: Session::all("BTC-USD-PERP.HYPERLIQUID".into()),
        market: Box::default(),
        bar_type: None,
        indicator_bars: BTreeMap::new(),
        bar_type_table: vec![],
        initial_params: BTreeMap::new(),
    }
}

async fn check_driver_interruption(stopping: bool) {
    let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
    let run = supervisor.runs.borrow_mut().register().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("worker");
    velo_command::test_project::write_test_strategy_project(
        &root,
        "export default { HOOK(ctx) { ctx.query.risk(); while(true) {} } };"
            .replace("HOOK", if stopping { "on_stop" } else { "on_start" }),
    )
    .unwrap();
    let mut driver = spawn_strategy_for_run(
        &velo_command::test_project::bundle(root).path,
        None,
        8,
        &run.id,
        run.stop.clone(),
    )
    .await
    .unwrap()
    .driver;
    driver.send(driver_start(), run.generation, 1).unwrap();
    if stopping {
        assert!(matches!(
            driver.receive().await.unwrap(),
            StepReply::StepDone { .. }
        ));
        driver.send(StepRequest::Stop, run.generation, 1).unwrap();
    }
    // The query is a barrier proving that the selected callback has entered V8.
    let StepReply::Query { id, .. } = driver.receive().await.unwrap() else {
        panic!("expected risk query")
    };
    driver
        .send(
            StepRequest::QueryResult {
                id,
                result: StrategyQueryResult::Ok {
                    data: serde_json::json!({}),
                },
            },
            run.generation,
            1,
        )
        .unwrap();
    let freeze = supervisor
        .freeze_and_cancel_pending()
        .now_or_never()
        .unwrap();
    assert_eq!(freeze.frozen_ids.as_slice(), std::slice::from_ref(&run.id));
    assert!(check_run_epoch(run.generation, &run.gate).is_err());
    assert!(run.stop.load(Ordering::Acquire));
    // Verify cancellation by its reason, without depending on CI scheduling.
    let reply = timeout(Duration::from_secs(3), driver.receive())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(&reply, StepReply::Failed { message } if message.contains("cancelled")),
        "{reply:?}"
    );
    timeout(Duration::from_secs(3), driver.exit)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn worker_exit_error_after_finish_stop_reaches_the_host_caller() {
    use crate::strategies::async_host::AsyncHost;
    use nautilus_model::instruments::InstrumentAny;
    let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
    let run = supervisor.runs.borrow_mut().register().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("worker");
    velo_command::test_project::write_test_strategy_project(
        &root,
        "export default { on_stop(ctx) {ctx.log('completed')} };",
    )
    .unwrap();
    let ready = spawn_strategy_for_run(
        &velo_command::test_project::bundle(root).path,
        None,
        8,
        &run.id,
        run.stop.clone(),
    )
    .await
    .unwrap();
    let mut host = AsyncHost::from_handshake(
        ready,
        run.strategy_id(),
        vec![InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        )],
        supervisor.backend.clone(),
        run.generation,
        run.gate.clone(),
        Default::default(),
    );
    host.callback(driver_start()).await.unwrap();
    // Keep the real callback protocol. Replace only the final thread result.
    let (tx, exit) = tokio::sync::oneshot::channel();
    let real_exit = std::mem::replace(&mut host.driver.exit, exit);
    tx.send(Err("injected abnormal exit".to_owned())).unwrap();
    let (logs, result) = host.stop().await;
    assert_eq!(logs, ["completed"]);
    assert_eq!(result.unwrap_err().to_string(), "injected abnormal exit");
    timeout(WAIT, real_exit).await.unwrap().unwrap().unwrap();
}

// Real WebSocket framing with a deliberately small in-memory transport. The
// same LocalSet drains frames, drives the node and handles operator commands.
async fn quote_burst(quote: QuoteTick, count: usize) {
    let (server, client) = tokio::io::duplex(512);
    let mut sender = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    let mut receiver = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let topic = get_quotes_topic(quote.instrument_id);
    tokio::join!(
        async {
            let frame = Message::Binary(serde_json::to_vec(&quote).unwrap().into());
            for _ in 0..count {
                sender.send(frame.clone()).await.unwrap();
            }
        },
        async {
            for _ in 0..count {
                let frame = receiver.next().await.unwrap().unwrap();
                publish_quote(
                    topic,
                    &serde_json::from_slice(frame.into_data().as_ref()).unwrap(),
                );
            }
        }
    );
}

#[test]
fn paper_nuke_cancels_manual_orders_during_quote_burst_with_a_wedged_strategy() {
    exercise_paper_fault(false);
}

#[test]
fn paper_heap_pressure_spares_healthy_quotes_and_manual_orders() {
    exercise_paper_fault(true);
}

fn exercise_paper_fault(oom: bool) {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&rt, async {
        let dir = tempfile::tempdir().unwrap();
        let scripts = dir.path().join("strategies");
        std::fs::create_dir(&scripts).unwrap();
        velo_command::test_project::write_test_strategy_project(scripts.join("healthy"), "export default { on_quote() {}, on_stop() { throw Error('nuke must bypass on_stop'); } };").unwrap();
        let faulty = if oom {
            "const sink = []; export default { on_quote() { while(true) { sink.push(new Array(262144).fill('payload')); } } };"
        } else {
            "export default { on_quote(ctx) { ctx.trade.market({side:'BUY',amount:'0.01'}); while(true) {} } };"
        };
        velo_command::test_project::write_test_strategy_project(scripts.join("wedged"), faulty).unwrap();
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-EMERGENCY"), Venue::from("HYPERLIQUID"),
            Money::from("100000 USDC"), true, None, None, None,
        ).unwrap();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let quote = timeout(Duration::from_secs(3), async {
                loop {
                    if let Some(q) = ctx.node.cache.borrow().quote(&id).copied() { break q; }
                    sleep(Duration::from_millis(5)).await;
                }
            }).await?;
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Paper,
                state: new_shared_live_state(ctx.clone(), true, None),
            }));
            ctx.register_emergency_participant(Rc::downgrade(&supervisor) as std::rc::Weak<dyn EmergencyStopParticipant>);
            for name in ["healthy", "wedged"] {
                supervisor.handle(&start(&dir,name), None, false).await.unwrap();
                let mut state = supervisor.runs.borrow().entries[0].status.clone();
                let ready = timeout(Duration::from_secs(5), state.wait_for(|s| s.state != StrategyState::Starting)).await??;
                assert_eq!(ready.state, StrategyState::Running, "{ready:?}");
            }
            let healthy = supervisor.runs.borrow().entries[1].counters.clone().unwrap();
            let mut faulty = supervisor.runs.borrow().entries[0].status.clone();
            let before = healthy.quotes_processed.load(Ordering::Relaxed);
            let manual = Command::parse_repl("limit buy 0.01 49000").unwrap();
            let ((), buy) = tokio::join!(quote_burst(quote, 128), ctx.execute_manual_command(&manual, Some("BTC")));
            buy.unwrap();
            timeout(Duration::from_secs(3), async {
                while healthy.quotes_processed.load(Ordering::Relaxed) < before + 128 {
                    tokio::task::yield_now().await;
                }
            }).await?;
            if oom {
                let status = timeout(Duration::from_secs(3), faulty.wait_for(|s| s.state == StrategyState::Faulted)).await??;
                assert!(status.last_error.as_deref().is_some_and(|msg| msg.contains("heap") || msg.contains("OOM")), "{status:?}");
                assert_eq!(supervisor.runs.borrow().entries[1].status.borrow().state, StrategyState::Running);
                assert_eq!(ctx.node.cache.borrow().orders_open(None, None, None, None, None).len(), 1);
            }
            let ((), report) = tokio::join!(quote_burst(quote, 128), execute_kill_switch(&ctx, None, true));
            let report = report.unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.frozen_participants[0].frozen_count, if oom { 1 } else { 2 });
            assert_eq!(report.canceled_orders.len(), 1);
            assert!(report.close_attempts.is_empty());
            assert!(ctx.node.cache.borrow().orders_open(None, None, None, None, None).is_empty());
            timeout(Duration::from_secs(3), async {
                while supervisor.runs.borrow().entries.len() > usize::from(oom) {
                    tokio::task::yield_now().await;
                }
            }).await?;
            Ok(())
        }).await.unwrap();
    });
}

const STOP_THROW: &str = "throw Error('cross stop')";
const STOP_HANG: &str = "ctx.query.risk(); while (true) {}";
const WAIT: Duration = Duration::from_secs(7);

struct StopFixture {
    ctx: LiveNodeContext,
    supervisor: Rc<VeloStrategySupervisor>,
    quote: QuoteTick,
    target: StrategyId,
    peer: StrategyId,
    state: watch::Receiver<StrategyStatus>,
    peer_state: watch::Receiver<StrategyStatus>,
}

impl StopFixture {
    fn owners(&self) -> Vec<StrategyId> {
        let mut owners: Vec<_> = self
            .ctx
            .node
            .cache
            .borrow()
            .orders_open(None, None, None, None, None)
            .into_iter()
            .map(|order| order.strategy_id())
            .collect();
        owners.sort();
        owners
    }

    fn expected(&self, include_target: bool) -> Vec<StrategyId> {
        let mut ids = vec![self.peer, StrategyId::from("VELO-MANUAL-001")];
        if include_target {
            ids.push(self.target);
        }
        ids.sort();
        ids
    }

    async fn stop(&self) -> Result<Vec<StrategyStatus>, CommandError> {
        let target = self.state.borrow().run_id.clone();
        self.supervisor
            .handle(&StratCmd::Stop { target }, None, false)
            .await
    }

    fn assert_fault(&self, reply: Option<CommandError>) -> String {
        let status = self.state.borrow();
        assert_eq!(status.state, StrategyState::Faulted, "{status:?}");
        let message = status.last_error.clone().unwrap();
        assert!(
            message.contains(&format!(
                "{} generation {}: 1 order(s) awaiting terminal confirmation",
                self.target, status.run_epoch
            )),
            "{message}"
        );
        if let Some(err) = reply {
            assert_eq!(err.code, "strategy_stop_failed");
            assert_eq!(err.message, message);
        }
        message
    }

    async fn assert_cleaned(&self) {
        let expected = self.expected(false);
        timeout(WAIT, async {
            while self.owners() != expected
                || self.ctx.recovery_status().unverified_fault_orders != 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            self.ctx
                .node
                .controller
                .borrow()
                .start_strategy(&self.target)
                .is_err()
        );
    }

    // A risk query proves that the intentionally wedged callback has actually
    // entered V8 before the competing operation is allowed to run.
    async fn wait_for_query(&self) {
        let telemetry = self.supervisor.runs.borrow().entries[0]
            .telemetry
            .clone()
            .unwrap();
        while telemetry.metrics.snapshot().latency["cold_query"].count == 0 {
            tokio::task::yield_now().await;
        }
    }

    async fn during_stop(&self, interrupt: impl AsyncFnOnce()) -> CommandError {
        let (reply, ()) = tokio::join!(self.stop(), async {
            self.wait_for_query().await;
            interrupt().await;
        });
        reply.unwrap_err()
    }
}

fn with_paper_node(exercise: impl AsyncFnOnce(LiveNodeContext, QuoteTick) -> anyhow::Result<()>) {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&rt, async {
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-EMERGENCY"),
            Venue::from("HYPERLIQUID"),
            Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(WAIT).await?;
            let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let quote = timeout(WAIT, async {
                loop {
                    if let Some(q) = ctx.node.cache.borrow().quote(&btc).copied() {
                        break q;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            timeout(WAIT, exercise(ctx, quote)).await??;
            Ok(())
        })
        .await
        .unwrap();
    });
}

fn with_stop_orders(on_stop: &str, exercise: impl AsyncFnOnce(StopFixture)) {
    with_paper_node(async |ctx, quote| {
        let dir = tempfile::tempdir().unwrap();
        let scripts = dir.path().join("strategies");
        std::fs::create_dir(&scripts).unwrap();
        let source = r#"
            let placed = false;
            export default {
                on_quote(ctx, q) {
                    if (placed) { ON_QUOTE return; }
                    placed = true;
                    ctx.trade.limit({side:'BUY', price:'49000', amount:'0.01', tif:'gtc'});
                },
                on_stop(ctx) { ON_STOP }
            };
        "#;
        velo_command::test_project::write_test_strategy_project(
            scripts.join("peer"),
            source.replace("ON_QUOTE", "").replace("ON_STOP", ""),
        )
        .unwrap();
        velo_command::test_project::write_test_strategy_project(
            scripts.join("crossstop"),
            source
                .replace(
                    "ON_QUOTE",
                    "if (Number(q.bid_price) === 49998) throw Error('cross quote');
                     if (Number(q.bid_price) === 49997) { ctx.query.risk(); while (true) {} }",
                )
                .replace("ON_STOP", on_stop),
        )
        .unwrap();
        let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Live {
            environment: Environment::Paper,
            state: new_shared_live_state(ctx.clone(), true, None),
        }));
        ctx.register_emergency_participant(
            Rc::downgrade(&supervisor) as std::rc::Weak<dyn EmergencyStopParticipant>
        );
        let launch = async |name: &str| {
            supervisor
                .handle(&start(&dir, name), None, false)
                .await
                .unwrap();
            let mut state = supervisor.runs.borrow().entries[0].status.clone();
            let ready = state
                .wait_for(|s| s.state != StrategyState::Starting)
                .await
                .unwrap();
            assert_eq!(ready.state, StrategyState::Running, "{ready:?}");
            let id = StrategyId::from(format!("VELO-STRAT-{}", ready.run_id).as_str());
            drop(ready);
            (id, state)
        };
        let (peer, peer_state) = timeout(WAIT, launch("peer")).await?;
        let (target, state) = timeout(WAIT, launch("crossstop")).await?;
        quote_burst(quote, 1).await;
        let manual = Command::parse_repl("limit buy 0.01 48000").unwrap();
        ctx.execute_manual_command(&manual, Some("BTC"))
            .await
            .unwrap();
        let fixture = StopFixture {
            ctx,
            supervisor: supervisor.clone(),
            quote,
            target,
            peer,
            state,
            peer_state,
        };
        timeout(WAIT, async {
            while fixture.owners() != fixture.expected(true) {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        timeout(WAIT, exercise(fixture)).await?;
        supervisor.shutdown().await;
        Ok(())
    });
}

#[test]
fn cross_stop_ok() {
    with_stop_orders("", async |f| {
        assert_eq!(f.stop().await.unwrap()[0].state, StrategyState::Stopped);
        assert_eq!(f.owners(), f.expected(true));
        assert_eq!(f.ctx.recovery_status().unverified_fault_orders, 0);
    });
}

#[test]
fn cross_stop_throw() {
    with_stop_orders(STOP_THROW, async |f| {
        let err = f.stop().await.unwrap_err();
        assert!(f.assert_fault(Some(err)).contains("cross stop"));
        f.assert_cleaned().await;
        assert_eq!(f.peer_state.borrow().state, StrategyState::Running);
    });
}

#[test]
fn cross_stop_timeout() {
    with_stop_orders(STOP_HANG, async |f| {
        let err = f.stop().await.unwrap_err();
        let cause = f.assert_fault(Some(err));
        assert!(
            cause.contains("timed out") || cause.contains("time limit"),
            "{cause}"
        );
        f.assert_cleaned().await;
    });
}

#[test]
fn finish_stop_delivery_failure_sweeps_after_a_successful_on_stop() {
    use nautilus_common::{
        messages::execution::TradingCommand,
        msgbus::{self, MessagingSwitchboard, TypedIntoHandler},
        runner::{TradingCommandMessage, get_trading_cmd_sender},
    };
    with_stop_orders(
        "ctx.trade.cancelAll(); ctx.log('on_stop completed');",
        async |f| {
            let task = f.supervisor.runs.borrow().entries[0]
                .task
                .upgrade()
                .unwrap();
            let stop = task.run.stop.clone();
            let owner = f.target;
            // on_stop has returned when its cancel is dispatched. Lose that
            // request and close the driver just before the FinishStop send.
            msgbus::register_trading_command_endpoint(
                MessagingSwitchboard::exec_engine_queue_execute(),
                TypedIntoHandler::from(move |cmd: TradingCommand| {
                    assert_eq!(cmd.strategy_id(), Some(owner));
                    if matches!(cmd, TradingCommand::CancelOrders(_)) {
                        stop.store(true, Ordering::Release);
                        return;
                    }
                    assert!(matches!(cmd, TradingCommand::CancelOrder(_)));
                    get_trading_cmd_sender().execute(TradingCommandMessage::new(
                        MessagingSwitchboard::exec_engine_execute(),
                        cmd,
                    ));
                }),
            );
            let err = f.stop().await.unwrap_err();
            assert_eq!(f.state.borrow().recent_logs, ["on_stop completed"]);
            let cause = f.assert_fault(Some(err));
            assert!(
                cause.contains("FinishStop failed: Strategy thread exited"),
                "{cause}"
            );
            f.assert_cleaned().await;
        },
    );
}

#[test]
fn cross_stop_quote() {
    with_stop_orders("", async |mut f| {
        let next = QuoteTick {
            bid_price: Price::from("49998.0"),
            ..f.quote
        };
        publish_quote(get_quotes_topic(next.instrument_id), &next);
        f.state
            .wait_for(|s| s.state == StrategyState::Faulted)
            .await
            .unwrap();
        assert!(f.assert_fault(None).contains("cross quote"));
        f.assert_cleaned().await;
        assert_eq!(f.peer_state.borrow().state, StrategyState::Running);
    });
}

#[test]
fn shutdown_faults_wedged_stop_but_preserves_normally_stopped_peer() {
    with_stop_orders(STOP_HANG, async |f| {
        f.supervisor.shutdown().await;
        f.assert_fault(None);
        f.assert_cleaned().await;
        assert_eq!(f.peer_state.borrow().state, StrategyState::Stopped);
        assert!(f.supervisor.runs.borrow().entries.is_empty());
    });
}

#[test]
fn shutdown_deadline_fences_sweeps_and_replies_before_abort() {
    with_stop_orders(STOP_HANG, async |f| {
        let task = f.supervisor.runs.borrow().entries[0]
            .task
            .upgrade()
            .unwrap();
        let target = f.peer_state.borrow().run_id.clone();
        f.supervisor
            .handle(&StratCmd::Stop { target }, None, false)
            .await
            .unwrap();
        let err = f
            .during_stop(async || {
                f.supervisor
                    .shutdown_with_timeout(Duration::from_millis(40))
                    .await;
                assert!(task.run.stop.load(Ordering::Acquire));
                assert_eq!(
                    task.run.gate.load(Ordering::Acquire),
                    task.run.generation + 1
                );
                assert!(task.live.borrow().is_none());
            })
            .await;
        assert!(f.assert_fault(Some(err)).contains("shutdown timed out"));
        f.assert_cleaned().await;
        assert_eq!(f.peer_state.borrow().state, StrategyState::Stopped);
        assert!(f.supervisor.runs.borrow().entries.is_empty());
    });
}

#[test]
fn stop_cannot_succeed_after_concurrent_epoch_revocation() {
    with_stop_orders(STOP_HANG, async |f| {
        let task = f.supervisor.runs.borrow().entries[0]
            .task
            .upgrade()
            .unwrap();
        let err = f
            .during_stop(async || {
                // Wake the mailbox monitor, then revoke exactly this run before
                // yielding back to it, as happens on input overflow.
                publish_quote(get_quotes_topic(f.quote.instrument_id), &f.quote);
                task.run.gate.fetch_add(1, Ordering::AcqRel);
            })
            .await;
        assert!(f.assert_fault(Some(err)).contains("mailbox revoked"));
        assert_eq!(
            task.run.gate.load(Ordering::Acquire),
            task.run.generation + 1
        );
        f.assert_cleaned().await;
    });
}

#[test]
fn queued_stop_receives_the_fault_if_the_mailbox_wins_the_race() {
    with_stop_orders("", async |f| {
        let task = f.supervisor.runs.borrow().entries[0]
            .task
            .upgrade()
            .unwrap();
        let mut stop = std::pin::pin!(f.stop());
        assert!(futures_util::poll!(&mut stop).is_pending());
        // The control is queued. Revoke before the LocalSet polls the run.
        task.run.gate.fetch_add(1, Ordering::AcqRel);
        let err = stop.await.unwrap_err();
        f.assert_fault(Some(err));
        f.assert_cleaned().await;
    });
}

#[test]
fn nuke_preempts_an_in_progress_stop() {
    with_stop_orders(STOP_HANG, async |f| {
        let task = f.supervisor.runs.borrow().entries[0]
            .task
            .upgrade()
            .unwrap();
        let (reply, report) = tokio::join!(f.stop(), async {
            f.wait_for_query().await;
            execute_kill_switch(&f.ctx, None, true).await.unwrap()
        });
        assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
        assert_eq!(report.frozen_participants[0].frozen_count, 2);
        assert_eq!(reply.unwrap()[0].state, StrategyState::Stopped);
        assert!(task.run.stop.load(Ordering::Acquire));
        assert!(f.owners().is_empty());
        assert_eq!(f.ctx.recovery_status().unverified_fault_orders, 0);
    });
}

#[test]
fn emergency_wake_does_not_mask_a_prior_independent_revocation() {
    with_stop_orders(STOP_HANG, async |f| {
        let task = f.supervisor.runs.borrow().entries[0]
            .task
            .upgrade()
            .unwrap();
        let err = f
            .during_stop(async || {
                task.run.gate.fetch_add(1, Ordering::AcqRel);
                f.supervisor.freeze_and_cancel_pending().await;
            })
            .await;
        f.assert_fault(Some(err));
        f.assert_cleaned().await;
    });
}

fn attach_next_generation(
    ctx: &LiveNodeContext,
    owner: StrategyId,
    id: InstrumentId,
    generation: u64,
) -> Result<(), CommandError> {
    use velod::bridge::{BridgeSubscriptions, MailboxDriver, MarketMailbox, VeloStrategyBridge};

    let mailbox = MarketMailbox::strict_ordered(
        vec![id],
        std::sync::Arc::new(generation.into()),
        generation,
        ctx.state_version(),
        false,
    );
    ctx.attach_strategy(VeloStrategyBridge::new(
        owner,
        BridgeSubscriptions::single(id, true, false, false, vec![]).with_quote_depth(),
        MailboxDriver::new(mailbox),
        ctx.risk_gate().into_guard(),
        Default::default(),
    ))
}

#[test]
fn stop_rejection_retries_and_reconciliation_rescans_before_id_reuse() {
    use nautilus_common::{
        messages::execution::TradingCommand,
        msgbus::{
            self, MessagingSwitchboard, TypedIntoHandler, switchboard::get_event_order_topic,
        },
    };
    use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
    use nautilus_model::events::{OrderCancelRejected, OrderEventAny};

    with_stop_orders(STOP_THROW, async |f| {
        let task = f.supervisor.runs.borrow().entries[0]
            .task
            .upgrade()
            .unwrap();
        let (tx, mut cancels) = tokio::sync::mpsc::unbounded_channel();
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TypedIntoHandler::from(move |command: TradingCommand| {
                let TradingCommand::CancelOrder(cancel) = command else {
                    panic!("expected a single-order cancel");
                };
                tx.send(cancel).unwrap();
            }),
        );
        let error = f.stop().await.unwrap_err();
        f.assert_fault(Some(error));
        let first = cancels.try_recv().unwrap();
        assert_eq!(first.strategy_id, f.target);
        assert_eq!(f.owners(), f.expected(true));
        let attach = || {
            attach_next_generation(
                &f.ctx,
                f.target,
                f.quote.instrument_id,
                task.run.generation + 1,
            )
        };
        assert_eq!(attach().unwrap_err().code, "strategy_cleanup_pending");
        assert_eq!(f.ctx.recovery_status().unverified_fault_orders, 1);
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut rejected = OrderCancelRejected::new(
            f.ctx.trader_id,
            first.strategy_id,
            first.instrument_id,
            first.client_order_id,
            "rejected".into(),
            UUID4::new(),
            now,
            now,
            false,
            first.venue_order_id,
            Some(f.ctx.account_id),
        );
        rejected.causation_id = Some(first.command_id);
        tokio::time::pause();
        msgbus::publish_order_event(
            get_event_order_topic(f.target),
            &OrderEventAny::CancelRejected(rejected),
        );
        tokio::time::advance(Duration::from_millis(99)).await;
        assert!(cancels.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(2)).await;
        let retry = timeout(Duration::from_millis(50), cancels.recv())
            .await
            .unwrap()
            .unwrap();
        tokio::time::resume();
        assert_ne!(retry.command_id, first.command_id);
        // Lose the retry response. A successful recovery must re-scan the same venue ID.
        f.ctx.reconcile_account_recovery().await.unwrap();
        let rescan = cancels.try_recv().unwrap();
        assert_ne!(rescan.command_id, retry.command_id);
        for c in [&retry, &rescan] {
            assert_eq!(c.strategy_id, f.target);
            assert_eq!(c.client_order_id, first.client_order_id);
            assert_eq!(c.venue_order_id, first.venue_order_id);
        }
        assert_eq!(attach().unwrap_err().code, "strategy_cleanup_pending");
        assert_eq!(f.ctx.recovery_status().unverified_fault_orders, 1);
        f.ctx
            .node
            .exec_engine
            .borrow()
            .execute(TradingCommand::CancelOrder(rescan));
        f.assert_cleaned().await;
        attach().unwrap();
        // A late finalizer for the old generation must leave this attachment alone.
        let _ = task.finalize_fault(std::io::Error::other("late fault"));
        f.ctx.remove_strategy(&f.target).unwrap();
        assert!(cancels.try_recv().is_err());
    });
}

#[test]
fn stop_cancel_denial_faults_both_accepted_stops() {
    exercise_stop_cancel_denial(false);
}

#[test]
fn stop_cancel_denial_precedes_a_later_eth_nuke() {
    exercise_stop_cancel_denial(true);
}

fn exercise_stop_cancel_denial(nuke_eth: bool) {
    use nautilus_common::{
        messages::execution::TradingCommand,
        msgbus::{self, MessagingSwitchboard, TypedIntoHandler},
        runner::{TradingCommandMessage, get_trading_cmd_sender},
    };
    use velo_command::protocol::ExchangeResult;
    use velo_live_core::risk_supervisor::RiskLimitUpdate;

    with_paper_node(async |ctx, quote| {
        ctx.risk_gate()
            .configure(
                RiskLimitUpdate {
                    max_cancel_rate: Some("1/00:00:01".into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let dir = tempfile::tempdir()?;
        std::fs::create_dir(dir.path().join("strategies"))?;
        velo_command::test_project::write_test_strategy_project(
            dir.path().join("strategies/denied"),
            r#"
            let placed = false;
            export default {
                on_quote(ctx) {
                    if (placed) return;
                    placed = true;
                    ctx.trade.limit({side:'BUY', price:'49000', amount:'0.01', tif:'gtc'});
                    ctx.trade.limit({side:'BUY', price:'48900', amount:'0.01', tif:'gtc'});
                },
                on_stop(ctx) { ctx.trade.cancelAll(); }
            };
        "#,
        )?;
        let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Live {
            environment: Environment::Paper,
            state: new_shared_live_state(ctx.clone(), true, None),
        }));
        ctx.register_emergency_participant(
            Rc::downgrade(&supervisor) as std::rc::Weak<dyn EmergencyStopParticipant>
        );
        supervisor
            .handle(&start(&dir, "denied"), None, false)
            .await
            .unwrap();
        let (task, mut state, metrics) = {
            let runs = supervisor.runs.borrow();
            let run = &runs.entries[0];
            (
                run.task.upgrade().unwrap(),
                run.status.clone(),
                run.telemetry.as_ref().unwrap().metrics.clone(),
            )
        };
        assert_eq!(
            state
                .wait_for(|s| s.state != StrategyState::Starting)
                .await?
                .state,
            StrategyState::Running
        );
        let btc = quote.instrument_id;
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let owner = task.run.strategy_id();
        let generation = task.run.generation;
        let open = |id| {
            ctx.node
                .cache
                .borrow()
                .orders_open(None, Some(&id), None, None, None)
                .into_iter()
                .map(|o| (o.strategy_id(), o.client_order_id(), o.venue_order_id()))
                .collect::<Vec<_>>()
        };
        publish_quote(get_quotes_topic(btc), &quote);
        while open(btc).len() != 2 || ctx.node.cache.borrow().quote(&eth).is_none() {
            tokio::task::yield_now().await;
        }
        let manual = Command::parse_repl("limit buy 0.01 2800 -s ETH").unwrap();
        ctx.execute_manual_command(&manual, None).await.unwrap();
        while open(eth).len() != 1 {
            tokio::task::yield_now().await;
        }
        let mut originals = open(btc);
        assert!(originals.iter().all(|o| o.0 == owner && o.2.is_some()));
        let manual = open(eth);
        assert_eq!(manual[0].0, StrategyId::from("VELO-MANUAL-001"));

        // Hold only the BTC cancels so the two Paper confirmations can be
        // delivered separately. ETH still follows the normal deferred path.
        let forward = |cmd| {
            get_trading_cmd_sender().execute(TradingCommandMessage::new(
                MessagingSwitchboard::exec_engine_execute(),
                cmd,
            ))
        };
        let (tx, mut held) = tokio::sync::mpsc::unbounded_channel();
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TypedIntoHandler::from(move |cmd: TradingCommand| {
                if cmd.instrument_id() == btc {
                    tx.send(cmd).unwrap();
                } else {
                    forward(cmd);
                }
            }),
        );
        let pending = || ctx.recovery_status().unverified_fault_orders;
        let denials = || metrics.local_denials.load(Ordering::Acquire);
        assert_eq!((denials(), pending()), (0, 0));
        let nuke = Command::parse_repl("nuke -s ETH").unwrap();
        let err = two_queued_stops(&supervisor, task.run.id.clone(), async || {
            // Poll the real command on the same LocalSet as soon as the host
            // records the denial. The fault may already be terminal by now.
            while denials() == 0 {
                tokio::task::yield_now().await;
            }
            if nuke_eth {
                let reply = ctx.execute_manual_command(&nuke, None).await.unwrap();
                let Some(ExchangeResult::Nuke(report)) = reply.exchange else {
                    panic!("expected nuke report")
                };
                assert_eq!(report.state, NukeTaskState::CompletedLatched);
                assert_eq!(report.instrument_scope, Some(eth.to_string()));
                assert_eq!(report.canceled_orders.len(), 1);
                let canceled = &report.canceled_orders[0];
                assert_eq!(canceled.instrument, eth.to_string());
                assert_eq!(
                    canceled.client_order_id.as_deref(),
                    Some(manual[0].1.as_str())
                );
            }
        })
        .await
        .unwrap_err();
        assert_eq!(denials(), 1);
        assert_eq!(err.code, "strategy_stop_failed");
        assert!(
            err.message.contains("Cancel rate limit exceeded"),
            "{err:?}"
        );
        assert!(err.message.contains(&format!(
            "{owner} generation {generation}: 2 order(s) awaiting terminal confirmation"
        )));
        assert_eq!(state.borrow().state, StrategyState::Faulted);
        assert_eq!(state.borrow().last_error.as_ref(), Some(&err.message));
        assert_eq!(task.run.gate.load(Ordering::Acquire), generation + 1);
        assert!(task.run.stop.load(Ordering::Acquire));
        assert!(task.live.borrow().is_none());
        assert!(task.stop_replies.borrow().is_empty());
        let attach = || attach_next_generation(&ctx, owner, btc, generation + 1);
        for remaining in [2, 1] {
            assert_eq!(pending(), remaining);
            let blocked = attach().unwrap_err();
            assert_eq!(blocked.code, "strategy_cleanup_pending");
            assert!(blocked.message.contains(&format!(
                "{owner} generation {generation} still has {remaining} unconfirmed"
            )));
            let cmd = held.try_recv().unwrap();
            let TradingCommand::CancelOrder(c) = &cmd else {
                panic!("expected fault cancel")
            };
            let key = (c.strategy_id, c.client_order_id, c.venue_order_id);
            originals.remove(originals.iter().position(|o| *o == key).unwrap());
            forward(cmd);
            while pending() == remaining {
                tokio::task::yield_now().await;
            }
            assert_eq!(open(btc), originals);
        }
        assert_eq!(pending(), 0);
        attach().unwrap();
        ctx.remove_strategy(&owner).unwrap();
        supervisor.shutdown().await;
        assert!(held.try_recv().is_err());
        assert_eq!(open(eth), if nuke_eth { vec![] } else { manual });
        // The worker was waiting for another request after on_stop. Closing
        // its input must release the V8 guard even without FinishStop.
        while std::sync::Arc::strong_count(&task.run.stop) > 1 {
            tokio::task::yield_now().await;
        }
        Ok(())
    });
}

#[test]
fn eth_nuke_on_a_second_connection_does_not_cancel_btc_during_stop() {
    use crate::{
        local::{self, LocalBackend},
        reporting::Reporter,
    };
    use nautilus_common::{
        messages::execution::TradingCommand,
        msgbus::{self, MessagingSwitchboard, TypedIntoHandler},
        runner::{TradingCommandMessage, get_trading_cmd_sender},
    };
    use velo_command::{
        ipc::{Endpoint, LocalClient, LocalListener, connect, read_frame, write_frame},
        protocol::{DaemonInfo, ExchangeResult, IpcRequest, Reply, Request},
    };

    fn request(text: &str) -> IpcRequest {
        IpcRequest::Command(Request {
            command: Command::parse_repl(text).unwrap(),
            instrument: None,
            project_scoped: false,
        })
    }
    async fn exchange(client: &mut LocalClient, req: &IpcRequest) -> ExchangeResult {
        write_frame(client, req).await.unwrap();
        match read_frame::<_, Reply>(client).await.unwrap().unwrap() {
            Reply::CommandResult { result, .. } => result.exchange.unwrap(),
            other => panic!("{other:?}"),
        }
    }
    async fn status(client: &mut LocalClient) -> StrategyStatus {
        let ExchangeResult::StrategyRuns(mut runs) =
            exchange(client, &request("strat status scoped")).await
        else {
            panic!("expected status")
        };
        runs.remove(0)
    }

    with_paper_node(async |ctx, quote| {
        let dir = tempfile::tempdir()?;
        std::fs::create_dir(dir.path().join("strategies"))?;
        velo_command::test_project::write_test_strategy_project(
            dir.path().join("strategies/scoped"),
            r#"
            let placed = false;
            export default {
                on_quote(ctx) {
                    if (placed) return;
                    placed = true;
                    ctx.trade.limit({side:'BUY', price:'49000', amount:'0.01', tif:'gtc'});
                },
                on_stop(ctx) { ctx.query.risk(); while(true) {} }
            };
        "#,
        )?;
        let environment = Environment::Paper;
        let endpoint =
            Endpoint::with_namespace(environment, &format!("scoped-stop-{}", std::process::id()))?;
        let mut listener = LocalListener::bind(&endpoint)?;
        let reporter = Reporter::start()?;
        let info: DaemonInfo = serde_json::from_value(serde_json::json!({
            "pid": std::process::id(), "environment": environment, "execute_enabled": true,
            "offline": false, "book_feed": "l2Book"
        }))?;
        let (done, shutdown) = tokio::sync::oneshot::channel();
        let server = local::run(
            &mut listener,
            environment,
            async {
                shutdown.await.unwrap();
                Ok(())
            },
            LocalBackend::Live {
                state: new_shared_live_state(ctx.clone(), true, None),
            },
            reporter.sender(),
            info,
        );
        let clients = async {
            let mut a = connect(&endpoint).await.unwrap();
            let mut b = connect(&endpoint).await.unwrap();
            let IpcRequest::Command(mut launch) = request("strat start scoped -s BTC") else {
                unreachable!()
            };
            velo_command::test_project::bind_start(
                &mut launch.command,
                &dir.path().join("strategies"),
            );
            exchange(&mut a, &IpcRequest::Command(launch)).await;
            while status(&mut b).await.state == StrategyState::Starting {}
            publish_quote(get_quotes_topic(quote.instrument_id), &quote);
            let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
            while ctx.node.cache.borrow().quote(&eth).is_none() {
                tokio::task::yield_now().await;
            }
            exchange(&mut b, &request("limit buy 0.01 2800 -s ETH")).await;
            let open = |id| {
                ctx.node
                    .cache
                    .borrow()
                    .orders_open(None, Some(&id), None, None, None)
                    .into_iter()
                    .map(|o| o.client_order_id())
                    .collect::<Vec<_>>()
            };
            let btc = quote.instrument_id;
            while open(btc).len() != 1 || open(eth).len() != 1 {
                tokio::task::yield_now().await;
            }
            let original = open(btc);
            let manual = open(eth)[0];
            // Record the actual cancel commands at the queue boundary, then
            // forward them to the real Paper node with its usual deferred sender.
            let commands = Rc::new(std::cell::RefCell::new(Vec::new()));
            let sent = commands.clone();
            msgbus::register_trading_command_endpoint(
                MessagingSwitchboard::exec_engine_queue_execute(),
                TypedIntoHandler::from(move |cmd: TradingCommand| {
                    if matches!(
                        &cmd,
                        TradingCommand::CancelOrder(_)
                            | TradingCommand::CancelOrders(_)
                            | TradingCommand::CancelAllOrders(_)
                    ) {
                        sent.borrow_mut().push(cmd.instrument_id());
                    }
                    get_trading_cmd_sender().execute(TradingCommandMessage::new(
                        MessagingSwitchboard::exec_engine_execute(),
                        cmd,
                    ));
                }),
            );
            write_frame(&mut a, &request("strat stop scoped"))
                .await
                .unwrap();
            // No callback other than on_stop queries. The Stop request on A is
            // still outstanding when B observes the query and starts the nuke.
            loop {
                let metrics = status(&mut b).await.metrics.unwrap();
                assert_eq!(metrics.local_denials, 0);
                if metrics.latency["cold_query"].count > 0 {
                    break;
                }
            }
            let ExchangeResult::Nuke(report) = exchange(&mut b, &request("nuke -s ETH")).await
            else {
                panic!("expected nuke report")
            };
            let stop = read_frame::<_, Reply>(&mut a).await.unwrap().unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.instrument_scope, Some(eth.to_string()));
            assert_eq!(report.canceled_orders.len(), 1);
            assert_eq!(
                report.canceled_orders[0].client_order_id.as_deref(),
                Some(manual.as_str())
            );
            assert!(open(eth).is_empty());
            assert_eq!(
                *commands.borrow(),
                [eth],
                "BTC orders {:?} -> {:?}, stop {stop:?}",
                original,
                open(btc)
            );
            assert_eq!(open(btc), original);
            assert_eq!(ctx.recovery_status().unverified_fault_orders, 0);
            let Reply::CommandResult { result, .. } = stop else {
                panic!("{stop:?}")
            };
            let Some(ExchangeResult::StrategyRuns(runs)) = result.exchange else {
                panic!("expected stop status")
            };
            assert_eq!(runs[0].state, StrategyState::Stopped);
            assert!(runs[0].last_error.is_none());
            done.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(server, clients);
        result?;
        reporter.finish(true)?;
        Ok(())
    });
}

async fn two_queued_stops(
    supervisor: &VeloStrategySupervisor,
    target: String,
    interrupt: impl AsyncFnOnce(),
) -> Result<StrategyStatus, CommandError> {
    let cmd = StratCmd::Stop { target };
    let mut first = std::pin::pin!(supervisor.handle(&cmd, None, false));
    let mut second = std::pin::pin!(supervisor.handle(&cmd, None, false));
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(supervisor.runs.borrow().entries[0].commands.capacity(), 6);
    interrupt().await;
    let (a, b) = tokio::join!(first, second);
    assert_eq!(a, b);
    a.map(|mut statuses| statuses.remove(0))
}

#[tokio::test]
async fn both_stops_queued_before_startup_get_the_same_terminal_status() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join("strategies")).unwrap();
            velo_command::test_project::write_test_strategy_project(
                dir.path().join("strategies/early"),
                "while (true) {}",
            )
            .unwrap();
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
            let initial = supervisor
                .handle(&start(&dir, "early"), None, false)
                .await
                .unwrap()
                .remove(0);
            assert_eq!(initial.state, StrategyState::Starting);
            let status = two_queued_stops(&supervisor, initial.run_id, async || {})
                .await
                .unwrap();
            assert_eq!(status.state, StrategyState::Stopped);
            assert!(supervisor.runs.borrow().entries.is_empty());
        })
        .await;
}

#[test]
fn both_stops_queued_before_emergency_wake_get_stopped() {
    with_stop_orders("", async |f| {
        let target = f.state.borrow().run_id.clone();
        let status = two_queued_stops(&f.supervisor, target, async || {
            f.supervisor.freeze_and_cancel_pending().await;
        })
        .await
        .unwrap();
        assert_eq!(status.state, StrategyState::Stopped);
        assert_eq!(f.owners(), f.expected(true));
        assert_eq!(f.ctx.recovery_status().unverified_fault_orders, 0);
    });
}

#[test]
fn both_stops_waiting_behind_a_callback_get_the_shutdown_failure() {
    with_stop_orders("", async |f| {
        let target = f.state.borrow().run_id.clone();
        let tick = QuoteTick {
            bid_price: Price::from("49997.0"),
            ..f.quote
        };
        publish_quote(get_quotes_topic(tick.instrument_id), &tick);
        f.wait_for_query().await;
        let err = two_queued_stops(&f.supervisor, target, async || {
            f.supervisor
                .shutdown_with_timeout(Duration::from_millis(50))
                .await;
        })
        .await
        .unwrap_err();
        assert!(f.assert_fault(Some(err)).contains("shutdown timed out"));
        f.assert_cleaned().await;
    });
}

#[test]
fn cancelled_outer_drain_finalizes_an_in_flight_stop_before_returning() {
    with_stop_orders(STOP_HANG, async |f| {
        let task = f.supervisor.runs.borrow().entries[0]
            .task
            .upgrade()
            .unwrap();
        let err = f
            .during_stop(async || {
                let gate = f.ctx.risk_gate();
                gate.begin_live_drain();
                // Model a nearly spent shared IPC budget while shutdown itself
                // is still waiting inside its original 31 s timeout.
                let deadline = gate
                    .live_drain_deadline()
                    .min(tokio::time::Instant::now() + Duration::from_millis(50));
                let drain = tokio::time::timeout_at(deadline, f.supervisor.shutdown()).await;
                assert!(drain.is_err());
                assert_eq!(f.state.borrow().state, StrategyState::Faulted);
                assert_eq!(
                    task.run.gate.load(Ordering::Acquire),
                    task.run.generation + 1
                );
                assert!(task.run.stop.load(Ordering::Acquire));
                assert!(task.live.borrow().is_none());
                assert!(f.supervisor.runs.borrow().entries.is_empty());
            })
            .await;
        let cause = f.assert_fault(Some(err));
        assert!(cause.contains("shutdown"), "{cause}");
        f.supervisor.shutdown().await;
        assert_eq!(f.state.borrow().last_error.as_ref(), Some(&cause));
        f.assert_cleaned().await;
        assert_eq!(f.peer_state.borrow().state, StrategyState::Stopped);
        while std::sync::Arc::strong_count(&task.run.stop) > 1 {
            tokio::task::yield_now().await;
        }
    });
}

#[test]
fn late_stop_is_explicitly_rejected_after_the_queue_closes() {
    with_stop_orders(STOP_HANG, async |f| {
        let first = f
            .during_stop(async || {
                let late = f.stop().await.unwrap_err();
                assert_eq!(late.code, "strategy_control_unavailable");
                assert!(late.message.contains("not queued"), "{late:?}");
            })
            .await;
        f.assert_fault(Some(first));
        f.assert_cleaned().await;
    });
}
