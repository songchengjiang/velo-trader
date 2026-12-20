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
    strategy_step::{Session, StepReply, StepRequest},
};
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

fn start(name: &str) -> StratCmd {
    StratCmd::Start {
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
    std::fs::write(dir.path().join("strategies/starting.ts"), "while (true) {}").unwrap();
    let mut cmd = start("starting");
    if let StratCmd::Start { params, .. } = &mut cmd {
        params.push("size=1".parse().unwrap()); // forces the pre-launch probe
    }
    let mut launch = Box::pin(supervisor.handle(&cmd, None, Some(dir.path())));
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
    let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
    let run = supervisor.runs.borrow_mut().register().unwrap();
    let file = tempfile::Builder::new().suffix(".ts").tempfile().unwrap();
    std::fs::write(
        file.path(),
        "export default { on_start(ctx) { ctx.query.risk(); while(true) {} } };",
    )
    .unwrap();
    let mut driver = spawn_strategy_for_run(file.path(), None, 8, &run.id, run.stop.clone())
        .await
        .unwrap()
        .driver;
    driver
        .send(
            StepRequest::Start {
                session: Session::all("BTC-USD-PERP.HYPERLIQUID".into()),
                market: Box::default(),
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: vec![],
                initial_params: BTreeMap::new(),
            },
            run.generation,
            1,
        )
        .unwrap();
    // The query is a barrier proving that on_start has entered V8.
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
    driver.exit.await.unwrap().unwrap();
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
        std::fs::write(scripts.join("healthy.ts"), "export default { on_quote() {}, on_stop() { throw Error('nuke must bypass on_stop'); } };").unwrap();
        let faulty = if oom {
            "const sink = []; export default { on_quote() { while(true) { sink.push(new Array(262144).fill('payload')); } } };"
        } else {
            "export default { on_quote(ctx) { ctx.trade.market({side:'BUY',amount:'0.01'}); while(true) {} } };"
        };
        std::fs::write(scripts.join("wedged.ts"), faulty).unwrap();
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
                supervisor.handle(&start(name), None, Some(dir.path())).await.unwrap();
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
            .handle(&StratCmd::Stop { target }, None, None)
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

    // Only on_stop calls ctx.query.risk(). This proves the callback has actually
    // entered V8 before the competing operation is allowed to run.
    async fn during_stop(&self, interrupt: impl AsyncFnOnce()) -> CommandError {
        let telemetry = self.supervisor.runs.borrow().entries[0]
            .telemetry
            .clone()
            .unwrap();
        let (reply, ()) = tokio::join!(self.stop(), async {
            while telemetry.metrics.snapshot().latency["cold_query"].count == 0 {
                tokio::task::yield_now().await;
            }
            interrupt().await;
        });
        reply.unwrap_err()
    }
}

fn with_stop_orders(on_stop: &str, exercise: impl AsyncFnOnce(StopFixture)) {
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
        std::fs::write(
            scripts.join("peer.ts"),
            source.replace("ON_QUOTE", "").replace("ON_STOP", ""),
        )
        .unwrap();
        std::fs::write(
            scripts.join("crossstop.ts"),
            source
                .replace(
                    "ON_QUOTE",
                    "if (Number(q.bid_price) === 49998) throw Error('cross quote');",
                )
                .replace("ON_STOP", on_stop),
        )
        .unwrap();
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
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Paper,
                state: new_shared_live_state(ctx.clone(), true, None),
            }));
            ctx.register_emergency_participant(
                Rc::downgrade(&supervisor) as std::rc::Weak<dyn EmergencyStopParticipant>
            );
            let launch = async |name: &str| {
                supervisor
                    .handle(&start(name), None, Some(dir.path()))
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
        })
        .await
        .unwrap();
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
            .handle(&StratCmd::Stop { target }, None, None)
            .await
            .unwrap();
        let err = f
            .during_stop(async || {
                f.supervisor.shutdown_with_timeout(Duration::ZERO).await;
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
        let err = f
            .during_stop(async || {
                let report = execute_kill_switch(&f.ctx, None, true).await.unwrap();
                assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                assert_eq!(report.frozen_participants[0].frozen_count, 2);
            })
            .await;
        assert_eq!(err.code, "strategy_stop_failed");
        assert!(err.message.contains("stop interrupted"), "{err:?}");
        assert!(f.owners().is_empty());
    });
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
    use velo_engine_core::bridge::{
        BridgeSubscriptions, MailboxDriver, MarketMailbox, VeloStrategyBridge,
    };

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
            let id = f.quote.instrument_id;
            let generation = task.run.generation + 1;
            let mailbox = MarketMailbox::strict_ordered(
                vec![id],
                std::sync::Arc::new(generation.into()),
                generation,
                f.ctx.state_version(),
                false,
            );
            f.ctx.attach_strategy(VeloStrategyBridge::new(
                f.target,
                BridgeSubscriptions::single(id, true, false, false, vec![]).with_quote_depth(),
                MailboxDriver::new(mailbox),
                f.ctx.risk_gate(),
                Default::default(),
            ))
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
