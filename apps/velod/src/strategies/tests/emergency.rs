use std::{collections::BTreeMap, rc::Rc, sync::atomic::Ordering, time::Duration};

use futures_util::{FutureExt, SinkExt, StreamExt};
use nautilus_common::msgbus::{publish_quote, switchboard::get_quotes_topic};
use nautilus_model::{
    data::QuoteTick,
    identifiers::{InstrumentId, TraderId, Venue},
    types::Money,
};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, protocol::Role},
};
use velo_command::{
    command::{Command, StratCmd},
    protocol::{Environment, NukeTaskState},
    strategy::{StrategyQueryResult, StrategyState},
    strategy_step::{Session, StepReply, StepRequest},
};
use velod::{
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost},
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
