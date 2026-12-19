//! Deterministic barriers at admission, the final generation read and both
//! sides of the operator commit. No exchange or runtime timing dependencies.
#![cfg(debug_assertions)]
use nautilus_model::identifiers::{AccountId, TraderId};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{runtime::Builder, task::LocalSet};
use velo_command::command::Command;
use velo_venues::{HyperliquidAdapter, OrderDenial, OrderGate};
use velod::{
    RiskConfigStore,
    engine_adapters::VenueOpeningGate,
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost},
    nuke_manager::execute_kill_switch,
    risk_guard::VeloRiskGuard,
};

const SET: &str = "risk set --strategy S-001 --strategy-paused false";
const MIXED: &str = "risk set --strategy S-001 --max-open-orders 19 --strategy-paused false";
const CLEAR: &str = "risk clear --strategy S-001";
const ALL: &str = "risk clear";

fn host(path: Option<&Path>, clear: bool) -> anyhow::Result<LiveNodeHost> {
    LiveNodeHost::build_offline_live_for_test(
        TraderId::from("TRADER-TEST"),
        HyperliquidAdapter::venue_id(),
        AccountId::from("HYPERLIQUID-001"),
        false,
        path,
        None,
        None,
        clear,
        None,
        None,
        None,
    )
}

fn scoped(path: &Path, wallet: &str) -> Arc<RiskConfigStore> {
    let mut store = RiskConfigStore::new(path);
    store.scope_checkpoint(wallet).unwrap();
    Arc::new(store)
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Event {
    Queue,
    Close,
    Reconnect,
    Freeze,
    Checkpoint,
    DeleteFailure,
    LastRead,
    Reconfirm,
    MixedStale,
}

fn scenario(command: &str, event: Event, after: bool) {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let store = scoped(&path, "first");
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    let mut node = host(None, false).unwrap();
    node.ctx.execution.risk_gate = gate.clone();
    let ctx = &node.ctx;
    let global = command == "resume";
    let rt = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        gate.on_equity_update(100.into());
        let initial = if global {
            "halt"
        } else {
            "risk set --strategy S-001 --max-open-orders 7 --strategy-paused true"
        };
        ctx.execute_manual_command(&Command::parse_repl(initial).unwrap(), None)
            .await
            .unwrap();
        let old = gate.config();
        let connection = OrderGate::new(OrderDenial::Disconnected);
        let opening = OrderGate::new(OrderDenial::RiskPaused);
        opening.bind_account_connection(&connection);
        connection.open(0);
        opening.confirm_account_snapshot(0);
        gate.register_opening_gate(VenueOpeningGate::into_arc(opening.clone()));
        let source = connection.clone();
        let image = store.clone();
        gate.bind_account_generation(move || {
            let generation = source.state().generation;
            if event == Event::LastRead && !image.load().unwrap().paused && generation == 0 {
                source.close();
            }
            generation
        });
        let marker = path.with_extension(if global {
            "resume-pending"
        } else {
            "strategy-pending"
        });
        let point = match (global, after) {
            (true, false) => "resume-before",
            (true, true) => "resume-after",
            (false, false) => "strategy-before",
            (false, true) => "strategy-after",
        };
        let (entered, reached) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let barrier = move || {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(10)).unwrap();
        };
        let queued = event == Event::Queue;
        if queued {
            tokio::task::spawn_blocking(barrier);
            // Wait until the only blocking worker is occupied, then poll the
            // actual typed command through enqueue before reconnecting.
        } else if event != Event::LastRead && event != Event::MixedStale {
            let barrier = Mutex::new(Some(barrier));
            gate.on_persistence_for_test(move |p| {
                if p == point
                    && let Some(f) = barrier.lock().unwrap().take()
                {
                    f();
                }
            });
        }
        let cmd = Command::parse_repl(command).unwrap();
        let mut request = Box::pin(ctx.execute_manual_command(&cmd, None));
        let mut halt = None;
        if event == Event::MixedStale {
            connection.close();
        } else if event != Event::LastRead {
            let wait = tokio::time::timeout(Duration::from_secs(5), reached);
            if queued {
                wait.await.unwrap().unwrap();
                assert!(futures::poll!(&mut request).is_pending());
            } else {
                tokio::select! {
                    result = &mut request => panic!("missing barrier: {result:?}"),
                    entered = wait => entered.unwrap().unwrap(),
                }
                assert_eq!(marker.exists(), !after);
            }
            match event {
                Event::Close => connection.close(),
                Event::Reconfirm => {
                    opening.confirm_account_snapshot(u64::MAX);
                    assert!(!opening.account_snapshot_current());
                    opening.confirm_account_snapshot(0);
                    assert!(opening.account_snapshot_current());
                }
                Event::Queue | Event::Reconnect => {
                    connection.close();
                    gate.set_reconcile_blocking(true);
                    connection.open(1);
                    opening.confirm_account_snapshot(1);
                    gate.set_reconcile_blocking(false);
                }
                Event::Freeze | Event::DeleteFailure => {
                    execute_kill_switch(ctx, None, false).await.unwrap();
                    halt = Some(gate.begin_halt(None));
                    if event == Event::DeleteFailure {
                        std::fs::rename(&marker, path.with_extension("held")).unwrap();
                        std::fs::create_dir(&marker).unwrap();
                    }
                }
                Event::Checkpoint => {
                    std::fs::remove_file(store.checkpoint_path()).unwrap();
                    std::fs::create_dir(store.checkpoint_path()).unwrap();
                }
                Event::LastRead | Event::MixedStale => unreachable!(),
            }
            release.send(()).unwrap();
        }
        let result = request.await;
        if event == Event::Checkpoint {
            assert_eq!(result.unwrap_err().code, "risk_committed_checkpoint_failed");
            assert_eq!(store.load().unwrap(), gate.config());
            assert!(!gate.config().per_strategy["S-001"].paused);
            return;
        }
        if event == Event::DeleteFailure {
            std::fs::remove_dir(&marker).unwrap();
            std::fs::rename(path.with_extension("held"), &marker).unwrap();
        }
        if let Some(halt) = halt {
            if global && !after {
                assert!(
                    marker.exists() && store.load().unwrap().paused,
                    "new halt hid a lost durable veto: {result:?}"
                );
            }
            let persisted = halt.persist();
            if event != Event::DeleteFailure {
                persisted.unwrap();
            } else if let Err(err) = persisted {
                assert_eq!(err.code, "risk_persist_failed");
            }
            assert!(gate.emergency_latched() && ctx.latest_nuke_report().unwrap().latched);
        }
        let actual = store.load().unwrap();
        assert_eq!(actual, gate.config());
        if !after {
            let mut expected = old.clone();
            expected.paused |= matches!(event, Event::Freeze | Event::DeleteFailure);
            assert_eq!(
                actual, expected,
                "lost preimage: {command} {event:?} {result:?}"
            );
            assert!(result.is_err());
        } else {
            let err = result.unwrap_err();
            if global {
                assert_eq!(err.code, "resume_committed_reconciling");
                assert!(!actual.paused);
            } else {
                assert_eq!(err.code, "risk_committed_superseded");
                assert_eq!(actual.paused, event == Event::Freeze);
                assert!(actual.per_strategy.get("S-001").is_none_or(|s| !s.paused));
            }
        }
        let flush = gate.flush_risk_state();
        if event != Event::DeleteFailure {
            flush.unwrap();
        } else if let Err(err) = flush {
            assert_eq!(err.code, "risk_persist_failed");
        }
        for wallet in ["first", "other", "first"] {
            let restart = VeloRiskGuard::with_store(scoped(&path, wallet), None).unwrap();
            restart.on_equity_update(100.into());
            assert_eq!(restart.config(), actual);
            assert_eq!(restart.is_paused(), actual.paused);
            restart.flush_risk_state().unwrap();
        }
    });
}

mod boundaries {
    use super::*;
    macro_rules! cases {
        ($($name:ident: $cmd:expr, $event:ident, $after:literal;)*) => {$(
            #[test] fn $name() { scenario($cmd,Event::$event,$after); }
        )*};
    }
    cases! {
        global_before_close: "resume", Close, false;
        global_before_reconnect: "resume", Reconnect, false;
        same_connection_reconfirmed: "resume", Reconfirm, false;
        same_connection_set: SET, Reconfirm, false;
        global_before_freeze: "resume", Freeze, false;
        global_after_close: "resume", Close, true;
        global_last_generation_read: "resume", LastRead, false;
        queued_set: SET, Queue, false;
        queued_clear: CLEAR, Queue, false;
        queued_all: ALL, Queue, false;
        set_before_close: SET, Close, false;
        clear_before_close: CLEAR, Close, false;
        all_before_close: ALL, Close, false;
        set_before_freeze: SET, Freeze, false;
        clear_before_freeze: CLEAR, Freeze, false;
        all_before_freeze: ALL, Freeze, false;
        set_after_freeze: SET, Freeze, true;
        clear_after_freeze: CLEAR, Freeze, true;
        all_after_freeze: ALL, Freeze, true;
        set_after_close: SET, Close, true;
        clear_after_close: CLEAR, Close, true;
        all_after_close: ALL, Close, true;
        mixed_before_close: MIXED, Close, false;
        mixed_already_stale: MIXED, MixedStale, false;
        checkpoint_after_commit: SET, Checkpoint, true;
        strategy_delete_failure: SET, DeleteFailure, false;
    }
}

#[test]
fn startup_clear_with_unpaused_strategy() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_update(100.into());
    gate.configure(
        velod::risk_guard::RiskLimitUpdate {
            strategy: Some("S-001".into()),
            max_open_orders: Some(7),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.flush_risk_state().unwrap();
    let node = host(Some(store.path()), true).unwrap();
    let gate = &node.ctx.execution.risk_gate;
    assert!(gate.config().per_strategy.is_empty());
    gate.on_equity_update(100.into());
    gate.flush_risk_state().unwrap();
    assert!(store.load_checkpoint().unwrap().unwrap().clean_shutdown);
}
