use super::*;
use nautilus_model::identifiers::{AccountId, TraderId};
use tokio::task::LocalSet;
use velo_storage::RiskConfigStore;
use velo_venues::HyperliquidAdapter;

#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum Fault {
    NodePanic,
    NodeOk,
    WatcherPanic,
    WatcherExit,
    MonitorPanic,
    ClosedReady,
    DrainPanic,
    StuckNode,
    BothPanic,
    NodeThenDrop,
}

thread_local! {
    static TRIGGER: watch::Sender<Option<Fault>> = watch::Sender::new(None);
}

async fn triggered(fault: Fault) {
    let mut rx = TRIGGER.with(watch::Sender::subscribe);
    rx.wait_for(|v| *v == Some(fault)).await.unwrap();
}

pub(super) async fn node(run: impl Future<Output = anyhow::Result<()>>) -> anyhow::Result<()> {
    tokio::select! {
        biased;
        () = triggered(Fault::NodeThenDrop) => panic!("primary node panic"),
        () = triggered(Fault::DrainPanic) => panic!("node during stop"),
        () = triggered(Fault::StuckNode) => std::future::pending().await,
        res = run => res,
        () = triggered(Fault::NodeOk) => Ok(()),
        () = triggered(Fault::NodePanic) => panic!("injected node panic"),
    }
}

pub(super) async fn monitor(run: impl Future<Output = ()>) {
    struct OnDrop;
    impl Drop for OnDrop {
        fn drop(&mut self) {
            if !std::thread::panicking()
                && TRIGGER
                    .with(|tx| matches!(*tx.borrow(), Some(Fault::NodeThenDrop | Fault::BothPanic)))
            {
                panic!("secondary monitor panic");
            }
        }
    }
    let _guard = OnDrop;
    tokio::select! {
        () = triggered(Fault::BothPanic) => panic!("secondary monitor panic"),
        () = run => (),
        () = triggered(Fault::MonitorPanic) => panic!("injected monitor panic"),
    }
}

pub(super) async fn watcher(run: impl Future<Output = ()>) {
    // Either join can be observed first. If cancellation wins the other
    // task's select, fail its destructor in that same turn instead.
    struct OnDrop;
    impl Drop for OnDrop {
        fn drop(&mut self) {
            if !std::thread::panicking()
                && TRIGGER.with(|tx| *tx.borrow() == Some(Fault::BothPanic))
            {
                panic!("primary watcher panic");
            }
        }
    }
    let _guard = OnDrop;
    tokio::select! {
        () = triggered(Fault::BothPanic) => panic!("primary watcher panic"),
        () = run => (),
        () = triggered(Fault::WatcherExit) => (),
        () = triggered(Fault::WatcherPanic) => panic!("injected watcher panic"),
    }
}

pub(super) fn close_ready() -> bool {
    TRIGGER.with(|tx| *tx.borrow() == Some(Fault::ClosedReady))
}

fn exercise(fault: Option<Fault>) {
    let _guard = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = LiveNodeHost::build_offline_live_for_test(
        TraderId::from("TRADER-TEST"),
        HyperliquidAdapter::venue_id(),
        AccountId::from("HYPERLIQUID-001"),
        false,
        Some(&path),
        None,
        None,
        false,
        None,
        None,
        None,
    )
    .unwrap();
    let store = RiskConfigStore::new(path);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let closed = fault == Some(Fault::ClosedReady);
        TRIGGER.with(|tx| tx.send_replace(fault.filter(|_| closed)));
        let (ctx, mut hosted) = host.spawn_hosted(Some(tx));
        let gate = ctx.execution.risk_gate.clone();
        gate.on_equity_update(100.into());
        let ready = timeout(
            Duration::from_secs(3),
            hosted.wait_until_ready(&ctx, Duration::from_secs(30)),
        )
        .await
        .expect("startup joined a running node");
        if closed {
            assert!(ready.is_err());
        } else {
            ready.unwrap();
            hosted.arm_unexpected_exit();
            assert!(gate.has_global_event_sync());
            assert!(!gate.reconcile_blocking());
            if fault.is_some() {
                TRIGGER.with(|tx| tx.send_replace(fault));
                let result = timeout(Duration::from_secs(3), rx.recv())
                    .await
                    .expect("unsupervised task exit")
                    .expect("missing exit notification");
                assert!(result.is_err(), "unexpected node success");
                assert!(gate.reconcile_blocking());
                gate.set_reconcile_blocking(false);
                assert!(
                    gate.reconcile_blocking(),
                    "late reconciliation reopened a failed host"
                );
            }
        }
        let result = timeout(Duration::from_secs(10), hosted.stop_and_dispose())
            .await
            .expect("unbounded stop");
        assert_eq!(result.is_err(), fault.is_some(), "{result:?}");
        assert!(!gate.has_global_event_sync());
        assert_eq!(
            store.load_checkpoint().unwrap().unwrap().clean_shutdown,
            fault.is_none()
        );
        assert!(rx.recv().await.is_none(), "duplicate or spurious exit");
        TRIGGER.with(|tx| tx.send_replace(None));
    });
}

#[test]
fn node_panic() {
    exercise(Some(Fault::NodePanic));
}
#[test]
fn unexpected_node_ok() {
    exercise(Some(Fault::NodeOk));
}
#[test]
fn watcher_early_exit() {
    exercise(Some(Fault::WatcherExit));
}
#[test]
fn watcher_panic() {
    exercise(Some(Fault::WatcherPanic));
}
#[test]
fn fault_monitor_panic() {
    exercise(Some(Fault::MonitorPanic));
}
#[test]
fn ready_closed_while_running() {
    exercise(Some(Fault::ClosedReady));
}
#[test]
fn requested_stop_is_clean() {
    exercise(None);
}

#[test]
fn startup_failure_is_not_a_serving_exit() {
    let _guard = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let host = LiveNodeHost::build_offline_live_for_test(
            TraderId::from("TRADER-TEST"),
            HyperliquidAdapter::venue_id(),
            AccountId::from("HYPERLIQUID-001"),
            false,
            None,
            None,
            None,
            false,
            None,
            None,
            Some("injected startup failure".to_owned()),
        )
        .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (ctx, mut hosted) = host.spawn_hosted(Some(tx));
        let ready = hosted.wait_until_ready(&ctx, Duration::from_secs(10)).await;
        assert!(ready.is_err());
        assert!(ctx.execution.risk_gate.reconcile_blocking());
        assert!(hosted.stop_and_dispose().await.is_err());
        assert!(rx.recv().await.is_none());
    });
}

#[test]
fn supervisor_abort_still_notifies_and_fences() {
    let _guard = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-TEST"),
            HyperliquidAdapter::venue_id(),
            nautilus_model::types::Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (ctx, mut hosted) = host.spawn_hosted(Some(tx));
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(5))
            .await
            .unwrap();
        hosted.arm_unexpected_exit();
        hosted.node_task.as_ref().unwrap().abort();
        let err = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("supervisor"));
        assert!(ctx.execution.risk_gate.reconcile_blocking());
        assert!(hosted.stop_and_dispose().await.is_err());
    });
}

#[tokio::test]
async fn finish_propagates_join_error() {
    let (cancel, _) = watch::channel(false);
    let mut guard = WatcherGuard::new(tokio::spawn(async { panic!("watcher join") }));
    assert!(guard.finish(&cancel).await.unwrap_err().is_panic());
}

pub(super) fn stopping() {
    DRAIN.with(|f| {
        if let Some(fault) = f.take() {
            TRIGGER.with(|tx| tx.send_replace(Some(fault)));
        }
    });
}

thread_local! {
    static DRAIN: Cell<Option<Fault>> = const {Cell::new(None)};
    static BEFORE_YIELD: Cell<Option<bool>> = const {Cell::new(None)};
}

fn opening_blocked(gate: &LiveRiskSupervisor) -> bool {
    use crate::risk_guard::ProposedRiskOrder;
    gate.set_reconcile_blocking(false);
    let mut order = ProposedRiskOrder {
        client_order_id: "TEST-OPEN".into(),
        instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
        strategy_id: None,
        side: nautilus_model::enums::OrderSide::Buy,
        price: nautilus_model::types::Price::from("100"),
        quantity: 1.into(),
        reduce_only: false,
        notional: Some(100.into()),
        is_resting_limit: true,
    };
    let denied = gate.admit(std::slice::from_ref(&order)).is_err();
    gate.release(&order.client_order_id);
    order.reduce_only = true;
    gate.admit(&[order]).unwrap();
    gate.admit_cancel(1).unwrap();
    denied
}

pub(super) fn before_yield(gate: &LiveRiskSupervisor) {
    if TRIGGER.with(|tx| *tx.borrow() == Some(Fault::DrainPanic)) {
        BEFORE_YIELD.set(Some(opening_blocked(gate)));
    }
}

fn offline(path: &std::path::Path) -> LiveNodeHost {
    offline_with_path(Some(path))
}

fn offline_with_path(path: Option<&std::path::Path>) -> LiveNodeHost {
    LiveNodeHost::build_offline_live_for_test(
        TraderId::from("TRADER-TEST"),
        HyperliquidAdapter::venue_id(),
        AccountId::from("HYPERLIQUID-001"),
        false,
        path,
        None,
        None,
        false,
        None,
        None,
        None,
    )
    .unwrap()
}

fn shutdown_case(fault: Option<Fault>) {
    let _guard = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = offline(&path);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (ctx, mut hosted) = host.spawn_hosted(Some(tx));
        let gate = &ctx.execution.risk_gate;
        gate.on_equity_update(100.into());
        hosted.arm_unexpected_exit();
        let Some(fault) = fault else {
            drop(hosted);
            assert!(opening_blocked(gate), "drop allowed admission before abort");
            assert!(rx.recv().await.unwrap().is_err());
            return;
        };
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(5))
            .await
            .unwrap();
        let combined = matches!(fault, Fault::BothPanic | Fault::NodeThenDrop);
        if combined {
            TRIGGER.with(|tx| tx.send_replace(Some(fault)));
            assert!(rx.recv().await.unwrap().is_err());
        } else {
            DRAIN.set(Some(fault));
            if fault == Fault::StuckNode {
                tokio::time::pause();
            }
        }
        let err = hosted.stop_and_dispose().await.unwrap_err();
        let detail = format!("{err:#}");
        if combined {
            let primary = if fault == Fault::BothPanic {
                "primary watcher panic"
            } else {
                "LiveNode panicked"
            };
            assert!(detail.contains(primary), "lost first failure: {detail}");
            assert!(
                detail.contains("secondary monitor panic"),
                "lost later JoinError: {detail}"
            );
        } else {
            assert!(rx.recv().await.unwrap().is_err());
            if fault == Fault::DrainPanic {
                assert_eq!(
                    BEFORE_YIELD.take(),
                    Some(true),
                    "late reconcile reopened admission before yield"
                );
            } else {
                assert!(detail.contains("Timed out stopping LiveNode"), "{detail}");
            }
        }
        assert!(rx.recv().await.is_none());
        TRIGGER.with(|tx| tx.send_replace(None));
    });
    drop(rt);
    let store = std::sync::Arc::new(RiskConfigStore::new(path));
    assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
    assert!(
        LiveRiskSupervisor::with_store(store, None)
            .unwrap()
            .is_paused()
    );
}

#[test]
fn drop_before_first_poll() {
    shutdown_case(None);
}
#[test]
fn panic_during_stop() {
    shutdown_case(Some(Fault::DrainPanic));
}
#[test]
fn node_stop_timeout() {
    shutdown_case(Some(Fault::StuckNode));
}
#[test]
fn watcher_and_monitor_panic() {
    shutdown_case(Some(Fault::BothPanic));
}
#[test]
fn node_then_monitor_drop_panic() {
    shutdown_case(Some(Fault::NodeThenDrop));
}

#[cfg(debug_assertions)]
fn clean_barrier(cancel: bool) {
    let _guard = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = offline(&path);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let gate = host.ctx.execution.risk_gate.clone();
    gate.on_equity_update(100.into());
    let (release, wait) = std::sync::mpsc::channel();
    let (entered, reached) = tokio::sync::oneshot::channel();
    let hook = std::sync::Mutex::new(Some((entered, wait)));
    gate.on_persistence_for_test(move |p| {
        if p == "clean-ready" {
            let (tx, rx) = hook.lock().unwrap().take().unwrap();
            tx.send(()).unwrap();
            rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }
    });
    let timed_out = LocalSet::new().block_on(&rt, async {
        if cancel {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let (ctx, mut hosted) = host.spawn_hosted(Some(tx));
            hosted
                .wait_until_ready(&ctx, Duration::from_secs(5))
                .await
                .unwrap();
            hosted.arm_unexpected_exit();
            let task = tokio::task::spawn_local(hosted.stop_and_dispose());
            reached.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert!(rx.recv().await.unwrap().is_err());
            assert!(rx.recv().await.is_none());
            release.send(()).unwrap();
            true
        } else {
            let task = tokio::task::spawn_local(async move {
                gate.finish_live_session(true, Duration::from_secs(1)).await
            });
            reached.await.unwrap();
            tokio::time::pause();
            tokio::time::advance(Duration::from_millis(1400)).await;
            tokio::task::yield_now().await;
            let on_time = task.is_finished();
            release.send(()).unwrap();
            let result = task.await.unwrap();
            on_time && result.is_err()
        }
    });
    drop(rt);
    let store = std::sync::Arc::new(RiskConfigStore::new(path));
    let clean = store.load_checkpoint().unwrap().unwrap().clean_shutdown;
    let restart = LiveRiskSupervisor::with_store(store, None).unwrap();
    assert!(
        timed_out && !clean && restart.is_paused(),
        "clean={clean} paused={} timely={timed_out}",
        restart.is_paused()
    );
}
#[test]
#[cfg(debug_assertions)]
fn cancel_after_clean_authorization() {
    clean_barrier(true);
}
#[test]
#[cfg(debug_assertions)]
fn total_checkpoint_budget() {
    clean_barrier(false);
}

#[cfg(debug_assertions)]
#[derive(Clone, Copy, PartialEq)]
enum CommitCase {
    Persist,
    Directory,
    ReplaceError,
    LateFailure,
}

#[cfg(debug_assertions)]
fn abandoned_commit(case: CommitCase) {
    use std::sync::{Arc, Mutex, mpsc};
    use tokio::runtime::Builder;
    use velo_command::{
        ipc::{Endpoint, LocalListener},
        protocol::Environment,
    };

    let _guard = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let path = store.checkpoint_path();
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let endpoint = Endpoint::with_namespace(
        Environment::Paper,
        &format!("finalize-{}", std::process::id()),
    )
    .unwrap();
    let listener = {
        let _entered = rt.enter();
        LocalListener::bind(&endpoint).unwrap()
    };
    let mut service = LiveRiskSupervisor::own_checkpoint_writers(rt, listener);
    let (rt, _) = service.parts();
    // The offline builder cannot open stores inside Tokio. Install the
    // service's registered gate before starting the actual hosted supervisor.
    let disk = store.clone();
    let gate = rt
        .block_on(rt.spawn_blocking(move || LiveRiskSupervisor::with_store(disk, None)))
        .unwrap()
        .unwrap();
    gate.on_equity_update(100.into());
    let mut host = offline_with_path(None);
    host.ctx.execution.risk_gate = gate.clone();
    let local = LocalSet::new();
    let (release, wait) = mpsc::channel();
    let (entered, reached) = tokio::sync::oneshot::channel();
    let hook = Mutex::new(Some((entered, wait)));
    let point = if case == CommitCase::Directory {
        "clean-replaced"
    } else {
        "clean-persist"
    };
    let target = path.clone();
    gate.on_persistence_for_test(move |p| {
        if p == point {
            if case == CommitCase::ReplaceError {
                // Force a real persist error after staging, retaining dirty.
                std::fs::rename(&target, target.with_extension("old")).unwrap();
                std::fs::create_dir(&target).unwrap();
            }
            let (entered, wait) = hook.lock().unwrap().take().unwrap();
            entered.send(std::thread::current().id()).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
        }
    });
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let phase = local.block_on(rt, async {
        let (ctx, mut hosted) = host.spawn_hosted(Some(tx));
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(5))
            .await
            .unwrap();
        hosted.arm_unexpected_exit();
        let phase = hosted.phase.clone();
        let request = tokio::task::spawn_local(hosted.stop_and_dispose());
        assert_ne!(reached.await.unwrap(), std::thread::current().id());
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        if matches!(case, CommitCase::ReplaceError | CommitCase::LateFailure) {
            gate.mark_abnormal_exit();
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(31)).await;
            tokio::task::yield_now().await;
        }
        assert!(
            gate.finish_live_session(true, Duration::from_secs(1))
                .await
                .is_err()
        );
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert!(phase.get() == HostPhase::Serving);
        phase
    });
    // Only the service owner can now drive this LocalSet. The other runtime
    // probes the same endpoint before unblocking the publisher.
    let (start, drive) = mpsc::channel();
    local.spawn_local(async move {
        start.send(()).unwrap();
    });
    let probe = std::thread::spawn(move || {
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let _entered = rt.enter();
        drive.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(LocalListener::bind(&endpoint).is_err());
        release.send(()).unwrap();
        endpoint
    });
    let result = service.shutdown_with_local_set(local);
    let endpoint = probe.join().unwrap();
    let probe_rt = Builder::new_current_thread().enable_all().build().unwrap();
    let _rebound = {
        let _entered = probe_rt.enter();
        LocalListener::bind(&endpoint).unwrap()
    };
    if matches!(case, CommitCase::ReplaceError | CommitCase::LateFailure) {
        let message = result.unwrap_err().message;
        assert!(
            message.contains("Service failure")
                && message.contains("deadline")
                && message.contains(&path.display().to_string()),
            "{message}"
        );
        if case == CommitCase::ReplaceError {
            assert!(
                message.contains("not replaced") && message.contains("persist"),
                "{message}"
            );
            std::fs::remove_dir(&path).unwrap();
            std::fs::rename(path.with_extension("old"), &path).unwrap();
        } else {
            assert!(message.contains("replaced"));
        }
        assert!(phase.get() == HostPhase::Failed);
        assert_eq!(rx.try_recv().unwrap().unwrap_err().to_string(), message);
    } else {
        result.unwrap();
        assert!(phase.get() == HostPhase::Stopped);
    }
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
    assert_eq!(
        store.load_checkpoint().unwrap().unwrap().clean_shutdown,
        case != CommitCase::ReplaceError
    );
    assert_eq!(
        LiveRiskSupervisor::with_store(store, None)
            .unwrap()
            .is_paused(),
        case == CommitCase::ReplaceError
    );
}

#[cfg(debug_assertions)]
#[test]
fn owner_collects_after_cancel_during_persist() {
    abandoned_commit(CommitCase::Persist);
}
#[cfg(debug_assertions)]
#[test]
fn owner_collects_after_cancel_during_directory_sync() {
    abandoned_commit(CommitCase::Directory);
}
#[cfg(debug_assertions)]
#[test]
fn owner_preserves_replacement_error_and_late_failure() {
    abandoned_commit(CommitCase::ReplaceError);
}
#[cfg(debug_assertions)]
#[test]
fn owner_reports_failure_after_authorization() {
    abandoned_commit(CommitCase::LateFailure);
}
