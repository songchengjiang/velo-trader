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
        res = run => res,
        () = triggered(Fault::NodeOk) => Ok(()),
        () = triggered(Fault::NodePanic) => panic!("injected node panic"),
    }
}

pub(super) async fn monitor(run: impl Future<Output = ()>) {
    tokio::select! {
        () = run => (),
        () = triggered(Fault::MonitorPanic) => panic!("injected monitor panic"),
    }
}

pub(super) async fn watcher(run: impl Future<Output = ()>) {
    tokio::select! {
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
