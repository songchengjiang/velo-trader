//! Exercise the typed command and its blocking persistence worker offline.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use nautilus_model::identifiers::{AccountId, TraderId};
use tokio::{runtime::Builder, task::LocalSet};
use velo_command::command::Command;
use velo_venues::{HyperliquidAdapter, OrderDenial, OrderGate};
use velod::{
    RiskConfigStore,
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost},
    risk_guard::OpeningGate,
};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Window {
    Before,
    After,
    Reconnected,
}

#[derive(Debug)]
struct Disconnect {
    path: std::path::PathBuf,
    window: Window,
    connection: OrderGate,
    opening: OrderGate,
    seen_written: AtomicBool,
}

impl OpeningGate for Disconnect {
    fn close(&self) {}
    fn open(&self) {}
    fn account_snapshot_current(&self) -> bool {
        // Observe the real replacement, without racing the worker on a timer.
        let cfg = RiskConfigStore::new(self.path.clone()).load().unwrap();
        let changed = !cfg.per_strategy.get("S-001").is_some_and(|s| s.paused);
        if changed {
            self.seen_written.store(true, Ordering::Release);
        }
        if self.window == Window::Before || changed {
            self.connection.close();
            if self.window == Window::Reconnected {
                let generation = self.connection.state().generation;
                self.connection.open(generation);
                self.opening.confirm_account_snapshot(generation);
            }
        }
        self.opening.account_snapshot_current()
    }
}

fn fixture(path: &std::path::Path) -> LiveNodeHost {
    LiveNodeHost::build_offline_live_for_test(
        TraderId::from("TRADER-TEST"),
        HyperliquidAdapter::venue_id(),
        AccountId::from("HYPERLIQUID-001"),
        false,
        Some(path),
        None,
        None,
        false,
        None,
        None,
        None,
    )
    .unwrap()
}

#[test]
fn published_resume_cannot_release_newer_nuke() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = fixture(&path);
    let gate = &host.ctx.execution.risk_gate;
    gate.on_equity_update(100.into());
    gate.set_paused(true, None).unwrap();
    let epoch = gate.resume_epoch().unwrap();
    let mut staged = gate.prepare_resume(epoch).unwrap();
    staged.verify().unwrap();
    staged.commit().unwrap();
    staged.publish().unwrap();
    gate.latch_emergency(&host.ctx.node.risk_engine);
    assert_eq!(staged.finish().unwrap_err().code, "resume_superseded");
    assert!(gate.emergency_latched() && gate.is_paused());
    assert!(!gate.resume_is_current(epoch));
    assert_eq!(gate.config(), RiskConfigStore::new(path).load().unwrap());
}

fn exercise(expression: &str, window: Window) {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = fixture(&path);
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    LocalSet::new().block_on(&rt, async {
        let ctx = &host.ctx;
        let gate = &ctx.execution.risk_gate;
        gate.on_equity_update(100.into());
        let pause =
            Command::parse_repl("risk set --strategy S-001 --strategy-paused true").unwrap();
        ctx.execute_manual_command(&pause, None).await.unwrap();
        let old = gate.config();
        assert!(old.per_strategy["S-001"].paused);
        let connection = OrderGate::new(OrderDenial::Disconnected);
        connection.open(0);
        let opening = OrderGate::new(OrderDenial::RiskPaused);
        opening.bind_account_connection(&connection);
        opening.confirm_account_snapshot(0);
        let snapshot = Arc::new(Disconnect {
            path: path.clone(),
            connection: connection.clone(),
            opening,
            window,
            seen_written: AtomicBool::new(false),
        });
        let read = snapshot.opening.clone();
        let commit = read.clone();
        gate.bind_account_snapshot(
            move || read.account_snapshot_epoch(),
            move |epoch, unlink| commit.with_current_account_snapshot(epoch, unlink),
        );
        gate.register_opening_gate(snapshot.clone());
        let cmd = Command::parse_repl(expression).unwrap();
        let result = ctx.execute_manual_command(&cmd, None).await;
        assert!(result.is_err(), "{expression} succeeded on stale snapshot");
        assert_eq!(result.unwrap_err().code, "recovery_in_progress");
        assert_eq!(
            snapshot.seen_written.load(Ordering::Acquire),
            window != Window::Before
        );
        assert_eq!(
            snapshot.opening.account_snapshot_current(),
            window == Window::Reconnected
        );
        assert_eq!(gate.config(), old);
        assert_eq!(RiskConfigStore::new(path).load().unwrap(), old);
        assert!(gate.status().per_strategy["S-001"].paused);
        gate.admit_cancel(1).unwrap();
    });
}

#[test]
fn strategy_resume_disconnect_before_write() {
    exercise(
        "risk set --strategy S-001 --strategy-paused false",
        Window::Before,
    );
}

#[test]
fn strategy_resume_disconnect_after_write() {
    exercise(
        "risk set --strategy S-001 --strategy-paused false",
        Window::After,
    );
}

#[test]
fn strategy_resume_reconnected_after_write() {
    exercise(
        "risk set --strategy S-001 --strategy-paused false",
        Window::Reconnected,
    );
}

#[test]
fn strategy_clear_disconnect_before_write() {
    exercise("risk clear --strategy S-001", Window::Before);
}

#[test]
fn strategy_clear_disconnect_after_write() {
    exercise("risk clear --strategy S-001", Window::After);
}

#[test]
fn clear_all_disconnect_before_write() {
    exercise("risk clear", Window::Before);
}

#[test]
fn clear_all_disconnect_after_write() {
    exercise("risk clear", Window::After);
}

#[test]
fn clear_all_reconnected_after_write() {
    exercise("risk clear", Window::Reconnected);
}
