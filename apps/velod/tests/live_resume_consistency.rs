//! Exercise the typed command and its blocking persistence worker offline.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use nautilus_model::identifiers::{AccountId, TraderId};
use tokio::{runtime::Builder, task::LocalSet};
use velo_command::command::Command;
use velo_venues::HyperliquidAdapter;
use velod::{
    RiskConfigStore,
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost},
    risk_guard::OpeningGate,
};

#[derive(Debug)]
struct Disconnect {
    path: std::path::PathBuf,
    before: bool,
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
        !self.before && !changed
    }
}

fn exercise(expression: &str, before: bool) {
    let _guard = LIVE_NODE_TEST_LOCK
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
        let snapshot = Arc::new(Disconnect {
            path: path.clone(),
            before,
            seen_written: AtomicBool::new(false),
        });
        gate.register_opening_gate(snapshot.clone());
        let cmd = Command::parse_repl(expression).unwrap();
        let result = ctx.execute_manual_command(&cmd, None).await;
        assert!(result.is_err(), "{expression} succeeded on stale snapshot");
        assert_eq!(result.unwrap_err().code, "recovery_in_progress");
        assert_eq!(snapshot.seen_written.load(Ordering::Acquire), !before);
        assert_eq!(gate.config(), old);
        assert_eq!(RiskConfigStore::new(path).load().unwrap(), old);
        assert!(gate.status().per_strategy["S-001"].paused);
        gate.admit_cancel(1).unwrap();
    });
}

#[test]
fn strategy_resume_disconnect_before_write() {
    exercise("risk set --strategy S-001 --strategy-paused false", true);
}

#[test]
fn strategy_resume_disconnect_after_write() {
    exercise("risk set --strategy S-001 --strategy-paused false", false);
}

#[test]
fn strategy_clear_disconnect_after_write() {
    exercise("risk clear --strategy S-001", false);
}

#[test]
fn clear_all_disconnect_before_write() {
    exercise("risk clear", true);
}

#[test]
fn clear_all_disconnect_after_write() {
    exercise("risk clear", false);
}
