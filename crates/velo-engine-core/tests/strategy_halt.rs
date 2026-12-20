//! Superseded operator decisions must preserve strategy circuits through restart.
#![cfg(debug_assertions)]
use nautilus_model::{
    enums::OrderSide,
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    types::Price,
};
use std::{
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};
use velo_engine_core::{
    RiskConfigStore,
    risk_guard::{ProposedRiskOrder, RiskLimitUpdate, VeloRiskGuard},
};

const S: &str = "STRAT-1";

fn order(id: &str) -> ProposedRiskOrder {
    let price = Price::from("10");
    ProposedRiskOrder {
        client_order_id: ClientOrderId::from(id),
        instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        strategy_id: Some(StrategyId::from(S)),
        side: OrderSide::Buy,
        price,
        quantity: 1.into(),
        reduce_only: false,
        notional: Some(price.as_decimal()),
        is_resting_limit: true,
    }
}

fn fixture() -> (tempfile::TempDir, VeloRiskGuard) {
    let dir = tempfile::tempdir().unwrap();
    let gate = VeloRiskGuard::with_store(
        Arc::new(RiskConfigStore::new(dir.path().join("risk.json"))),
        None,
    )
    .unwrap();
    gate.on_equity_update(100.into());
    gate.bind_account_snapshot(|| Some((1, 1)), |_, unlink| Some(unlink()));
    gate.configure(
        RiskLimitUpdate {
            strategy: Some(S.into()),
            max_consecutive_rejections: Some(1),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.admit(&[order("before"), order("second")]).unwrap();
    gate.set_strategy_paused(S, true).unwrap();
    (dir, gate)
}

fn intent() -> RiskLimitUpdate {
    RiskLimitUpdate {
        strategy: Some(S.into()),
        ..Default::default()
    }
}

fn reject(g: &VeloRiskGuard) {
    g.on_order_rejected(&ClientOrderId::from("before"));
    let s = g.status().per_strategy[S].clone();
    assert!(s.paused && s.halt_reason.is_some() && s.consecutive_rejections == 1);
    assert_eq!(
        g.admit(&[order("while_halted")]).unwrap_err().code,
        "strategy_halted"
    );
}

fn expect_still_paused(g: &VeloRiskGuard, dir: &tempfile::TempDir, count: u32) {
    let s = &g.status().per_strategy[S];
    assert!(s.paused && s.halt_reason.is_some());
    assert_eq!(s.consecutive_rejections, count);
    assert_eq!(
        g.admit(&[order("check_after")]).unwrap_err().code,
        "strategy_halted"
    );
    let store = RiskConfigStore::new(dir.path().join("risk.json"));
    assert_eq!(g.config(), store.load().unwrap());
    // Capture the crash image before Drop or any clean shutdown can flush it.
    let image = tempfile::tempdir().unwrap();
    let copy = Arc::new(RiskConfigStore::new(image.path().join("risk.json")));
    std::fs::copy(store.path(), copy.path()).unwrap();
    std::fs::copy(store.checkpoint_path(), copy.checkpoint_path()).unwrap();
    assert!(!copy.load_checkpoint().unwrap().unwrap().clean_shutdown);
    let restarted = VeloRiskGuard::with_store(copy, None).unwrap();
    restarted.on_equity_update(100.into());
    restarted.set_paused(false, None).unwrap();
    let s = &restarted.status().per_strategy[S];
    assert!(s.paused && s.halt_reason.is_some());
    assert_eq!(s.consecutive_rejections, count);
    assert_eq!(
        restarted.admit(&[order("still")]).unwrap_err().code,
        "strategy_halted"
    );
    let status = restarted.set_strategy_paused(S, false).unwrap();
    assert_eq!(status.per_strategy[S].consecutive_rejections, 0);
    assert!(status.per_strategy[S].halt_reason.is_none());
    restarted.admit(&[order("released")]).unwrap();
}

#[test]
fn earlier_resume_queued_before_new_rejection() {
    let (dir, g) = fixture();
    let old = g
        .clone()
        .prepare_configuration(intent(), Some(false))
        .unwrap();
    reject(&g);
    assert_eq!(old().unwrap_err().code, "resume_superseded");
    expect_still_paused(&g, &dir, 1);
}

#[test]
fn earlier_resume_persisting_when_rejected() {
    let (dir, g) = fixture();
    let (tx, rx) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    g.on_persistence_for_test(move |point| {
        if point == "strategy-before" {
            tx.send(()).unwrap();
            wait.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
    });
    let old = g
        .clone()
        .prepare_configuration(intent(), Some(false))
        .unwrap();
    let worker = thread::spawn(old);
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    reject(&g);
    release.send(()).unwrap();
    assert_eq!(
        worker.join().unwrap().unwrap_err().code,
        "resume_superseded"
    );
    expect_still_paused(&g, &dir, 1);
}

#[test]
fn control_explicit_resume_after_rejection() {
    let (_dir, g) = fixture();
    reject(&g);
    let resume = g
        .clone()
        .prepare_configuration(intent(), Some(false))
        .unwrap();
    resume().unwrap();
    assert!(!g.status().per_strategy[S].paused);
    g.admit(&[order("after_manual_reset")]).unwrap();
}

#[test]
fn control_new_global_pause_wins() {
    let (_dir, g) = fixture();
    let old = g
        .clone()
        .prepare_configuration(intent(), Some(false))
        .unwrap();
    g.set_paused(true, None).unwrap();
    assert_eq!(old().unwrap_err().code, "resume_superseded");
    assert!(g.admit(&[order("after_global")]).is_err());
}

fn block_retirement(g: &VeloRiskGuard, after: bool) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (signal, started) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    g.bind_account_snapshot(
        || Some((2, 1)),
        move |_, unlink| {
            let block = || {
                signal.send(()).unwrap();
                wait.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            };
            if !after {
                block();
            }
            let result = unlink();
            if after {
                block();
            }
            Some(result)
        },
    );
    (started, release)
}

#[test]
fn slow_marker_can_hold_global_gate() {
    let (_dir, g) = fixture();
    let (started, release) = block_retirement(&g, false);
    let resume = g
        .clone()
        .prepare_configuration(intent(), Some(false))
        .unwrap();
    let worker = thread::spawn(resume);
    started.recv_timeout(Duration::from_secs(10)).unwrap();
    let (tx, rx) = mpsc::channel();
    let (ready, go) = mpsc::channel();
    let gate = g.clone();
    let other = thread::spawn(move || {
        ready.send(()).unwrap();
        let t = Instant::now();
        let guard = gate.begin_halt(None);
        tx.send(t.elapsed()).unwrap();
        guard.persist().unwrap();
    });
    go.recv_timeout(Duration::from_secs(10)).unwrap();
    let blocked = rx.recv_timeout(Duration::from_millis(160));
    release.send(()).unwrap();
    let blocked_for = blocked.expect("begin_halt waited for the unlink callback");
    println!(
        "begin_halt elapsed while the unlink callback was blocked (160ms deadline) {:?}",
        blocked_for
    );
    let result = worker.join().unwrap();
    other.join().unwrap();
    assert!(blocked_for < Duration::from_millis(160));
    assert_eq!(result.unwrap_err().code, "resume_superseded");
    assert!(g.is_paused() && g.config().paused);
}

#[test]
fn already_halted_rejection_expires_resume() {
    let (dir, g) = fixture();
    reject(&g);
    let old = g
        .clone()
        .prepare_configuration(intent(), Some(false))
        .unwrap();
    g.on_order_rejected(&ClientOrderId::from("second"));
    assert_eq!(old().unwrap_err().code, "resume_superseded");
    expect_still_paused(&g, &dir, 2);
}

#[test]
fn repeated_pause_and_clear_recreate_never_reuse_epochs() {
    let (_dir, g) = fixture();
    for recreate in [false, true] {
        let old = g
            .clone()
            .prepare_configuration(intent(), Some(false))
            .unwrap();
        if recreate {
            g.clear_strategy_limits(S).unwrap();
        }
        let pause = g
            .clone()
            .prepare_configuration(intent(), Some(true))
            .unwrap();
        pause().unwrap();
        assert_eq!(old().unwrap_err().code, "resume_superseded");
        assert!(g.config().per_strategy[S].paused);
    }
}

#[test]
fn sibling_rejection_does_not_expire_resume() {
    let (_dir, g) = fixture();
    let sibling = "STRAT-2";
    g.set_strategy_paused(sibling, true).unwrap();
    let old = g
        .clone()
        .prepare_configuration(
            RiskLimitUpdate {
                strategy: Some(sibling.into()),
                ..Default::default()
            },
            Some(false),
        )
        .unwrap();
    reject(&g);
    old().unwrap();
    assert!(!g.status().per_strategy[sibling].paused);
    assert!(g.status().per_strategy[S].paused);
}

#[test]
fn global_resume_does_not_acknowledge_strategy_rejection() {
    let (_dir, g) = fixture();
    g.set_paused(true, None).unwrap();
    let epoch = g.resume_epoch().unwrap();
    let mut staged = g.prepare_resume(epoch).unwrap();
    g.on_order_rejected(&ClientOrderId::from("before"));
    staged.verify().unwrap();
    staged.commit().unwrap();
    staged.publish().unwrap();
    staged.finish().unwrap();
    assert!(!g.is_paused());
    assert_eq!(
        g.admit(&[order("after")]).unwrap_err().code,
        "strategy_halted"
    );
}

#[test]
fn sibling_rejections_before_and_during_clear_do_not_veto_unlink() {
    let (_dir, g) = fixture();
    let sibling = "STRAT-2";
    g.set_strategy_paused(sibling, true).unwrap();
    let (started, release) = block_retirement(&g, false);
    let epoch = g.resume_epoch_for(Some(sibling)).unwrap();
    reject(&g);
    let worker = g.clone();
    let request = thread::spawn(move || worker.clear_at(Some(sibling), epoch));
    started.recv_timeout(Duration::from_secs(10)).unwrap();
    g.on_order_rejected(&ClientOrderId::from("second"));
    release.send(()).unwrap();
    let status = request.join().unwrap().unwrap();
    assert!(!status.per_strategy.contains_key(sibling));
    assert!(status.per_strategy[S].paused);
    assert_eq!(status.per_strategy[S].consecutive_rejections, 2);
}

#[test]
fn failed_json_repair_after_unlink_reinstates_restart_veto() {
    for global in [true, false] {
        let (dir, g) = fixture();
        if global {
            g.set_paused(true, None).unwrap();
        }
        let previous = g.config();
        let path = dir.path().join("risk.json");
        let candidate = dir.path().join("candidate");
        let marker = path.with_extension(if global {
            "resume-pending"
        } else {
            "strategy-pending"
        });
        let path_for_callback = path.clone();
        let candidate_for_callback = candidate.clone();
        g.bind_account_snapshot(
            || Some((2, 1)),
            move |_, unlink| {
                unlink().unwrap();
                std::fs::rename(&path_for_callback, &candidate_for_callback).unwrap();
                std::fs::create_dir(&path_for_callback).unwrap();
                Some(Err(std::io::Error::other("failure after unlink")))
            },
        );
        let result = if global {
            g.set_paused(false, None)
        } else {
            g.clear_limits(None)
        };
        assert_eq!(result.unwrap_err().code, "risk_persist_failed");
        assert!(g.is_paused() && marker.exists());
        assert_eq!(g.config(), previous);
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(candidate, &path).unwrap();
        assert_eq!(
            g.flush_risk_state().unwrap_err().code,
            "risk_persist_failed"
        );
        let restart =
            VeloRiskGuard::with_store(Arc::new(RiskConfigStore::new(path)), None).unwrap();
        assert_eq!(restart.config(), previous);
    }
}

#[test]
fn reconciliation_during_retirement_respects_the_unlink_boundary() {
    for after in [false, true] {
        let (dir, g) = fixture();
        g.set_paused(true, None).unwrap();
        let (started, release) = block_retirement(&g, after);
        let worker = g.clone();
        let request = thread::spawn(move || worker.set_paused(false, None));
        started.recv_timeout(Duration::from_secs(10)).unwrap();
        g.set_reconcile_blocking(true);
        g.set_reconcile_blocking(false);
        release.send(()).unwrap();
        let error = request.join().unwrap().unwrap_err();
        assert_eq!(
            error.code,
            if after {
                "resume_committed_reconciling"
            } else {
                "recovery_in_progress"
            }
        );
        assert!(g.is_paused());
        assert_eq!(g.config().paused, !after);
        assert_eq!(
            RiskConfigStore::new(dir.path().join("risk.json"))
                .load()
                .unwrap(),
            g.config()
        );
    }
}

#[test]
fn rejection_after_strategy_commit_invalidates_its_receipt() {
    let (dir, g) = fixture();
    let once = Mutex::new(Some(g.clone()));
    g.on_persistence_for_test(move |point| {
        if point == "strategy-after" {
            once.lock()
                .unwrap()
                .take()
                .unwrap()
                .on_order_rejected(&ClientOrderId::from("before"));
        }
    });
    assert_eq!(
        g.set_strategy_paused(S, false).unwrap_err().code,
        "resume_superseded"
    );
    // The operator pause was already retired, but the new circuit wins.
    assert!(!g.config().per_strategy[S].paused);
    expect_still_paused(&g, &dir, 1);
}
