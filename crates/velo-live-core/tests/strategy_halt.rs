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
use velo_live_core::risk_supervisor::{LiveRiskSupervisor, ProposedRiskOrder, RiskLimitUpdate};
use velo_storage::RiskConfigStore;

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

fn fixture() -> (tempfile::TempDir, LiveRiskSupervisor) {
    let dir = tempfile::tempdir().unwrap();
    let gate = LiveRiskSupervisor::with_store(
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

fn reject(g: &LiveRiskSupervisor) {
    g.on_order_rejected(&ClientOrderId::from("before"));
    let s = g.status().per_strategy[S].clone();
    assert!(s.paused && s.halt_reason.is_some() && s.consecutive_rejections == 1);
    assert_eq!(
        g.admit(&[order("while_halted")]).unwrap_err().code,
        "strategy_halted"
    );
}

fn expect_still_paused(g: &LiveRiskSupervisor, dir: &tempfile::TempDir, count: u32) {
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
    let restarted = LiveRiskSupervisor::with_store(copy, None).unwrap();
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

fn block_retirement(g: &LiveRiskSupervisor, after: bool) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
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
            LiveRiskSupervisor::with_store(Arc::new(RiskConfigStore::new(path)), None).unwrap();
        assert_eq!(restart.config(), previous);
    }
}

#[test]
fn stale_before_unlink_and_failed_unlink_both_repair_the_operator_pause() {
    use std::sync::atomic::{AtomicU64, Ordering};

    for attempt_unlink in [false, true] {
        let (dir, gate) = fixture();
        gate.set_paused(true, None).unwrap();
        let store = RiskConfigStore::new(dir.path().join("risk.json"));
        let marker = store.path().with_extension("resume-pending");
        let path = marker.clone();
        let revision = Arc::new(AtomicU64::new(1));
        let read = revision.clone();
        gate.bind_account_snapshot(
            move || Some((0, read.load(Ordering::Acquire))),
            move |expected, unlink| {
                assert!(path.is_file());
                assert_eq!(expected, (0, 1));
                revision.store(2, Ordering::Release);
                if !attempt_unlink {
                    return None;
                }
                // The account changed during an attempted unlink. Force the
                // real remove_file to fail and restore the original veto.
                let held = path.with_extension("held");
                std::fs::rename(&path, &held).unwrap();
                std::fs::create_dir(&path).unwrap();
                let result = unlink();
                assert!(result.is_err());
                std::fs::remove_dir(&path).unwrap();
                std::fs::rename(held, &path).unwrap();
                Some(result)
            },
        );
        let error = gate.set_paused(false, None).unwrap_err();
        assert_eq!(
            error.code,
            if attempt_unlink {
                "risk_persist_failed"
            } else {
                "recovery_in_progress"
            }
        );
        assert!(marker.is_file() && store.load().unwrap().paused);
        assert!(gate.is_paused() && gate.config().paused);
        assert!(gate.admit(&[order("denied")]).is_err());
    }
}

#[test]
fn dirty_checkpoint_fences_a_crash_after_unlink_before_resume_receipt() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let gate = LiveRiskSupervisor::with_store(store.clone(), None).unwrap();
    gate.on_equity_update(100.into());
    gate.set_paused(true, None).unwrap();
    let image = tempfile::tempdir().unwrap();
    let copy = Arc::new(RiskConfigStore::new(image.path().join("risk.json")));
    let crash = copy.clone();
    let revision = Arc::new(AtomicU64::new(1));
    let read = revision.clone();
    gate.bind_account_snapshot(
        move || Some((0, read.load(Ordering::Acquire))),
        move |expected, unlink| {
            assert_eq!(expected, (0, 1));
            revision.store(3, Ordering::Release); // revoke and reconfirm
            unlink().unwrap();
            assert!(
                !store
                    .path()
                    .with_extension("resume-pending")
                    .try_exists()
                    .unwrap()
            );
            std::fs::copy(store.path(), crash.path()).unwrap();
            std::fs::copy(store.checkpoint_path(), crash.checkpoint_path()).unwrap();
            Some(Ok(()))
        },
    );
    let error = gate.set_paused(false, None).unwrap_err();
    assert_eq!(error.code, "resume_committed_reconciling");
    assert!(gate.is_paused() && !gate.config().paused);
    assert!(!copy.load().unwrap().paused);
    let checkpoint = copy.load_checkpoint().unwrap().unwrap();
    assert!(!checkpoint.clean_shutdown && checkpoint.breach.is_none());
    let restarted = LiveRiskSupervisor::with_store(copy, None).unwrap();
    restarted.on_equity_update(100.into());
    assert!(restarted.is_paused());
    assert!(
        restarted
            .status()
            .halt_reason
            .unwrap()
            .contains("Unclean shutdown")
    );
    assert!(restarted.admit(&[order("dirty")]).is_err());
    restarted.set_paused(false, None).unwrap();
    restarted.admit(&[order("verified")]).unwrap();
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

mod clear_crash {
    use super::*;
    use std::fs;

    const OTHER: &str = "STRAT-2";

    fn store(dir: &tempfile::TempDir) -> Arc<RiskConfigStore> {
        let mut store = RiskConfigStore::new(dir.path().join("risk.json"));
        store.scope_checkpoint("wallet-a").unwrap();
        Arc::new(store)
    }

    // The writer runs independently of persist_lock. Observe a real published
    // checkpoint without asking the in-flight command to finish or flush.
    fn wait_for_rejection(store: &RiskConfigStore) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let checkpoint = store.load_checkpoint().unwrap().unwrap();
            assert!(!checkpoint.clean_shutdown);
            let state = &checkpoint.per_strategy[S];
            if state.breach.is_some() && state.consecutive_rejections == 1 {
                return;
            }
            assert!(Instant::now() < deadline, "missing rejection checkpoint");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn snapshot(source: &tempfile::TempDir) -> tempfile::TempDir {
        let image = tempfile::tempdir().unwrap();
        // Include any recovery records, not just the JSON and checkpoint.
        for entry in fs::read_dir(source.path()).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), image.path().join(entry.file_name())).unwrap();
        }
        image
    }

    fn check_restart(image: &tempfile::TempDir, window: &str) {
        let copy = store(image);
        let has_limit = copy.load().unwrap().per_strategy.contains_key(S);
        let checkpoint = copy.load_checkpoint().unwrap().unwrap();
        let circuit = &checkpoint.per_strategy[S];
        assert!(!checkpoint.clean_shutdown);
        assert!(circuit.breach.is_some() && circuit.consecutive_rejections == 1);
        let restarted = LiveRiskSupervisor::with_store(copy.clone(), None).unwrap();
        let boot = copy.load_checkpoint().unwrap().unwrap();
        restarted.on_equity_update(100.into());
        assert!(restarted.is_paused());
        assert!(restarted.admit(&[order("dirty")]).is_err());
        restarted.set_paused(false, None).unwrap();
        let status = restarted.status();
        let persisted = copy.load_checkpoint().unwrap().unwrap();
        let result = restarted.admit(&[order("fresh")]);
        let mut other = order("unrelated");
        other.strategy_id = Some(StrategyId::from(OTHER));
        let sibling = restarted.admit(&[other]);
        println!(
            "{window} config_s={has_limit} checkpoint_s=breach/1 boot_checkpoint_s={} restored_s={} checkpoint_after_s={} global_paused={} admit_s={result:?} admit_s2={sibling:?}",
            boot.per_strategy.contains_key(S),
            status.per_strategy.contains_key(S),
            persisted.per_strategy.contains_key(S),
            status.paused,
        );
        assert!(!status.paused);
        sibling.unwrap();
        assert_eq!(
            result.err().map(|e| e.code).as_deref(),
            Some("strategy_halted"),
            "{window}: global recovery alone must not release the rejected strategy"
        );
        let s = &status.per_strategy[S];
        assert!(s.paused);
        assert_eq!(s.halt_reason, circuit.breach);
        assert_eq!(s.consecutive_rejections, 1);
        assert_eq!(s.max_consecutive_rejections, Some(1));
    }

    fn active_strategies() -> (tempfile::TempDir, LiveRiskSupervisor) {
        let dir = tempfile::tempdir().unwrap();
        let gate = LiveRiskSupervisor::with_store(store(&dir), None).unwrap();
        gate.on_equity_update(100.into());
        for sid in [S, OTHER] {
            gate.configure(
                RiskLimitUpdate {
                    strategy: Some(sid.into()),
                    max_consecutive_rejections: Some(1),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        }
        gate.admit(&[order("before")]).unwrap();
        (dir, gate)
    }

    fn race(target: Option<&'static str>, after_unlink: bool) {
        let (dir, gate) = active_strategies();
        let live = store(&dir);
        let old = gate.config();
        let backup = live.path().with_extension("strategy-pending");
        let staged = backup.clone();
        gate.on_persistence_for_test(move |point| {
            if point == "strategy-before" {
                assert!(staged.is_file());
            }
        });
        let (entered, release) = block_retirement(&gate, after_unlink);
        let worker = gate.clone();
        let clear = thread::spawn(move || match target {
            Some(sid) => worker.clear_strategy_limits(sid),
            None => worker.clear_limits(None),
        });
        entered.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(backup.exists(), !after_unlink);
        reject(&gate);
        wait_for_rejection(&live);
        let during = snapshot(&dir);
        assert!(!clear.is_finished());
        release.send(()).unwrap();
        let result = clear.join().unwrap();
        if target == Some(OTHER) {
            result.unwrap();
            assert!(!gate.config().per_strategy.contains_key(OTHER));
        } else {
            assert_eq!(result.unwrap_err().code, "resume_superseded");
            assert_eq!(gate.config(), old);
        }
        assert_eq!(live.load().unwrap(), gate.config());
        let returned = snapshot(&dir);
        println!("target={target:?} after_unlink={after_unlink}");
        check_restart(&returned, "after-return");
        check_restart(&during, "in-callback");
    }

    #[test]
    fn rejection_after_strategy_unlink_survives_crash() {
        race(Some(S), true);
    }

    #[test]
    fn rejection_after_all_unlink_survives_crash() {
        race(None, true);
    }

    #[test]
    fn rejection_before_unlink_survives_crash() {
        race(Some(S), false);
        race(None, false);
    }

    #[test]
    fn clearing_only_the_sibling_preserves_rejection() {
        race(Some(OTHER), true);
    }

    #[test]
    fn concurrent_reconciliation_does_not_skip_the_rejection_checkpoint() {
        for target in [Some(S), None] {
            let (dir, gate) = active_strategies();
            let epoch = gate.resume_epoch_for(target).unwrap();
            gate.set_reconcile_blocking(true);
            gate.on_order_rejected(&ClientOrderId::from("before"));
            let error = gate.clear_at(target, epoch).unwrap_err();
            // No flush or wait. The command receipt is the barrier.
            let image = snapshot(&dir);
            println!("queued reconciliation: {}", error.code);
            check_restart(&image, "early return");
            assert_eq!(error.code, "resume_superseded");
        }
    }

    fn failed_repair(block_marker: bool) {
        for target in [Some(S), None] {
            let (dir, gate) = active_strategies();
            let live = store(&dir);
            let old = gate.config();
            let backup = live.path().with_extension("strategy-pending");
            let held = live.path().with_extension("candidate");
            let (entered, release) = block_retirement(&gate, true);
            let worker = gate.clone();
            let clear = thread::spawn(move || match target {
                Some(sid) => worker.clear_strategy_limits(sid),
                None => worker.clear_limits(None),
            });
            entered.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(!backup.exists());
            reject(&gate);
            wait_for_rejection(&live);
            fs::rename(live.path(), &held).unwrap();
            fs::create_dir(live.path()).unwrap();
            if block_marker {
                fs::create_dir(&backup).unwrap();
            }
            release.send(()).unwrap();
            let error = clear.join().unwrap().unwrap_err();
            assert_eq!(error.code, "risk_persist_failed");
            assert!(gate.is_paused() && gate.admit(&[order("blocked")]).is_err());
            assert_eq!(gate.config(), old);
            assert_eq!(gate.status().per_strategy[S].consecutive_rejections, 1);
            // Restore access, leaving the last successfully published files intact.
            fs::remove_dir(live.path()).unwrap();
            fs::rename(held, live.path()).unwrap();
            if block_marker {
                fs::remove_dir(&backup).unwrap();
            } else {
                assert!(backup.is_file());
            }
            let image = snapshot(&dir);
            check_restart(&image, "failed repair");
            assert_eq!(store(&image).load().unwrap(), old);
        }
    }

    #[test]
    fn failed_json_repair_keeps_the_rejection() {
        failed_repair(false);
    }

    #[test]
    fn failed_json_and_marker_repair_keep_the_rejection() {
        failed_repair(true);
    }

    #[test]
    fn a_clear_epoch_cannot_be_reused_for_another_scope() {
        let (_dir, gate) = active_strategies();
        let old = gate.config();
        for (issued, target) in [(None, Some(S)), (Some(OTHER), Some(S)), (Some(S), None)] {
            let epoch = gate.resume_epoch_for(issued).unwrap();
            assert_eq!(
                gate.clear_at(target, epoch).unwrap_err().code,
                "resume_superseded"
            );
            assert_eq!(gate.config(), old);
        }
    }

    #[test]
    fn explicit_clear_after_rejection_survives_restart() {
        for target in [Some(S), None] {
            let (dir, gate) = active_strategies();
            reject(&gate);
            wait_for_rejection(&store(&dir));
            let epoch = gate.resume_epoch_for(target).unwrap();
            gate.clear_at(target, epoch).unwrap();
            let image = snapshot(&dir);
            let restart = LiveRiskSupervisor::with_store(store(&image), None).unwrap();
            restart.on_equity_update(100.into());
            assert!(restart.is_paused());
            restart.set_paused(false, None).unwrap();
            assert!(!restart.config().per_strategy.contains_key(S));
            restart.admit(&[order("authorized")]).unwrap();
        }
    }
}

#[test]
fn a_delayed_snapshot_cannot_bind_newer_strategy_or_recovery_epochs() {
    for rebind in [false, true] {
        let (_dir, gate) = fixture();
        let (started, entered) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let wait = Mutex::new(Some(wait));
        gate.bind_account_snapshot(
            move || {
                if let Some(wait) = wait.lock().unwrap().take() {
                    started.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                Some((2, 1))
            },
            |_, unlink| Some(unlink()),
        );
        let worker = gate.clone();
        let read = thread::spawn(move || worker.resume_epoch_for(Some(S)));
        entered.recv_timeout(Duration::from_secs(10)).unwrap();
        if rebind {
            // Equal venue generations cannot validate a replacement reader.
            gate.bind_account_snapshot(|| Some((2, 1)), |_, unlink| Some(unlink()));
        } else {
            reject(&gate);
        }
        release.send(()).unwrap();
        let error = read.join().unwrap().err().unwrap();
        assert_eq!(
            error.code,
            if rebind {
                "recovery_in_progress"
            } else {
                "resume_superseded"
            }
        );
    }
}

#[test]
fn epochs_do_not_transfer_between_guard_instances() {
    let mut accepted = 0;
    let mut receipts = 0;
    for _ in 0..512 {
        let previous = LiveRiskSupervisor::in_memory();
        let old = previous.resume_epoch_for(Some("STRAT-2")).unwrap();
        let global = previous.resume_epoch().unwrap();
        drop(previous);
        let gate = LiveRiskSupervisor::in_memory();
        gate.configure(
            RiskLimitUpdate {
                strategy: Some(S.into()),
                max_daily_loss: Some(5.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let fresh = gate.resume_epoch_for(Some(S)).unwrap();
        receipts += usize::from(gate.resume_is_current(global));
        if gate.clear_at(Some(S), old).is_ok() {
            accepted += 1;
        } else {
            assert!(gate.config().per_strategy.contains_key(S));
            gate.clone().clear_at(Some(S), fresh).unwrap();
        }
    }
    println!("foreign clears={accepted}/512 receipts={receipts}/512");
    assert_eq!((accepted, receipts), (0, 0));
}

#[test]
fn installing_a_first_loss_limit_compares_with_the_restored_pnl() {
    let (dir, gate) = fixture();
    reject(&gate);
    gate.flush_risk_state().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let mut checkpoint = store.load_checkpoint().unwrap().unwrap();
    // A previously tracked run can have PnL in the wallet checkpoint
    // while its environment has only a rejection limit.
    let watermarks = checkpoint.watermarks.as_ref().unwrap();
    let state = checkpoint.per_strategy.get_mut(S).unwrap();
    state.day_utc_index = Some(watermarks.day_utc_index);
    state.daily_pnl = (-4).into();
    store.save_checkpoint(&checkpoint).unwrap();
    let fresh = LiveRiskSupervisor::with_store(store, None).unwrap();
    fresh.on_equity_at(100.into(), (watermarks.day_utc_index + 1) * 86_400_000 - 1);
    assert_eq!(fresh.status().per_strategy[S].daily_pnl, (-4).into());
    let old = fresh.resume_epoch_for(Some(S)).unwrap();
    let all = fresh.resume_epoch().unwrap();
    fresh
        .configure(
            RiskLimitUpdate {
                strategy: Some(S.into()),
                max_daily_loss: Some(4.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    for (target, epoch) in [(Some(S), old), (None, all)] {
        assert_eq!(
            fresh.clear_at(target, epoch).unwrap_err().code,
            "resume_superseded"
        );
    }
    assert_eq!(fresh.status().per_strategy[S].consecutive_rejections, 1);
}

#[test]
fn tightening_rejection_limit_after_another_breach_expires_only_affected_decisions() {
    let gate = LiveRiskSupervisor::in_memory();
    gate.on_equity_at(100.into(), 1);
    gate.configure(
        RiskLimitUpdate {
            strategy: Some(S.into()),
            max_daily_loss: Some(5.into()),
            max_consecutive_rejections: Some(2),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.admit(&[order("first"), order("second")]).unwrap();
    for cid in ["first", "second"] {
        gate.on_order_rejected(&ClientOrderId::from(cid));
    }
    let configure = |n| {
        gate.configure(
            RiskLimitUpdate {
                strategy: Some(S.into()),
                max_consecutive_rejections: Some(n),
                ..Default::default()
            },
            None,
        )
        .unwrap()
    };
    configure(3);
    let old = gate.resume_epoch_for(Some(S)).unwrap();
    let all = gate.resume_epoch().unwrap();
    let other = gate.resume_epoch_for(Some("STRAT-2")).unwrap();
    configure(2);
    assert_eq!(
        gate.clear_at(Some(S), old).unwrap_err().code,
        "resume_superseded"
    );
    assert_eq!(
        gate.clear_at(None, all).unwrap_err().code,
        "resume_superseded"
    );
    gate.clear_at(Some("STRAT-2"), other).unwrap();
    let mut resume = gate.prepare_resume(all).unwrap();
    resume.verify().unwrap();
    resume.commit().unwrap();
    resume.publish().unwrap();
    resume.finish().unwrap();
    assert_eq!(
        gate.admit(&[order("still")]).unwrap_err().code,
        "strategy_halted"
    );
    let fresh = gate.resume_epoch_for(Some(S)).unwrap();
    configure(2);
    configure(1);
    gate.clear_at(Some(S), fresh).unwrap();
}

fn rejection_limit(n: u32) -> RiskLimitUpdate {
    RiskLimitUpdate {
        max_consecutive_rejections: Some(n),
        ..intent()
    }
}

#[test]
fn mixed_rejection_limit_only_vetoes_a_new_crossing() {
    let gate = LiveRiskSupervisor::in_memory();
    gate.on_equity_at(100.into(), 1);
    let resume = |update| {
        let apply = gate
            .clone()
            .prepare_configuration(update, Some(false))
            .unwrap();
        apply()
    };
    // A first limit without a streak is a valid mixed edit.
    resume(rejection_limit(2)).unwrap();
    gate.admit(&[order("one"), order("two")]).unwrap();
    gate.on_order_rejected(&ClientOrderId::from("one"));
    let before = gate.resume_epoch_for(Some(S)).unwrap();
    let unchanged = gate.config();
    let sibling = RiskLimitUpdate {
        strategy: Some("OTHER-2".into()),
        ..rejection_limit(1)
    };
    resume(sibling).unwrap();
    assert_eq!(gate.status().per_strategy[S].consecutive_rejections, 1);
    let combined = RiskLimitUpdate {
        max_daily_loss: Some(7.into()),
        max_open_orders: Some(11),
        ..rejection_limit(1)
    };
    assert_eq!(resume(combined).unwrap_err().code, "strategy_halted");
    assert_eq!(gate.config().per_strategy[S], unchanged.per_strategy[S]);
    assert!(before == gate.resume_epoch_for(Some(S)).unwrap());
    assert!(!gate.status().per_strategy[S].paused);
    // A standalone edit uses the live streak, while an explicit resume
    // can acknowledge a threshold already reached under the active policy.
    gate.configure(rejection_limit(1), None).unwrap();
    assert!(before != gate.resume_epoch_for(Some(S)).unwrap());
    assert!(gate.status().per_strategy[S].paused);
    assert_eq!(gate.status().per_strategy[S].consecutive_rejections, 1);
    resume(rejection_limit(1)).unwrap();
    assert_eq!(gate.status().per_strategy[S].consecutive_rejections, 0);
    gate.on_order_rejected(&ClientOrderId::from("two"));
    assert!(gate.status().per_strategy[S].paused);
    resume(intent()).unwrap();
    assert_eq!(gate.status().per_strategy[S].consecutive_rejections, 0);
    gate.admit(&[order("open")]).unwrap();
}

#[test]
fn a_first_rejection_limit_respects_a_restored_streak() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let gate = LiveRiskSupervisor::with_store(store.clone(), None).unwrap();
    gate.on_equity_at(100.into(), 1);
    gate.configure(
        RiskLimitUpdate {
            max_daily_loss: Some(5.into()),
            ..rejection_limit(2)
        },
        None,
    )
    .unwrap();
    gate.admit(&[order("one")]).unwrap();
    gate.on_order_rejected(&ClientOrderId::from("one"));
    gate.flush_risk_state().unwrap();
    // The environment policy can differ from this wallet's last run.
    let mut cfg = store.load().unwrap();
    cfg.per_strategy
        .get_mut(S)
        .unwrap()
        .max_consecutive_rejections = None;
    store.save(&cfg).unwrap();
    let restarted = LiveRiskSupervisor::with_store(store.clone(), None).unwrap();
    restarted.on_equity_at(100.into(), 2);
    let mixed = restarted
        .clone()
        .prepare_configuration(rejection_limit(1), Some(false))
        .unwrap();
    assert_eq!(mixed().unwrap_err().code, "strategy_halted");
    assert_eq!(store.load().unwrap(), cfg);
    assert_eq!(restarted.status().per_strategy[S].consecutive_rejections, 1);
    assert!(!restarted.status().per_strategy[S].paused);
    restarted.set_strategy_paused(S, false).unwrap();
    assert_eq!(restarted.status().per_strategy[S].consecutive_rejections, 0);
}

#[test]
fn pending_global_resume_does_not_hide_a_dirty_circuit_on_clear_failure() {
    for target in [Some(S), None] {
        let (dir, gate) = fixture();
        let pending = gate.prepare_resume(gate.resume_epoch().unwrap()).unwrap();
        gate.on_order_rejected(&ClientOrderId::from("before"));
        let epoch = gate.resume_epoch_for(target).unwrap();
        assert_eq!(
            gate.clear_at(target, epoch).unwrap_err().code,
            "resume_pending"
        );
        let cp = RiskConfigStore::new(dir.path().join("risk.json"))
            .load_checkpoint()
            .unwrap()
            .unwrap();
        assert_eq!(cp.per_strategy[S].consecutive_rejections, 1);
        assert!(cp.per_strategy[S].breach.is_some());
        drop(pending);
    }
}
