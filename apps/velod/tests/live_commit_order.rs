//! Deterministic barriers at admission, the final generation read and both
//! sides of the operator commit. No exchange or runtime timing dependencies.
#![cfg(debug_assertions)]
use nautilus_model::{
    enums::OrderSide,
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId},
    types::Price,
};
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
    risk_guard::{ProposedRiskOrder, RiskLimitUpdate, VeloRiskGuard},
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
    QueueReject,
    Reject,
    Queue,
    QueueReconfirm,
    Close,
    Reconnect,
    Freeze,
    NukeOnly,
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
        let rejection = matches!(event, Event::QueueReject | Event::Reject);
        if rejection {
            admit_pending(&gate);
        }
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
        let old_image = old.clone();
        let read = opening.clone();
        let commit = read.clone();
        gate.bind_account_snapshot(
            move || {
                let generation = read.account_snapshot_epoch();
                if event == Event::LastRead
                    && image.load().unwrap() != old_image
                    && generation.is_some()
                {
                    source.close();
                }
                generation
            },
            move |epoch, unlink| commit.with_current_account_snapshot(epoch, unlink),
        );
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
        let queued = matches!(
            event,
            Event::Queue | Event::QueueReconfirm | Event::QueueReject
        );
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
                Event::QueueReject | Event::Reject => {
                    gate.on_order_rejected(&ClientOrderId::from("pending"))
                }
                Event::Close => connection.close(),
                Event::Reconfirm | Event::QueueReconfirm => {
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
                Event::NukeOnly => {
                    execute_kill_switch(ctx, None, false).await.unwrap();
                    assert!(gate.emergency_latched());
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
                    std::fs::rename(store.checkpoint_path(), path.with_extension("dirty")).unwrap();
                    std::fs::create_dir(store.checkpoint_path()).unwrap();
                }
                Event::LastRead | Event::MixedStale => unreachable!(),
            }
            release.send(()).unwrap();
        }
        let result = request.await;
        if rejection {
            assert_eq!(result.as_ref().unwrap_err().code, "resume_superseded");
            assert_rejected(&gate);
        }
        if event == Event::Checkpoint {
            assert_eq!(result.unwrap_err().code, "risk_committed_checkpoint_failed");
            assert_eq!(store.load().unwrap(), gate.config());
            assert!(!gate.config().per_strategy["S-001"].paused);
            std::fs::remove_dir(store.checkpoint_path()).unwrap();
            std::fs::rename(path.with_extension("dirty"), store.checkpoint_path()).unwrap();
            assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
            let restart = VeloRiskGuard::with_store(store.clone(), None).unwrap();
            assert!(restart.is_paused());
            assert_eq!(restart.config(), gate.config());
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
            if rejection && wallet == "first" {
                assert_rejected(&restart);
            }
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
        queued_set_rejected: SET, QueueReject, false;
        queued_clear_rejected: CLEAR, QueueReject, false;
        queued_all_rejected: ALL, QueueReject, false;
        persisting_set_rejected: SET, Reject, false;
        persisting_clear_rejected: CLEAR, Reject, false;
        persisting_all_rejected: ALL, Reject, false;
        global_before_close: "resume", Close, false;
        global_before_reconnect: "resume", Reconnect, false;
        same_connection_reconfirmed: "resume", Reconfirm, false;
        same_connection_set: SET, Reconfirm, false;
        global_before_freeze: "resume", Freeze, false;
        global_before_nuke_only: "resume", NukeOnly, false;
        set_before_nuke_only: SET, NukeOnly, false;
        clear_before_nuke_only: CLEAR, NukeOnly, false;
        all_before_nuke_only: ALL, NukeOnly, false;
        global_after_close: "resume", Close, true;
        global_last_generation_read: "resume", LastRead, false;
        set_last_generation_read: SET, LastRead, false;
        clear_last_generation_read: CLEAR, LastRead, false;
        all_last_generation_read: ALL, LastRead, false;
        queued_reconfirmed_set: SET, QueueReconfirm, false;
        queued_reconfirmed_clear: CLEAR, QueueReconfirm, false;
        queued_reconfirmed_all: ALL, QueueReconfirm, false;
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
fn snapshot_commit_orders_close_and_same_socket_revocation() {
    use std::{sync::mpsc, thread, time::Instant};

    for (close, reconfirm) in [(true, false), (false, false), (true, true), (false, true)] {
        let connection = OrderGate::new(OrderDenial::Disconnected);
        let opening = OrderGate::new(OrderDenial::RiskPaused);
        opening.bind_account_connection(&connection);
        connection.open(0);
        opening.confirm_account_snapshot(0);
        let old = opening.account_snapshot_epoch().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let store = scoped(&dir.path().join("risk.json"), "first");
        let marker = store.path().with_extension("resume-pending");
        let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        gate.on_equity_update(100.into());
        gate.register_opening_gate(VenueOpeningGate::into_arc(opening.clone()));
        assert!(opening.state().ready);
        gate.set_paused(true, None).unwrap();
        let read = opening.clone();
        let commit = opening.clone();
        let (entered, started) = mpsc::sync_channel(0);
        let (done, observed) = mpsc::sync_channel(1);
        let observed = Mutex::new(observed);
        gate.bind_account_snapshot(
            move || read.account_snapshot_epoch(),
            move |epoch, unlink| {
                commit.with_current_account_snapshot(epoch, || {
                    // Hold the real unlink until the other thread has observed
                    // the revocation. A blocking writer must fail this test.
                    entered.send(()).unwrap();
                    let start = Instant::now();
                    observed
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_millis(160))
                        .unwrap();
                    thread::sleep(Duration::from_millis(160).saturating_sub(start.elapsed()));
                    unlink()
                })
            },
        );
        let generation = u64::from(close);
        let result = thread::scope(|scope| {
            let resume = scope.spawn(|| gate.set_paused(false, None));
            started.recv_timeout(Duration::from_secs(10)).unwrap();
            let start = Instant::now();
            if close {
                connection.close();
            } else {
                opening.confirm_account_snapshot(u64::MAX);
            }
            let elapsed = start.elapsed();
            println!(
                "unlink=160ms limit=40ms close={close} reconfirm={reconfirm} elapsed={elapsed:?}"
            );
            assert!(elapsed < Duration::from_millis(40));
            assert!(marker.is_file());
            assert!(opening.account_snapshot_epoch().is_none());
            assert!(!opening.state().ready);
            if reconfirm {
                connection.open(generation);
                opening.confirm_account_snapshot(generation);
                assert!(opening.account_snapshot_current());
                assert_ne!(opening.account_snapshot_epoch(), Some(old));
                assert!(!opening.state().ready);
            }
            done.send(()).unwrap();
            resume.join().unwrap()
        });
        assert_eq!(result.unwrap_err().code, "resume_committed_reconciling");
        assert!(!marker.try_exists().unwrap() && !store.load().unwrap().paused);
        assert!(gate.is_paused() && !opening.state().ready);
        connection.open(generation);
        opening.confirm_account_snapshot(generation);
        let fresh = opening.account_snapshot_epoch().unwrap();
        assert_ne!(old, fresh);
        assert_eq!(
            opening.with_current_account_snapshot(old, || panic!("stale commit")),
            None::<()>
        );
        assert_eq!(opening.with_current_account_snapshot(fresh, || 1), Some(1));
        assert!(!opening.state().ready && gate.admit(&[order("blocked")]).is_err());
        gate.set_paused(false, None).unwrap();
        assert!(opening.state().ready);
    }
}

#[test]
fn startup_clear_with_unpaused_strategy() {
    startup_clear(false);
}

#[test]
fn startup_clear_does_not_resume_paused_strategy() {
    startup_clear(true);
}

fn startup_clear(paused: bool) {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_update(100.into());
    gate.configure(
        velod::risk_guard::RiskLimitUpdate {
            max_order_notional: Some(15.into()),
            max_market_exposure: Some(30.into()),
            max_account_exposure: Some(60.into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.configure(
        velod::risk_guard::RiskLimitUpdate {
            strategy: Some("S-001".into()),
            max_open_orders: Some(7),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    if paused {
        gate.set_strategy_paused("S-001", true).unwrap();
    }
    let strategies = gate.config().per_strategy;
    gate.flush_risk_state().unwrap();
    let node = host(Some(store.path()), true).unwrap();
    let gate = &node.ctx.execution.risk_gate;
    let config = gate.config();
    assert_eq!(config.per_strategy, strategies);
    assert_eq!(config.max_order_notional, None);
    assert_eq!(config.max_market_exposure, None);
    assert_eq!(config.max_account_exposure, None);
    assert_eq!(config, store.load().unwrap());
    assert!(gate.reconcile_blocking());
    gate.on_equity_update(100.into());
    assert_eq!(gate.status().per_strategy["S-001"].paused, paused);
    gate.flush_risk_state().unwrap();
    assert!(store.load_checkpoint().unwrap().unwrap().clean_shutdown);
}

fn order(id: &str) -> ProposedRiskOrder {
    ProposedRiskOrder {
        client_order_id: ClientOrderId::from(id),
        instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        strategy_id: Some(StrategyId::from("S-001")),
        side: OrderSide::Buy,
        price: Price::from("10"),
        quantity: 1.into(),
        reduce_only: false,
        notional: Some(10.into()),
        is_resting_limit: true,
    }
}

fn admit_pending(gate: &VeloRiskGuard) {
    gate.configure(
        RiskLimitUpdate {
            strategy: Some("S-001".into()),
            max_consecutive_rejections: Some(1),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.admit(&[order("pending")]).unwrap();
}

fn assert_rejected(gate: &VeloRiskGuard) {
    let state = &gate.status().per_strategy["S-001"];
    assert!(state.paused && state.halt_reason.is_some());
    assert_eq!(state.consecutive_rejections, 1);
    assert_eq!(
        gate.admit(&[order("later")]).unwrap_err().code,
        "strategy_halted"
    );
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Interrupt {
    Halt,
    Emergency,
    Shutdown,
    Rejection,
}

fn slow_retirement(cmd: &'static str, interrupt: Interrupt, after: bool) {
    use std::{sync::mpsc, thread};
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = scoped(&dir.path().join("risk.json"), "first");
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    let node = host(None, false).unwrap();
    gate.on_equity_update(100.into());
    let global = cmd == "resume";
    if global {
        gate.set_paused(true, None).unwrap();
    } else {
        admit_pending(&gate);
        if cmd == SET || interrupt != Interrupt::Rejection {
            gate.set_strategy_paused("S-001", true).unwrap();
        }
    }
    let old = gate.config();
    let marker = store.path().with_extension(if global {
        "resume-pending"
    } else {
        "strategy-pending"
    });
    let connection = OrderGate::new(OrderDenial::Disconnected);
    connection.open(0);
    let opening = OrderGate::new(OrderDenial::RiskPaused);
    opening.bind_account_connection(&connection);
    opening.confirm_account_snapshot(0);
    gate.register_opening_gate(VenueOpeningGate::into_arc(opening.clone()));
    let read = opening.clone();
    let commit = opening.clone();
    let (entered, reached) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let released = Mutex::new(released);
    let (observed, report) = mpsc::channel();
    gate.bind_account_snapshot(
        move || read.account_snapshot_epoch(),
        move |epoch, unlink| {
            commit.with_current_account_snapshot(epoch, || {
                let wait = || {
                    entered.send(()).unwrap();
                    released
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(3))
                        .is_ok()
                };
                let before_ok = after || wait();
                let result = unlink();
                let after_ok = !after || wait();
                observed
                    .send((before_ok && after_ok, result.is_ok()))
                    .unwrap();
                result
            })
        },
    );
    let worker = gate.clone();
    let request = thread::spawn(move || match cmd {
        "resume" => worker.set_paused(false, None),
        SET => worker.set_strategy_paused("S-001", false),
        CLEAR => worker.clear_strategy_limits("S-001"),
        ALL => worker.clear_limits(None),
        _ => unreachable!(),
    });
    reached.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(marker.exists(), !after);
    let mut halt = None;
    match interrupt {
        Interrupt::Halt => {
            let pending = gate.begin_halt(None);
            halt = Some(thread::spawn(move || pending.persist()));
        }
        Interrupt::Emergency => gate.latch_emergency(&node.ctx.node.risk_engine),
        Interrupt::Shutdown => gate.fail_live_session(),
        Interrupt::Rejection => {
            gate.on_order_rejected(&ClientOrderId::from("pending"));
            assert_rejected(&gate);
        }
    }
    assert!(gate.admit(&[order("blocked")]).is_err());
    let mut reduce = order("reduce");
    reduce.reduce_only = true;
    gate.admit(&[reduce]).unwrap();
    gate.admit_cancel(1).unwrap();
    if interrupt != Interrupt::Rejection {
        assert!(!opening.state().ready);
    }
    release.send(()).unwrap();
    let result = request.join().unwrap();
    let (responsive, removed) = report.recv().unwrap();
    assert!(responsive, "gate operation blocked on marker I/O");
    assert_eq!(removed, after, "superseded unlink was not vetoed");
    let err = result.unwrap_err();
    assert_eq!(err.code, "resume_superseded", "{cmd} {interrupt:?} {after}");
    if let Some(job) = halt {
        job.join().unwrap().unwrap();
    }
    let actual = store.load().unwrap();
    assert_eq!(actual, gate.config());
    assert_eq!(actual.per_strategy, old.per_strategy);
    if global || interrupt == Interrupt::Halt {
        assert!(actual.paused && gate.is_paused() && !opening.state().ready);
    }
    if interrupt == Interrupt::Rejection {
        assert_rejected(&gate);
    }
    gate.flush_risk_state().unwrap();
    let restart = VeloRiskGuard::with_store(store, None).unwrap();
    restart.on_equity_update(100.into());
    assert_eq!(restart.config(), actual);
    if interrupt == Interrupt::Rejection {
        assert_rejected(&restart);
    }
    if global || interrupt == Interrupt::Halt {
        assert!(restart.is_paused());
    }
}

#[test]
fn slow_marker_allows_halt_emergency_drain_and_defensive_orders() {
    for after in [false, true] {
        for interrupt in [Interrupt::Halt, Interrupt::Emergency, Interrupt::Shutdown] {
            slow_retirement("resume", interrupt, after);
            slow_retirement(ALL, interrupt, after);
        }
    }
}

#[test]
fn slow_marker_preserves_new_rejection_before_and_after_unlink() {
    for after in [false, true] {
        for cmd in [SET, CLEAR, ALL] {
            slow_retirement(cmd, Interrupt::Rejection, after);
        }
    }
}

// Both revocation and a second reader must complete during retirement.
// Neither sampling a second epoch nor publishing an opening may block halt.
#[test]
fn queued_snapshot_writer_never_blocks_halt() {
    use std::{sync::mpsc, thread};

    let mut stalls = Vec::new();
    for after in [false, true] {
        for close in [false, true] {
            for reopen in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let store = scoped(&dir.path().join("risk.json"), "first");
                let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
                gate.on_equity_update(100.into());
                gate.set_strategy_paused("S-001", true).unwrap();
                let connection = OrderGate::new(OrderDenial::Disconnected);
                connection.open(0);
                let opening = OrderGate::new(OrderDenial::RiskPaused);
                opening.bind_account_connection(&connection);
                opening.confirm_account_snapshot(0);
                gate.register_opening_gate(VenueOpeningGate::into_arc(opening.clone()));
                let read = opening.clone();
                let commit = opening.clone();
                let (entered, reached) = mpsc::channel();
                let (release, released) = mpsc::channel();
                let released = Mutex::new(released);
                gate.bind_account_snapshot(
                    move || read.account_snapshot_epoch(),
                    move |epoch, unlink| {
                        commit.with_current_account_snapshot(epoch, || {
                            let wait = || {
                                entered.send(()).unwrap();
                                released
                                    .lock()
                                    .unwrap()
                                    .recv_timeout(Duration::from_secs(10))
                                    .unwrap();
                            };
                            if !after {
                                wait();
                            }
                            let result = unlink();
                            if after {
                                wait();
                            }
                            result
                        })
                    },
                );
                thread::scope(|scope| {
                    let clear = scope.spawn(|| gate.clear_strategy_limits("S-001"));
                    reached.recv_timeout(Duration::from_secs(10)).unwrap();
                    assert_eq!(
                        store.path().with_extension("strategy-pending").exists(),
                        !after
                    );
                    if reopen {
                        gate.set_reconcile_blocking(true);
                    }
                    let (written, writer_done) = mpsc::sync_channel(1);
                    let writer = scope.spawn(move || {
                        if close {
                            connection.close();
                        } else {
                            opening.confirm_account_snapshot(u64::MAX);
                        }
                        written.send(()).unwrap();
                    });
                    writer_done
                        .recv_timeout(Duration::from_millis(250))
                        .expect("snapshot writer blocked on marker I/O");
                    let (read, reader_done) = mpsc::sync_channel(1);
                    let reader_gate = &gate;
                    let reader = scope.spawn(move || {
                        if reopen {
                            reader_gate.set_reconcile_blocking(false);
                        } else {
                            assert!(reader_gate.resume_epoch_for(Some("S-001")).is_err());
                        }
                        read.send(()).unwrap();
                    });
                    reader_done
                        .recv_timeout(Duration::from_millis(250))
                        .expect("snapshot reader blocked on marker I/O");
                    let (done, halted) = mpsc::channel();
                    let halt_gate = &gate;
                    let halt = scope.spawn(move || {
                        let start = std::time::Instant::now();
                        let pending = halt_gate.begin_halt(None);
                        done.send(start.elapsed()).unwrap();
                        pending.persist().unwrap();
                    });
                    let elapsed = halted.recv_timeout(Duration::from_millis(250));
                    println!("after={after} close={close} reopen={reopen} halt={elapsed:?}");
                    release.send(()).unwrap();
                    if elapsed.is_err() {
                        stalls.push((after, close, reopen));
                    }
                    reader.join().unwrap();
                    writer.join().unwrap();
                    halt.join().unwrap();
                    assert!(clear.join().unwrap().is_err());
                    assert!(gate.is_paused() && store.load().unwrap().paused);
                    assert!(store.load().unwrap().per_strategy["S-001"].paused);
                });
                gate.flush_risk_state().unwrap();
                let restart = VeloRiskGuard::with_store(store, None).unwrap();
                restart.on_equity_update(100.into());
                assert!(restart.is_paused() && restart.config().per_strategy["S-001"].paused);
            }
        }
    }
    assert!(
        stalls.is_empty(),
        "halt blocked (after, close, reopen) {stalls:?}"
    );
}

// Provide both the position and its originating order as ownership proof.
fn open_position(gate: &VeloRiskGuard, account: AccountId) {
    use nautilus_common::cache::Cache;
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        enums::{LiquiditySide, OmsType, OrderType, TimeInForce},
        events::{OrderEventAny, OrderFilled, OrderSubmitted},
        identifiers::{PositionId, Symbol, TradeId, VenueOrderId},
        instruments::{CryptoPerpetual, InstrumentAny},
        orders::{OrderAny, limit::LimitOrder},
        position::Position,
        types::{Currency, Quantity},
    };
    let entry = ProposedRiskOrder {
        price: Price::from("100"),
        notional: Some(100.into()),
        ..order("entry")
    };
    let fill_qty = Quantity::from("1");
    let mut cache = Cache::default();
    let inst = InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(entry.instrument_id)
            .raw_symbol(Symbol::from("BTC"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(2)
            .size_precision(4)
            .price_increment(Price::from("0.10"))
            .size_increment(Quantity::from("0.0001"))
            .ts_event(UnixNanos::from(1u64))
            .ts_init(UnixNanos::from(1u64))
            .build()
            .unwrap(),
    );
    cache.add_instrument(inst.clone()).unwrap();
    gate.admit(std::slice::from_ref(&entry)).unwrap();
    let trader = TraderId::from("TRADER-001");
    let sid = entry.strategy_id.unwrap();
    let id = entry.instrument_id;
    let cid = entry.client_order_id;
    let ts = UnixNanos::from(1_000_000_000u64);
    let order = LimitOrder::new(
        trader,
        sid,
        id,
        cid,
        entry.side,
        Quantity::from_decimal(entry.quantity).unwrap(),
        entry.price,
        TimeInForce::Gtc,
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        ts,
    );
    cache
        .add_order(OrderAny::Limit(order), None, None, false)
        .unwrap();
    cache
        .update_order(&OrderEventAny::Submitted(OrderSubmitted::new(
            trader,
            sid,
            id,
            cid,
            account,
            UUID4::new(),
            ts,
            ts,
        )))
        .unwrap();
    let fill = OrderFilled::new(
        trader,
        sid,
        id,
        cid,
        VenueOrderId::from(cid.as_str()),
        account,
        TradeId::from(cid.as_str()),
        entry.side,
        OrderType::Limit,
        fill_qty,
        entry.price,
        Currency::USDC(),
        LiquiditySide::Maker,
        UUID4::new(),
        ts,
        ts,
        false,
        Some(PositionId::from(cid.as_str())),
        None,
        None,
    );
    cache
        .update_order(&OrderEventAny::Filled(fill.clone()))
        .unwrap();
    cache
        .add_position(&Position::new(&inst, fill.clone()), OmsType::Netting)
        .unwrap();

    assert!(!gate.on_live_fill(&cache, &fill));
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Window {
    Immediate,
    Queued,
    Written,
    Before,
    After,
}
#[derive(Debug, Clone, Copy, PartialEq)]
enum Risk {
    Loss,
    Rebound,
    Unverified,
}

fn strategy_barrier(
    gate: &VeloRiskGuard,
    opening: OrderGate,
    window: Window,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let barrier = Mutex::new(Some(move || {
        entered.send(()).unwrap();
        released.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    let stop = Arc::new(move || barrier.lock().unwrap().take().unwrap()());
    let commit = opening.clone();
    let retire = stop.clone();
    gate.bind_account_snapshot(
        move || opening.account_snapshot_epoch(),
        move |epoch, unlink| {
            commit.with_current_account_snapshot(epoch, || {
                if window == Window::Before {
                    retire();
                }
                let result = unlink();
                if window == Window::After {
                    retire();
                }
                result
            })
        },
    );
    if window == Window::Queued {
        tokio::task::spawn_blocking(move || stop());
    } else if window == Window::Written {
        gate.on_persistence_for_test(move |p| {
            if p == "strategy-before" {
                stop()
            }
        });
    }
    (reached, release)
}

async fn overlapping_risk(cmd: &str, window: Window, risk: Risk) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let store = scoped(&dir.path().join("risk.json"), "first");
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    let mut node = host(None, false).unwrap();
    node.ctx.execution.risk_gate = gate.clone();
    let account = AccountId::from("HYPERLIQUID-001");
    let id = order("entry").instrument_id;
    gate.on_equity_at(100.into(), 1);
    gate.configure(
        RiskLimitUpdate {
            strategy: Some("S-001".into()),
            max_daily_loss: Some(5.into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    open_position(&gate, account);
    admit_pending(&gate);
    gate.on_order_rejected(&ClientOrderId::from("pending"));
    assert_rejected(&gate);
    let old = gate.config();
    let connection = OrderGate::new(OrderDenial::Disconnected);
    connection.open(0);
    let opening = OrderGate::new(OrderDenial::RiskPaused);
    opening.bind_account_connection(&connection);
    opening.confirm_account_snapshot(0);
    gate.register_opening_gate(VenueOpeningGate::into_arc(opening.clone()));
    let (reached, release) = strategy_barrier(&gate, opening, window);
    let command = Command::parse_repl(cmd).unwrap();
    let mut request = Box::pin(node.ctx.execute_manual_command(&command, None));
    let wait = tokio::time::timeout(Duration::from_secs(5), reached);
    if window == Window::Queued {
        wait.await.unwrap().unwrap();
        assert!(futures::poll!(&mut request).is_pending());
    } else {
        tokio::select! {
            result = &mut request => panic!("missing barrier: {result:?}"),
            entered = wait => entered.unwrap().unwrap(),
        }
        assert_eq!(
            store.path().with_extension("strategy-pending").exists(),
            window != Window::After
        );
    }
    if risk == Risk::Unverified {
        gate.set_reconcile_blocking(true);
        gate.sync_verified_account(
            &nautilus_common::cache::Cache::default(),
            &id.venue,
            &account,
            2000,
            100.into(),
            &[],
        )
        .unwrap();
        gate.set_reconcile_blocking(false);
    } else {
        gate.on_mark(id, 95.into(), 2_000_000_000);
        assert_eq!(gate.status().per_strategy["S-001"].daily_pnl, (-5).into());
        if risk == Risk::Rebound {
            gate.on_mark(id, 100.into(), 3_000_000_000);
            assert_eq!(gate.status().per_strategy["S-001"].daily_pnl, 0.into());
        }
    }
    release.send(()).unwrap();
    let code = request.await.err().map(|err| err.code);
    let image = tempfile::tempdir().unwrap();
    let copy = scoped(&image.path().join("risk.json"), "first");
    std::fs::copy(store.path(), copy.path()).unwrap();
    std::fs::copy(store.checkpoint_path(), copy.checkpoint_path()).unwrap();
    let checkpoint = copy.load_checkpoint().unwrap().unwrap();
    let restart = VeloRiskGuard::with_store(copy, None).unwrap();
    restart.on_equity_at(100.into(), 4000);
    restart.set_paused(false, None).unwrap();
    let blocked = |g: &VeloRiskGuard| {
        g.admit(&[order("probe")])
            .err()
            .is_some_and(|e| e.code == "strategy_halted")
    };
    let live = blocked(&gate);
    let recovered = blocked(&restart);
    println!("{cmd} {window:?} {risk:?} {code:?} blocked={live} restarted={recovered}");
    if code.as_deref() != Some("resume_superseded") || !live || !recovered {
        return false;
    }
    assert_eq!(gate.config(), old);
    assert_eq!(store.load().unwrap(), old);
    assert_eq!(restart.config(), old);
    let state = &checkpoint.per_strategy["S-001"];
    assert!(state.breach.is_some() && state.consecutive_rejections == 1);
    assert_eq!(
        state.daily_pnl,
        gate.status().per_strategy["S-001"].daily_pnl
    );
    assert_rejected(&gate);
    assert_rejected(&restart);
    true
}

#[test]
fn loss_or_lost_ownership_after_rejection_supersedes_old_decisions() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let mut failures = Vec::new();
        for cmd in [SET, CLEAR, ALL] {
            for risk in [Risk::Loss, Risk::Rebound, Risk::Unverified] {
                for window in [
                    Window::Queued,
                    Window::Written,
                    Window::Before,
                    Window::After,
                ] {
                    if !overlapping_risk(cmd, window, risk).await {
                        failures.push((cmd, window, risk));
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "unsafe or stale decisions: {failures:?}"
        );
    });
}

#[test]
fn repeated_prices_are_not_new_halts_but_a_second_crossing_is() {
    let gate = VeloRiskGuard::in_memory();
    gate.on_equity_at(100.into(), 1);
    gate.configure(
        RiskLimitUpdate {
            strategy: Some("S-001".into()),
            max_daily_loss: Some(5.into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    open_position(&gate, AccountId::from("HYPERLIQUID-001"));
    let id = order("entry").instrument_id;
    let target = Some("S-001");
    gate.on_mark(id, 95.into(), 2_000_000_000);
    let old = gate.resume_epoch_for(target).unwrap();
    gate.on_mark(id, 100.into(), 3_000_000_000);
    gate.on_mark(id, 95.into(), 4_000_000_000);
    assert_eq!(
        gate.clear_at(target, old).unwrap_err().code,
        "resume_superseded"
    );
    let fresh = gate.resume_epoch_for(target).unwrap();
    gate.on_mark(id, 95.into(), 5_000_000_000);
    gate.on_mark(id, 94.into(), 6_000_000_000);
    assert!(gate.status().per_strategy["S-001"].paused);
    gate.clear_at(target, fresh).unwrap();
    gate.admit(&[order("after-clear")]).unwrap();
}

#[test]
fn registering_and_reopening_cannot_bypass_account_confirmation() {
    let gate = VeloRiskGuard::in_memory();
    let connection = OrderGate::new(OrderDenial::Disconnected);
    let opening = OrderGate::new(OrderDenial::RiskPaused);
    opening.bind_account_connection(&connection);
    gate.register_opening_gate(VenueOpeningGate::into_arc(opening.clone()));
    assert!(opening.dms_ready());
    assert!(!opening.state().ready);
    connection.open(0);
    opening.confirm_account_snapshot(0);
    assert!(opening.state().ready);
    opening.confirm_account_snapshot(u64::MAX);
    gate.set_reconcile_blocking(true);
    gate.set_reconcile_blocking(false);
    assert!(!opening.state().ready);
    opening.confirm_account_snapshot(0);
    assert!(opening.state().ready);
    connection.close();
    assert!(!opening.state().ready);
}

const LOWER_LOSS: &str = "risk set --strategy S-001 --max-daily-loss 4";

fn execution_gates(
    node: &LiveNodeHost,
) -> (
    OrderGate,
    impl Fn(&str) -> Result<velo_venues::OrderGuard, OrderDenial> + use<>,
) {
    // The offline fixture has no execution client. Use the same default
    // execution gates and OrderGuard as the adapter, without a transport.
    let gates = node
        .ctx
        .venue
        .adapter
        .as_ref()
        .and_then(|adapter| adapter.execution_handle())
        .map(|handle| handle.gates)
        .unwrap_or_default();
    gates.mark_connected();
    gates.mark_recovery_ready();
    gates.opening.bind_account_connection(&gates.connection);
    gates.opening.confirm_account_snapshot(0);
    (gates.opening.clone(), move |sid| {
        gates.acquire_strategy_order_guard([(
            StrategyId::from(sid),
            nautilus_core::time::get_atomic_clock_realtime().get_time_ns(),
        )])
    })
}

async fn queued_across_limit_change(
    cmd: &str,
    rejected: bool,
    rebound: bool,
    other_pool: Option<&tokio::runtime::Handle>,
) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let store = scoped(&dir.path().join("risk.json"), "first");
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    let mut node = host(None, false).unwrap();
    node.ctx.execution.risk_gate = gate.clone();
    let (opening, acquire_for) = execution_gates(&node);
    let read = opening.clone();
    let commit = read.clone();
    gate.bind_account_snapshot(
        move || read.account_snapshot_epoch(),
        move |epoch, unlink| commit.with_current_account_snapshot(epoch, unlink),
    );
    gate.on_equity_at(100.into(), 1);
    gate.register_opening_gate(VenueOpeningGate::into_arc(opening));
    let sid = "S-001";
    let acquire = || acquire_for(sid);
    gate.configure(
        RiskLimitUpdate {
            strategy: Some(sid.into()),
            max_daily_loss: Some(5.into()),
            max_consecutive_rejections: Some(1),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    open_position(&gate, AccountId::from("HYPERLIQUID-001"));
    let lease = acquire().unwrap();
    if rejected {
        gate.admit(&[order("pending")]).unwrap();
        gate.on_order_rejected(&ClientOrderId::from("pending"));
        assert_rejected(&gate);
    }
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    tokio::task::spawn_blocking(move || {
        entered.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    reached.await.unwrap();
    let adjust = Command::parse_repl(LOWER_LOSS).unwrap();
    let decision = Command::parse_repl(cmd).unwrap();
    let mut edit = Box::pin(node.ctx.execute_manual_command(&adjust, None));
    let mut old = Box::pin(node.ctx.execute_manual_command(&decision, None));
    // In a single pool both commands wait with the edit first in line.
    if other_pool.is_none() {
        assert!(futures::poll!(&mut edit).is_pending());
    }
    assert!(futures::poll!(&mut old).is_pending());
    let id = order("entry").instrument_id;
    gate.on_mark(id, 96.into(), 2_000_000_000);
    assert_eq!(gate.status().per_strategy[sid].daily_pnl, (-4).into());
    let mut expected = gate.config();
    expected.per_strategy.get_mut(sid).unwrap().max_daily_loss = Some(4.into());
    if let Some(pool) = other_pool {
        {
            let _enter = pool.enter();
            assert!(futures::poll!(&mut edit).is_pending());
        }
        edit.await.unwrap();
        assert_eq!(store.load().unwrap(), expected);
        assert_eq!(
            gate.admit(&[order("at-limit")]).unwrap_err().code,
            "strategy_halted"
        );
        assert_eq!(acquire().unwrap_err(), OrderDenial::StrategyInvalidated);
        if rebound {
            gate.on_mark(id, 100.into(), 3_000_000_000);
        }
        release.send(()).unwrap();
    } else {
        release.send(()).unwrap();
        edit.await.unwrap();
    }
    let code = old.await.err().map(|e| e.code);
    let image = tempfile::tempdir().unwrap();
    let copy = scoped(&image.path().join("risk.json"), "first");
    std::fs::copy(store.path(), copy.path()).unwrap();
    std::fs::copy(store.checkpoint_path(), copy.checkpoint_path()).unwrap();
    let checkpoint = copy.load_checkpoint().unwrap().unwrap();
    let restart = VeloRiskGuard::with_store(copy, None).unwrap();
    restart.on_equity_at(100.into(), 4000);
    restart.set_paused(false, None).unwrap();
    let blocked = |g: &VeloRiskGuard| {
        g.admit(&[order("probe")])
            .err()
            .is_some_and(|e| e.code == "strategy_halted")
    };
    let live = blocked(&gate);
    let venue = acquire().err() == Some(OrderDenial::StrategyInvalidated);
    let recovered = blocked(&restart);
    println!(
        "tune {cmd} rejected={rejected} rebound={rebound} separate={} {code:?} engine={live} venue={venue} restart={recovered}",
        other_pool.is_some()
    );
    if code.as_deref() != Some("resume_superseded") || !live || !venue || !recovered {
        return false;
    }
    assert_eq!(store.load().unwrap(), expected);
    assert_eq!(gate.config(), expected);
    assert_eq!(restart.config(), expected);
    let streak = u32::from(rejected);
    let state = &checkpoint.per_strategy[sid];
    assert!(state.breach.is_some() && !checkpoint.clean_shutdown);
    assert_eq!(state.consecutive_rejections, streak);
    assert_eq!(
        state.daily_pnl,
        if rebound { 0.into() } else { (-4).into() }
    );
    for g in [&gate, &restart] {
        let s = &g.status().per_strategy[sid];
        assert_eq!(s.max_daily_loss, Some(4.into()));
        assert_eq!(s.consecutive_rejections, streak);
        assert!(s.paused && s.halt_reason.is_some());
    }
    if !rebound {
        assert_eq!(
            gate.set_strategy_paused(sid, false).unwrap_err().code,
            "strategy_halted"
        );
        gate.on_mark(id, 100.into(), 3_000_000_000);
    }
    let fresh = Command::parse_repl(SET).unwrap();
    node.ctx.execute_manual_command(&fresh, None).await.unwrap();
    assert_eq!(gate.status().per_strategy[sid].consecutive_rejections, 0);
    gate.admit(&[order("fresh")]).unwrap();
    acquire().unwrap().check().unwrap();
    assert!(lease.check().is_err());
    true
}

#[test]
fn tuning_loss_limit_supersedes_queued_strategy_commands() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let pool = || {
        Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
    };
    let primary = pool();
    let secondary = pool();
    LocalSet::new().block_on(&primary, async {
        let mut failures = Vec::new();
        for cmd in [SET, CLEAR, ALL] {
            for rejected in [true, false] {
                for (rebound, pool) in [
                    (false, Some(secondary.handle())),
                    (true, Some(secondary.handle())),
                    (false, None),
                ] {
                    if !queued_across_limit_change(cmd, rejected, rebound, pool).await {
                        failures.push((cmd, rejected, rebound, pool.is_some()));
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "limit change did not invalidate {failures:?}"
        );
    });
}

#[test]
fn sampling_failure_waits_for_the_rejection_checkpoint_off_the_local_set() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let mut missing = Vec::new();
        for cmd in [SET, CLEAR, ALL] {
            let dir = tempfile::tempdir().unwrap();
            let store = scoped(&dir.path().join("risk.json"), "first");
            let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
            let mut node = host(None, false).unwrap();
            node.ctx.execution.risk_gate = gate.clone();
            gate.on_equity_at(100.into(), 1);
            // Simulate a concurrent account change at the first read. In
            // production a LocalSet callback cannot interrupt its own poll.
            let once = Mutex::new(Some(gate.clone()));
            gate.bind_account_snapshot(
                move || {
                    if let Some(g) = once.lock().unwrap().take() {
                        g.set_reconcile_blocking(true);
                        g.on_order_rejected(&ClientOrderId::from("pending"));
                    }
                    Some((1, 1))
                },
                |_, unlink| Some(unlink()),
            );
            let (start, started) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            tokio::task::spawn_blocking(move || {
                start.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(10)).unwrap();
            });
            started.await.unwrap();
            let command = Command::parse_repl(cmd).unwrap();
            admit_pending(&gate);
            let mut result = Box::pin(node.ctx.execute_manual_command(&command, None));
            let first = futures::poll!(&mut result);
            release.send(()).unwrap();
            let pending = first.is_pending();
            let error = match first {
                std::task::Poll::Pending => result.await,
                std::task::Poll::Ready(r) => r,
            }
            .unwrap_err();
            let image = tempfile::tempdir().unwrap();
            let copy = scoped(&image.path().join("risk.json"), "first");
            std::fs::copy(store.path(), copy.path()).unwrap();
            std::fs::copy(store.checkpoint_path(), copy.checkpoint_path()).unwrap();
            let streak = copy.load_checkpoint().unwrap().unwrap().per_strategy["S-001"]
                .consecutive_rejections;
            let restart = VeloRiskGuard::with_store(copy, None).unwrap();
            restart.on_equity_at(100.into(), 2);
            restart.set_paused(false, None).unwrap();
            let protected = restart.admit(&[order("after-sample")]).is_err();
            println!(
                "sampling {cmd} {} pending={pending} streak={streak} blocked={protected}",
                error.code
            );
            assert_eq!(
                error.code,
                if cmd == ALL {
                    "recovery_in_progress"
                } else {
                    "resume_superseded"
                }
            );
            if !pending || streak != 1 || !protected {
                missing.push(cmd);
            } else {
                assert_rejected(&restart);
            }
        }
        assert!(
            missing.is_empty(),
            "sampling receipt before checkpoint: {missing:?}"
        );
    });
}

#[test]
fn mixed_resume_cannot_publish_a_limit_that_would_halt_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = scoped(&dir.path().join("risk.json"), "first");
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_at(100.into(), 1);
    gate.configure(
        RiskLimitUpdate {
            strategy: Some("S-001".into()),
            max_daily_loss: Some(5.into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    open_position(&gate, AccountId::from("HYPERLIQUID-001"));
    admit_pending(&gate);
    gate.on_order_rejected(&ClientOrderId::from("pending"));
    gate.on_mark(order("entry").instrument_id, 96.into(), 2_000_000_000);
    let old = gate.config();
    let change = gate
        .clone()
        .prepare_configuration(
            RiskLimitUpdate {
                strategy: Some("S-001".into()),
                max_daily_loss: Some(4.into()),
                ..Default::default()
            },
            Some(false),
        )
        .unwrap();
    let err = change().unwrap_err();
    println!(
        "mixed {} limit={:?} count={}",
        err.code,
        store.load().unwrap().per_strategy["S-001"].max_daily_loss,
        gate.status().per_strategy["S-001"].consecutive_rejections
    );
    assert_eq!(err.code, "strategy_halted");
    assert_eq!(gate.config(), old);
    assert_eq!(store.load().unwrap(), old);
    assert_rejected(&gate);
}

#[test]
fn loss_limit_edits_count_only_new_crossings() {
    let gate = VeloRiskGuard::in_memory();
    gate.on_equity_at(100.into(), 1);
    let sid = Some("S-001");
    let tune = |n: i32| {
        gate.configure(
            RiskLimitUpdate {
                strategy: sid.map(str::to_owned),
                max_daily_loss: Some(n.into()),
                ..Default::default()
            },
            None,
        )
    };
    let epochs = || {
        (
            gate.resume_epoch_for(sid).unwrap(),
            gate.resume_epoch().unwrap(),
            gate.resume_epoch_for(Some("S-002")).unwrap(),
        )
    };
    tune(5).unwrap();
    open_position(&gate, AccountId::from("HYPERLIQUID-001"));
    admit_pending(&gate);
    gate.on_order_rejected(&ClientOrderId::from("pending"));
    gate.on_mark(order("entry").instrument_id, 96.into(), 2_000_000_000);
    let original = epochs();
    assert!(tune(0).is_err());
    for n in [5, 6, 5] {
        tune(n).unwrap();
        assert!(original == epochs());
    }
    tune(4).unwrap();
    let crossed = epochs();
    assert!(original.0 != crossed.0 && original.1 != crossed.1 && original.2 == crossed.2);
    for n in [4, 3, 4, 5] {
        tune(n).unwrap();
        assert!(crossed == epochs());
    }
    tune(4).unwrap();
    assert_eq!(
        gate.clear_at(None, crossed.1).unwrap_err().code,
        "resume_superseded"
    );
    assert_eq!(
        gate.clear_at(sid, crossed.0).unwrap_err().code,
        "resume_superseded"
    );
    assert_rejected(&gate);
    gate.clear_at(Some("S-002"), original.2).unwrap();
    gate.clear_at(sid, epochs().0).unwrap();
    gate.admit(&[order("after-explicit-clear")]).unwrap();
}

const MIXED_LOSS: &str = "risk set --strategy S-001 --max-daily-loss 4 --strategy-paused false";
const MIXED_REJECTIONS: &str =
    "risk set --strategy S-001 --max-consecutive-rejections 1 --strategy-paused false";

#[derive(Debug, Clone, Copy, PartialEq)]
enum MixedRisk {
    LossAfterRejection,
    CandidateLoss,
    CandidateRejections,
    OldLoss,
    OldRejections,
    RejectionDuringLossEdit,
}

async fn mixed_at(window: Window, risk: MixedRisk) -> bool {
    use MixedRisk::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let store = scoped(&dir.path().join("risk.json"), "first");
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    let mut node = host(None, false).unwrap();
    node.ctx.execution.risk_gate = gate.clone();
    let (opening, acquire) = execution_gates(&node);
    gate.on_equity_at(100.into(), 1);
    gate.register_opening_gate(VenueOpeningGate::into_arc(opening.clone()));
    let (reached, release) = strategy_barrier(&gate, opening, window);
    let early = matches!(window, Window::Immediate | Window::Queued);
    let written = Arc::new(AtomicBool::new(false));
    if early {
        let flag = written.clone();
        gate.on_persistence_for_test(move |p| {
            if p == "strategy-before" {
                flag.store(true, Ordering::Release);
            }
        });
    }

    let sid = "S-001";
    let proposed = match risk {
        CandidateRejections | OldRejections | OldLoss => MIXED_REJECTIONS,
        _ => MIXED_LOSS,
    };
    let command = Command::parse_repl(proposed).unwrap();
    let threshold = if matches!(risk, LossAfterRejection | RejectionDuringLossEdit) {
        1
    } else {
        2
    };
    let limits = RiskLimitUpdate {
        strategy: Some(sid.into()),
        max_daily_loss: Some(5.into()),
        max_consecutive_rejections: Some(threshold),
        ..Default::default()
    };
    gate.configure(limits.clone(), None).unwrap();
    open_position(&gate, AccountId::from("HYPERLIQUID-001"));
    gate.admit(&[order("one"), order("two")]).unwrap();
    let sibling = acquire("S-002").unwrap();
    let old = gate.config();
    let reject = |id: &str| gate.on_order_rejected(&ClientOrderId::from(id));
    let mark = |px: i32| gate.on_mark(order("entry").instrument_id, px.into(), 2_000_000_000);
    let epochs = || {
        (
            gate.resume_epoch_for(Some(sid)).unwrap(),
            gate.resume_epoch().unwrap(),
        )
    };
    // Start a real coalescing interval at zero. No wait or flush is allowed
    // between the decision and taking the crash image.
    gate.configure(limits, None).unwrap();
    if risk == LossAfterRejection {
        reject("one");
    }
    let before = epochs();
    let mut request = Box::pin(node.ctx.execute_manual_command(&command, None));
    if window == Window::Queued {
        reached.await.unwrap();
        assert!(futures::poll!(&mut request).is_pending());
    } else if !early {
        tokio::select! {
            result = &mut request => panic!("missing {window:?} barrier: {result:?}"),
            entered = tokio::time::timeout(Duration::from_secs(5), reached) => entered.unwrap().unwrap(),
        }
        assert_eq!(
            store.path().with_extension("strategy-pending").exists(),
            window != Window::After
        );
    }
    match risk {
        LossAfterRejection | CandidateLoss => {
            mark(96);
        }
        CandidateRejections | RejectionDuringLossEdit => reject("one"),
        OldRejections => {
            reject("one");
            reject("two");
        }
        OldLoss => {
            mark(95);
        }
    }
    if window != Window::Immediate {
        release.send(()).unwrap();
    }
    let code = request.await.err().map(|e| e.code);
    let image = tempfile::tempdir().unwrap();
    let copy = scoped(&image.path().join("risk.json"), "first");
    std::fs::copy(store.checkpoint_path(), copy.checkpoint_path()).unwrap();
    std::fs::copy(store.path(), copy.path()).unwrap();
    let checkpoint = copy.load_checkpoint().unwrap().unwrap();
    let state = &checkpoint.per_strategy[sid];
    let restart = VeloRiskGuard::with_store(copy, None).unwrap();
    restart.on_equity_at(100.into(), 4000);
    assert!(restart.is_paused());
    restart.set_paused(false, None).unwrap();

    let real_halt = matches!(risk, OldLoss | OldRejections | RejectionDuringLossEdit);
    let blocked = real_halt || risk == LossAfterRejection;
    let streak = match risk {
        CandidateLoss | OldLoss => 0,
        OldRejections => 2,
        _ => 1,
    };
    let pnl = match risk {
        CandidateLoss | LossAfterRejection => -4,
        OldLoss => -5,
        _ => 0,
    };
    let admission = |g: &VeloRiskGuard| g.admit(&[order("probe")]).err().map(|e| e.code);
    let live = admission(&gate);
    let venue = acquire(sid).err();
    let boot = admission(&restart);
    println!(
        "mixed-risk {risk:?} {window:?} code={code:?} cp={}/{} live={live:?} venue={venue:?} boot={boot:?}",
        state.daily_pnl, state.consecutive_rejections
    );
    let denial = blocked.then_some("strategy_halted");
    let error = if real_halt {
        "resume_superseded"
    } else {
        "strategy_halted"
    };
    if code.as_deref() != Some(error)
        || live.as_deref() != denial
        || boot.as_deref() != denial
        || venue != blocked.then_some(OrderDenial::StrategyInvalidated)
        || state.consecutive_rejections != streak
        || state.daily_pnl != pnl.into()
    {
        return false;
    }
    assert_eq!(state.breach.is_some(), blocked);
    assert!(!checkpoint.clean_shutdown);
    assert_eq!(store.load().unwrap(), old);
    assert!(!store.path().with_extension("strategy-pending").exists());
    assert!(!written.load(Ordering::Acquire));
    let after = epochs();
    assert_eq!(before.0 != after.0, real_halt);
    assert_eq!(before.1 != after.1, real_halt);
    sibling.check().unwrap();
    for g in [&gate, &restart] {
        assert_eq!(g.config(), old);
        let s = &g.status().per_strategy[sid];
        assert_eq!(s.paused, blocked);
        assert_eq!(s.consecutive_rejections, streak);
        assert_eq!(s.daily_pnl, pnl.into());
        assert_eq!(s.halt_reason, state.breach);
    }
    if risk == CandidateRejections {
        // A separate, explicit acknowledgement remains legal under limit 2.
        node.ctx.execution.risk_gate = restart.clone();
        let resume = Command::parse_repl(SET).unwrap();
        node.ctx
            .execute_manual_command(&resume, None)
            .await
            .unwrap();
        assert_eq!(restart.status().per_strategy[sid].consecutive_rejections, 0);
        assert_eq!(restart.config(), old);
        restart.admit(&[order("after-explicit-resume")]).unwrap();
    }
    true
}

#[test]
fn mixed_set_validates_live_limits_and_checkpoints_each_failure() {
    use MixedRisk::*;
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let mut failures = Vec::new();
        for window in [
            Window::Immediate,
            Window::Queued,
            Window::Written,
            Window::Before,
            Window::After,
        ] {
            for risk in [
                LossAfterRejection,
                CandidateLoss,
                CandidateRejections,
                OldLoss,
                OldRejections,
                RejectionDuringLossEdit,
            ] {
                if window == Window::Immediate
                    && matches!(risk, OldLoss | OldRejections | RejectionDuringLossEdit)
                {
                    continue;
                }
                if !mixed_at(window, risk).await {
                    failures.push((window, risk));
                }
            }
        }
        assert!(failures.is_empty(), "mixed Set failures: {failures:?}");
    });
}

#[test]
fn failed_checkpoint_takes_priority_over_a_mixed_set_veto() {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    LocalSet::new().block_on(&rt, async {
        let mut failed = Vec::new();
        for cmd in [MIXED_LOSS, MIXED_REJECTIONS] {
            let dir = tempfile::tempdir().unwrap();
            let store = scoped(&dir.path().join("risk.json"), "first");
            let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
            let mut node = host(None, false).unwrap();
            node.ctx.execution.risk_gate = gate.clone();
            gate.on_equity_at(100.into(), 1);
            let limits = RiskLimitUpdate {
                strategy: Some("S-001".into()),
                max_daily_loss: Some(5.into()),
                max_consecutive_rejections: Some(if cmd == MIXED_LOSS { 1 } else { 2 }),
                ..Default::default()
            };
            gate.configure(limits.clone(), None).unwrap();
            open_position(&gate, AccountId::from("HYPERLIQUID-001"));
            gate.admit(&[order("one")]).unwrap();
            gate.on_order_rejected(&ClientOrderId::from("one"));
            if cmd == MIXED_LOSS {
                gate.on_mark(order("entry").instrument_id, 96.into(), 2_000_000_000);
            }
            // Drain background writes so only the command's flush can fail.
            gate.configure(limits, None).unwrap();
            let old = gate.config();
            std::fs::rename(store.checkpoint_path(), dir.path().join("held")).unwrap();
            std::fs::create_dir(store.checkpoint_path()).unwrap();
            let command = Command::parse_repl(cmd).unwrap();
            let error = node
                .ctx
                .execute_manual_command(&command, None)
                .await
                .unwrap_err();
            println!(
                "mixed-checkpoint {cmd} {} paused={}",
                error.code,
                gate.is_paused()
            );
            if error.code != "risk_persist_failed" {
                failed.push(cmd);
                continue;
            }
            assert_eq!(gate.config(), old);
            assert_eq!(store.load().unwrap(), old);
            assert_eq!(
                gate.status().per_strategy["S-001"].consecutive_rejections,
                1
            );
            assert!(gate.is_paused() && gate.admit(&[order("blocked")]).is_err());
        }
        assert!(failed.is_empty(), "checkpoint priority: {failed:?}");
    });
}
