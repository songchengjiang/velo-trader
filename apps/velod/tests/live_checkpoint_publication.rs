//! Exercise the same current-thread runtime, LocalSet and checkpoint owner
//! as the daemon. The post-replace hook models directory latency on Windows.
#![cfg(debug_assertions)]

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::{runtime::Builder, sync::oneshot, task::LocalSet};
use velod::{RiskConfigStore, risk_guard::VeloRiskGuard};

const LIMIT: Duration = Duration::from_secs(10);

fn slow_publish(point: &'static str) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let mut service = VeloRiskGuard::own_checkpoint_writers(rt, ());
    let (rt, _) = service.parts();
    let disk = store.clone();
    let gate = rt
        .block_on(rt.spawn_blocking(move || VeloRiskGuard::with_store(disk, None)))
        .unwrap()
        .unwrap();
    gate.on_equity_update(100.into());
    let local = thread::current().id();
    let (entered, reached) = oneshot::channel();
    let (start, started) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let busy = Arc::new(AtomicBool::new(false));
    let active = busy.clone();
    // The releaser cannot depend on progress in the executor under test.
    let releaser = thread::spawn(move || {
        // Start the measured stall only once both sides reached the barrier.
        // The independent watchdog still releases a blocked executor.
        let _ = started.recv_timeout(LIMIT);
        thread::sleep(Duration::from_millis(540));
        active.store(false, Ordering::Release);
        let _ = release.send(());
    });
    let barrier = Mutex::new(Some((entered, wait)));
    let active = busy.clone();
    gate.on_persistence_for_test(move |p| {
        if p == point {
            let (entered, wait) = barrier.lock().unwrap().take().unwrap();
            active.store(true, Ordering::Release);
            entered.send(thread::current().id()).unwrap();
            wait.recv_timeout(LIMIT * 2).unwrap();
        }
    });
    let (worker, ticks, timer, elapsed, result) = LocalSet::new().block_on(rt, async {
        // Isolate the publication budget from time waiting for a blocking
        // thread or for staging under machine load. Keep the clock stationary
        // until the publisher is inside the irreversible operation.
        tokio::time::pause();
        let work = tokio::task::spawn_local(async move {
            let at = Instant::now();
            let result = gate
                .finish_live_session(true, Duration::from_millis(280))
                .await;
            (at.elapsed(), result)
        });
        tokio::pin!(reached);
        let worker = loop {
            tokio::select! {
                biased;
                worker = &mut reached => break worker.unwrap(),
                () = tokio::task::yield_now() => {}
            }
        };
        tokio::time::resume();
        let mut heartbeat = tokio::time::interval(Duration::from_millis(7));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        heartbeat.tick().await;
        assert!(busy.load(Ordering::Acquire));
        let mut ticks = 0;
        let start_time = Instant::now();
        start.send(()).unwrap();
        let timer = tokio::time::sleep(Duration::from_millis(125));
        tokio::pin!(timer);
        loop {
            tokio::select! {
                biased;
                _ = heartbeat.tick() => ticks += usize::from(busy.load(Ordering::Acquire)),
                () = &mut timer => break,
            }
        }
        let timer = start_time.elapsed();
        let (elapsed, result) = work.await.unwrap();
        (worker, ticks, timer, elapsed, result)
    });
    releaser.join().unwrap();
    service.shutdown().unwrap();
    let clean = store.load_checkpoint().unwrap().unwrap().clean_shutdown;
    let restart = VeloRiskGuard::with_store(store, None).unwrap();
    eprintln!(
        "slow {point} LocalSet={local:?} worker={worker:?} ticks={ticks} timer={timer:?} finish={elapsed:?} result={result:?} clean={clean} paused={}",
        restart.is_paused()
    );
    assert_ne!(local, worker, "blocking publication on LocalSet");
    assert!(ticks > 0 && timer < Duration::from_millis(540));
    assert!(elapsed >= Duration::from_millis(540));
    let error = result.unwrap_err();
    assert!(
        error.message.contains("deadline") && error.message.contains("replaced"),
        "{error:?}"
    );
    assert!(clean && !restart.is_paused());
}

#[test]
fn slow_persist() {
    slow_publish("clean-persist");
}
#[test]
fn slow_directory_callback() {
    slow_publish("clean-replaced");
}

#[derive(Clone, Copy, Debug)]
enum Veto {
    Cancel,
    Abnormal,
    Deadline,
}

fn before_authorization(queued: bool, veto: Veto) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let rt = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let mut service = VeloRiskGuard::own_checkpoint_writers(rt, ());
    let (rt, _) = service.parts();
    let disk = store.clone();
    let gate = rt
        .block_on(rt.spawn_blocking(move || VeloRiskGuard::with_store(disk, None)))
        .unwrap()
        .unwrap();
    gate.on_equity_update(100.into());
    let (entered, reached) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let barrier = Mutex::new(Some((entered, wait)));
    let hold = move || {
        let (entered, wait) = barrier.lock().unwrap().take().unwrap();
        entered.send(thread::current().id()).unwrap();
        wait.recv_timeout(LIMIT).unwrap();
    };
    LocalSet::new().block_on(rt, async {
        let mut reached = Some(reached);
        if queued {
            rt.spawn_blocking(hold);
            assert_ne!(
                thread::current().id(),
                reached.take().unwrap().await.unwrap()
            );
        } else {
            gate.on_persistence_for_test(move |point| {
                if point == "clean-ready" {
                    hold();
                }
            });
        }
        let mut stop = Box::pin(gate.finish_live_session(true, LIMIT));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(stop.as_mut().poll(cx).is_pending()))
                .await
        );
        if let Some(reached) = reached {
            assert_ne!(thread::current().id(), reached.await.unwrap());
        }
        match veto {
            Veto::Cancel => drop(stop),
            Veto::Abnormal => {
                gate.mark_abnormal_exit();
                release.send(()).unwrap();
                assert!(stop.await.unwrap_err().message.contains("revoked"));
                return;
            }
            Veto::Deadline => {
                tokio::time::pause();
                // Advance past the timer wheel's millisecond rounding even
                // if the blocking pool is full and cannot auto-advance.
                tokio::time::advance(LIMIT + Duration::from_millis(2)).await;
                assert!(stop.await.unwrap_err().message.contains("not replaced"));
            }
        }
        release.send(()).unwrap();
    });
    service.shutdown().unwrap();
    assert!(
        !store.load_checkpoint().unwrap().unwrap().clean_shutdown,
        "{veto:?}"
    );
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        1,
        "staged file leaked"
    );
    assert!(VeloRiskGuard::with_store(store, None).unwrap().is_paused());
}

#[test]
fn queued_workers_cannot_publish_after_veto() {
    for veto in [Veto::Cancel, Veto::Abnormal, Veto::Deadline] {
        before_authorization(true, veto);
    }
}

#[test]
fn staged_workers_cannot_publish_after_veto() {
    for veto in [Veto::Cancel, Veto::Abnormal, Veto::Deadline] {
        before_authorization(false, veto);
    }
}
