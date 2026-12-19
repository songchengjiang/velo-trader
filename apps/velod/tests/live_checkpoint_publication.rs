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
        started.recv_timeout(LIMIT).unwrap();
        thread::sleep(Duration::from_millis(540));
        active.store(false, Ordering::Release);
        release.send(()).unwrap();
    });
    let barrier = Mutex::new(Some((entered, wait)));
    let active = busy.clone();
    gate.on_persistence_for_test(move |p| {
        if p == point {
            let (entered, wait) = barrier.lock().unwrap().take().unwrap();
            active.store(true, Ordering::Release);
            entered
                .send((thread::current().id(), Instant::now()))
                .unwrap();
            start.send(()).unwrap();
            wait.recv_timeout(LIMIT).unwrap();
        }
    });
    let (worker, ticks, timer, elapsed, result) = LocalSet::new().block_on(rt, async {
        let work = tokio::task::spawn_local(async move {
            let at = Instant::now();
            let result = gate
                .finish_live_session(true, Duration::from_millis(280))
                .await;
            (at.elapsed(), result)
        });
        let (worker, start) = reached.await.unwrap();
        let mut ticks = 0;
        let mut heartbeat = tokio::time::interval(Duration::from_millis(7));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let timer = tokio::time::sleep_until((start + Duration::from_millis(125)).into());
        tokio::pin!(timer);
        loop {
            tokio::select! {
                biased;
                () = &mut timer => break,
                _ = heartbeat.tick() => ticks += usize::from(busy.load(Ordering::Acquire)),
            }
        }
        let timer = start.elapsed();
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
