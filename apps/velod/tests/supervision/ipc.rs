use super::*;
use crate::reporting::Reporter;
use velo_command::ipc::Endpoint;

async fn exercise(send_ok: bool) {
    let reporter = Reporter::start().unwrap();
    let environment = Environment::Paper;
    let endpoint = Endpoint::with_namespace(
        environment,
        &format!("exit-{}-{send_ok}", std::process::id()),
    )
    .unwrap();
    let mut listener = LocalListener::bind(&endpoint).unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    if send_ok {
        tx.send(Ok(())).unwrap();
    }
    drop(tx);
    let info: DaemonInfo = serde_json::from_value(serde_json::json!({
        "pid": std::process::id(), "environment": environment,
        "execute_enabled": false, "offline": true, "book_feed": "l2Book"
    }))
    .unwrap();
    let run = run_with_node_exit(
        &mut listener,
        environment,
        std::future::pending(),
        LocalBackend::OfflinePaperFixture,
        reporter.sender(),
        info,
        Some(rx),
    );
    let result = timeout(Duration::from_secs(3), run)
        .await
        .expect("IPC still accepting");
    assert!(result.is_err(), "unexpected service success");
}

#[tokio::test]
async fn closed_exit_channel() {
    tokio::task::LocalSet::new()
        .run_until(exercise(false))
        .await;
}

#[tokio::test]
async fn unexpected_ok() {
    tokio::task::LocalSet::new().run_until(exercise(true)).await;
}

#[cfg(debug_assertions)]
#[test]
fn host_failure_bounds_ipc_with_stalled_resume() {
    use nautilus_model::identifiers::{AccountId, TraderId};
    use velo_command::ipc::connect;
    use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = LiveNodeHost::build_offline_live_for_test(
        TraderId::from("TRADER-TEST"),
        velo_venues::HyperliquidAdapter::venue_id(),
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
    let gate = host.ctx.execution.risk_gate.clone();
    gate.on_equity_update(100.into());
    gate.set_paused(true, None).unwrap();
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let barrier = std::sync::Mutex::new(Some((entered, wait)));
    gate.on_persistence_for_test(move |p| {
        if p == "resume-before" {
            let (tx, rx) = barrier.lock().unwrap().take().unwrap();
            tx.send(()).unwrap();
            rx.recv_timeout(Duration::from_secs(15)).unwrap();
        }
    });
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&rt, async {
        let reporter = Reporter::start().unwrap();
        let env = Environment::Paper;
        let endpoint = Endpoint::with_namespace(env,&format!("stalled-resume-{}",std::process::id())).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (tx,rx) = mpsc::unbounded_channel();
        let backend = LocalBackend::Live { state: new_shared_live_state(host.ctx.clone(), true, None) };
        let info = serde_json::from_value(serde_json::json!({
            "pid":std::process::id(), "environment":env, "execute_enabled":false, "offline":true, "book_feed":"l2Book"
        })).unwrap();
        let reports = reporter.sender();
        let task = tokio::task::spawn_local(async move {
            run_with_node_exit(&mut listener,env,std::future::pending(),backend,reports,info,Some(rx)).await
        });
        let mut stream = connect(&endpoint).await.unwrap();
        write_frame(&mut stream,&IpcRequest::Command(Request {command: Command::Resume,instrument:None,workdir:None})).await.unwrap();
        timeout(Duration::from_secs(5),reached).await.unwrap().unwrap();
        tokio::time::pause();
        tx.send(Err(anyhow::anyhow!("injected host failure"))).unwrap();
        while !gate.reconcile_blocking() { tokio::task::yield_now().await; }
        tokio::time::advance(Duration::from_secs(120)).await;
        tokio::task::yield_now().await;
        let exited = task.is_finished();
        release.send(()).unwrap();
        assert!(exited, "IPC still waiting on blocked resume at +120s");
        assert!(task.await.unwrap().is_err());
    });
    drop(rt);
    assert!(velod::RiskConfigStore::new(path).load().unwrap().paused);
}
