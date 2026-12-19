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
