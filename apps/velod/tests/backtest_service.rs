//! Exercise the dedicated job connection, independently of the trading service.
use std::{process::Stdio, time::Duration};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};
use velo_command::{
    ipc::{Endpoint, connect, read_frame, write_frame},
    jobs::*,
    protocol::{ControlRequest, Environment, IpcRequest, Reply},
};

#[tokio::test]
async fn historical_service_isolates_jobs_and_rejects_duplicate_identity() {
    let namespace = format!("bt-contract-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Backtest, &namespace).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_velod"))
        .env("VELO_IPC_NAMESPACE", &namespace)
        .args(["--environment", "backtest", "--idle-timeout-secs", "60"])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(25), async {
        let mut control = loop {
            if let Ok(conn) = connect(&endpoint).await {
                break conn;
            }
            assert!(child.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(50)).await;
        };
        write_frame(
            &mut control,
            &IpcRequest::Control(ControlRequest::DaemonInfo),
        )
        .await
        .unwrap();
        let Some(Reply::DaemonInfo { info }) = read_frame(&mut control).await.unwrap() else {
            panic!("missing capability response")
        };
        assert_eq!(info.environment, Environment::Backtest);
        assert!(info.offline && !info.execute_enabled);
        assert!(info.capabilities.iter().any(|c| c == CAPABILITY));
        let request = |id| {
            IpcRequest::Backtest(JobRequest {
                bundles: vec![],
                server_instance_id: info.server_instance_id.clone().unwrap(),
                session_id: "test-client".into(),
                request_id: id,
                args: vec!["run".into(), "--help".into()],
                cwd: std::env::current_dir().unwrap(),
            })
        };
        let mut a = connect(&endpoint).await.unwrap();
        let mut b = connect(&endpoint).await.unwrap();
        write_frame(&mut a, &request(1)).await.unwrap();
        write_frame(&mut a, &JobControl::Cancel { job_id: 1 })
            .await
            .unwrap();
        write_frame(&mut b, &request(2)).await.unwrap();
        let mut ack = false;
        loop {
            match read_frame::<_, JobEvent>(&mut a).await.unwrap().unwrap() {
                JobEvent::CancelAck { job_id: 1 } => ack = true,
                JobEvent::BacktestCanceled { job_id: 1, .. } => {
                    assert!(ack);
                    break;
                }
                JobEvent::Finished {
                    job_id: 1, code: 0, ..
                } => {
                    assert!(!ack);
                    break;
                }
                JobEvent::Finished { .. } => panic!("job A failed"),
                _ => {}
            }
        }
        let mut report = Vec::new();
        loop {
            match read_frame::<_, JobEvent>(&mut b).await.unwrap().unwrap() {
                JobEvent::Chunk {
                    kind: StreamKind::Report,
                    job_id: 2,
                    data,
                    ..
                } => report.extend(data),
                JobEvent::Finished {
                    job_id: 2, code: 0, ..
                } => break,
                JobEvent::Finished { .. } | JobEvent::BacktestCanceled { .. } => {
                    panic!("job B was interrupted")
                }
                _ => {}
            }
        }
        assert!(String::from_utf8(report).unwrap().contains("--strategy"));
        let mut dup = connect(&endpoint).await.unwrap();
        write_frame(&mut dup, &request(2)).await.unwrap();
        assert!(matches!(
            read_frame(&mut dup).await.unwrap(),
            Some(JobEvent::Finished {
                code: 1,
                error: Some(_),
                ..
            })
        ));
        write_frame(&mut control, &IpcRequest::Control(ControlRequest::Shutdown))
            .await
            .unwrap();
        assert!(matches!(
            read_frame(&mut control).await.unwrap(),
            Some(Reply::ShutdownAck)
        ));
        assert!(child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}
