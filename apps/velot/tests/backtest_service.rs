// SPDX-License-Identifier: LGPL-3.0-or-later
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
    let dir = tempfile::tempdir().unwrap();
    let namespace = format!("bt-contract-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Backtest, &namespace).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_velot"))
        .env("VELO_IPC_NAMESPACE", &namespace)
        .env("VELO_DATA_DIR", dir.path())
        .args(["serve", "--idle-timeout-secs", "60"])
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
        assert_eq!(info.daemon_kind, velo_command::protocol::DaemonKind::Velot);
        assert_eq!(info.ipc_schema_version, 1);
        assert_eq!(info.engine_parity_version, 1);
        assert_eq!(info.sdk_version, velo_command::sdk_assets::SDK_VERSION);
        assert_eq!(info.sdk_sha256, *velo_command::sdk_assets::SDK_SHA256);
        assert!(info.capabilities.iter().any(|c| c == CAPABILITY_V2));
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

#[tokio::test]
async fn default_service_excludes_a_second_listener_and_releases_after_idle() {
    let dir = tempfile::tempdir().unwrap();
    let namespace = format!("idle-{}", std::process::id());
    let endpoint = Endpoint::velot_with_namespace(&namespace).unwrap();
    assert!(endpoint.name().starts_with("velot-v1-"));
    let log = velo_command::data_dir::velot_log_path_in(dir.path(), Some(&namespace)).unwrap();
    let spawn = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_velot"))
            .env("VELO_DATA_DIR", dir.path())
            .env("VELO_IPC_NAMESPACE", &namespace)
            .env("VELO_DAEMON_LOG_PATH", &log)
            .args(args)
            .stdin(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let mut child = spawn(&[
        "--idle-timeout-secs",
        "1",
        "--max-jobs",
        "1",
        "--memory-limit-mib",
        "1",
    ]);
    timeout(Duration::from_secs(15), async {
        let mut peer = loop {
            if let Ok(peer) = connect(&endpoint).await {
                break peer;
            }
            assert!(child.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(25)).await;
        };
        write_frame(&mut peer, &IpcRequest::Control(ControlRequest::DaemonInfo))
            .await
            .unwrap();
        let Some(Reply::DaemonInfo { info }) = read_frame(&mut peer).await.unwrap() else {
            panic!("missing info")
        };
        assert_eq!(info.pid, child.id().unwrap());
        assert_eq!(info.log_path.as_deref(), log.to_str());
        assert!(!spawn(&["serve"]).wait().await.unwrap().success());
        write_frame(
            &mut peer,
            &IpcRequest::Backtest(JobRequest {
                bundles: vec![],
                server_instance_id: info.server_instance_id.unwrap(),
                session_id: "budget".into(),
                request_id: 1,
                args: vec!["run".into(), "--help".into()],
                cwd: dir.path().to_owned(),
            }),
        )
        .await
        .unwrap();
        let Some(JobEvent::Finished {
            code: 1,
            error: Some(error),
            ..
        }) = read_frame(&mut peer).await.unwrap()
        else {
            panic!("admitted over-budget job")
        };
        assert!(
            error.contains("Backtest host memory budget exceeded"),
            "{error}"
        );
        drop(peer);
        assert!(child.wait().await.unwrap().success());
        assert!(connect(&endpoint).await.is_err());
    })
    .await
    .unwrap();
}
