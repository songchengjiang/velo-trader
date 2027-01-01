#![cfg(windows)]

use std::{
    os::windows::process::CommandExt,
    process::{Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use velo_command::{
    ipc::{Endpoint, LocalListener, read_frame, write_frame},
    jobs::{CAPABILITY, JobControl, JobEvent},
    protocol::{ControlRequest, Environment, IpcRequest, Reply},
};
use windows_sys::Win32::System::{
    Console::{
        CTRL_C_EVENT, GenerateConsoleCtrlEvent, GetConsoleProcessList, SetConsoleCtrlHandler,
    },
    Threading::CREATE_NO_WINDOW,
};

unsafe extern "system" fn ignore_in_driver(event: u32) -> i32 {
    i32::from(event == CTRL_C_EVENT)
}

fn interrupt(child: u32) {
    let mut pids = [0; 2];
    // SAFETY: do not broadcast unless only our private driver and CLI share this console.
    assert_eq!(unsafe { GetConsoleProcessList(pids.as_mut_ptr(), 2) }, 2);
    assert!(pids.contains(&std::process::id()) && pids.contains(&child));
    assert_ne!(unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) }, 0);
}

#[tokio::test]
async fn repeated_ctrl_c_waits_for_the_terminal_frame() {
    const MODE: &str = "VELO_TEST_DOUBLE_CTRL_C";
    let Ok(mode) = std::env::var(MODE) else {
        let mut failures = Vec::new();
        for mode in ["run", "opt", "startup", "acknowledged", "partial"] {
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "repeated_ctrl_c_waits_for_the_terminal_frame",
                    "--nocapture",
                ])
                .env(MODE, mode)
                .creation_flags(CREATE_NO_WINDOW)
                .stdout(Stdio::null())
                .status()
                .unwrap();
            if !status.success() {
                failures.push(mode);
            }
        }
        assert!(failures.is_empty(), "{failures:?}");
        return;
    };
    // SAFETY: clear the inherited ignore flag in this isolated process only.
    // The driver handler stays installed for its lifetime and is not inherited.
    unsafe {
        assert_ne!(SetConsoleCtrlHandler(None, 0), 0);
        assert_ne!(SetConsoleCtrlHandler(Some(ignore_in_driver), 1), 0);
    }
    let dir = tempfile::tempdir().unwrap();
    let namespace = format!("bt-double-{}", std::process::id());
    let ep = Endpoint::with_namespace(Environment::Backtest, &namespace).unwrap();
    let mut listener = LocalListener::bind(&ep).unwrap();
    let command = if mode == "opt" { "opt" } else { "run" };
    let mut child = Command::new(env!("CARGO_BIN_EXE_velo"))
        .args([
            "strat",
            "bt",
            command,
            "--json",
            "--strategy",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../examples/strategies/observe-btc"
            ),
        ])
        .env("VELO_IPC_NAMESPACE", &namespace)
        .env("VELO_DATA_DIR", dir.path())
        .env("VELO_DAEMON_BIN", dir.path().join("absent"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let exchange = async {
        let mut probe = listener.accept().await.unwrap();
        assert!(matches!(
            read_frame(&mut probe).await.unwrap(),
            Some(IpcRequest::Control(ControlRequest::DaemonInfo))
        ));
        if mode == "startup" {
            interrupt(child.id());
            assert!(
                read_frame::<_, IpcRequest>(&mut probe)
                    .await
                    .unwrap()
                    .is_none()
            );
            return;
        }
        let info: velo_command::protocol::DaemonInfo = serde_json::from_value(serde_json::json!({
            "daemon_kind":"velot",
            "engine_parity_version":velo_command::protocol::ENGINE_PARITY_VERSION,
            "sdk_version":velo_command::sdk_assets::SDK_VERSION,
            "sdk_sha256":*velo_command::sdk_assets::SDK_SHA256,
            "daemon_version":"fixture", "ipc_schema_version":1,"environment":"backtest", "pid":std::process::id(), "execute_enabled":false,
            "offline":true, "book_feed":"historical", "capabilities":[CAPABILITY], "server_instance_id":"private"
        })).unwrap();
        write_frame(&mut probe, &Reply::DaemonInfo { info: info.clone() })
            .await
            .unwrap();
        let mut peer = listener.accept().await.unwrap();
        assert!(matches!(
            read_frame(&mut peer).await.unwrap(),
            Some(IpcRequest::Control(ControlRequest::DaemonInfo))
        ));
        write_frame(&mut peer, &Reply::DaemonInfo { info })
            .await
            .unwrap();
        let Some(IpcRequest::Backtest(job)) = read_frame(&mut peer).await.unwrap() else {
            panic!("missing job");
        };
        let job_id = job.request_id;
        write_frame(&mut peer, &JobEvent::BacktestAccepted { job_id })
            .await
            .unwrap();
        interrupt(child.id());
        assert!(
            matches!(read_frame(&mut peer).await.unwrap(), Some(JobControl::Cancel { job_id: id }) if id == job_id)
        );
        write_frame(&mut peer, &JobEvent::CancelAck { job_id })
            .await
            .unwrap();
        sleep(Duration::from_millis(75)).await;
        interrupt(child.id());
        sleep(Duration::from_millis(600)).await;
        let early = child.try_wait().unwrap();
        assert!(
            early.is_none(),
            "{mode} exited before the terminal event: {early:?}"
        );
        let terminal = if mode == "acknowledged" {
            JobEvent::Finished {
                job_id,
                code: 1,
                error: Some("canceled during drain".into()),
            }
        } else {
            JobEvent::BacktestCanceled {
                job_id,
                partial: matches!(mode.as_str(), "partial" | "opt")
                    .then(|| serde_json::json!({"summary":{"frames":7}})),
            }
        };
        write_frame(&mut peer, &terminal).await.unwrap();
        while let Some(control) = read_frame::<_, JobControl>(&mut peer).await.unwrap() {
            assert!(matches!(control, JobControl::Heartbeat), "duplicate Cancel");
        }
    };
    if timeout(Duration::from_secs(10), exchange).await.is_err() {
        let _ = child.kill();
        let _ = child.wait();
        panic!("timeout in {mode}");
    }
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(130), "{output:?}");
    let envelope = velo_command::test_project::bt_envelope(&output);
    assert_eq!(envelope["command"], format!("strat.bt.{command}"));
    if mode == "partial" {
        assert_eq!(envelope["data"]["summary"]["frames"], 7);
    } else {
        assert!(envelope.get("data").is_none());
    }
    eprintln!("{mode}: canceled, exit 130");
}
