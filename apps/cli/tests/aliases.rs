use std::{
    fs,
    process::{Command, Output},
};

#[test]
fn backtest_shorthand_takes_precedence_over_saved_aliases() {
    let temp = tempfile::tempdir().unwrap();
    let aliases = temp.path().join("aliases.json");
    let namespace = format!("alias-bt-{}", std::process::id());
    let cli = |expression: &str| -> Output {
        Command::new(env!("CARGO_BIN_EXE_velo"))
            .env("VELO_ALIASES_FILE", &aliases)
            .env("VELO_IPC_NAMESPACE", &namespace)
            .args(["--environment", "paper", expression])
            .output()
            .unwrap()
    };

    fs::write(
        &aliases,
        r#"{"bt":"query risk","peek":"query instruments"}"#,
    )
    .unwrap();

    // Interactive `--environment backtest` is removed and guides users to `velo backtest run`.
    let removed_env = Command::new(env!("CARGO_BIN_EXE_velo"))
        .env("VELO_ALIASES_FILE", &aliases)
        .env("VELO_IPC_NAMESPACE", &namespace)
        .args(["--environment", "backtest", "query risk"])
        .output()
        .unwrap();
    assert!(!removed_env.status.success());
    assert!(
        String::from_utf8(removed_env.stderr)
            .unwrap()
            .contains("velo backtest run")
    );

    let rejected = cli("alias Bt query risk");
    assert!(!rejected.status.success(), "{rejected:?}");
    assert!(
        String::from_utf8(rejected.stderr)
            .unwrap()
            .contains("is reserved")
    );

    assert!(cli("unalias bt").status.success());
    let remaining = cli("alias list");
    assert!(remaining.status.success(), "{remaining:?}");
    assert_eq!(remaining.stdout, b"peek = query instruments\n");
}

#[test]
fn backtest_and_bt_passthrough_preserve_full_exit_code() {
    let temp = tempfile::tempdir().unwrap();

    #[cfg(windows)]
    let (stub, expected_code) = {
        let stub = temp.path().join("velo-runner-stub.cmd");
        fs::write(&stub, "@echo off\r\nexit /b 301\r\n").unwrap();
        (stub, 301)
    };

    #[cfg(unix)]
    let (stub, expected_code) = {
        use std::os::unix::fs::PermissionsExt;
        let stub = temp.path().join("velo-runner-stub.sh");
        fs::write(&stub, "#!/bin/sh\nexit 42\n").unwrap();
        let mut perms = fs::metadata(&stub).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&stub, perms).unwrap();
        (stub, 42)
    };

    for alias in ["backtest", "bt"] {
        let out = Command::new(env!("CARGO_BIN_EXE_velo"))
            .env("VELO_RUNNER", &stub)
            .args([alias, "run", "--help"])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(expected_code),
            "alias `{alias} run` altered exit code: status={:?}, stderr={}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[cfg(windows)]
mod windows_ctrl_c {
    use std::{
        env,
        fs::{self, File},
        io::{self, Write},
        os::windows::process::CommandExt,
        path::PathBuf,
        process::{Command, Stdio},
        sync::atomic::{AtomicBool, Ordering},
        thread,
        time::{Duration, Instant},
    };

    use serde_json::Value;
    use windows_sys::{
        Win32::System::{
            Console::{CTRL_C_EVENT, GenerateConsoleCtrlEvent, SetConsoleCtrlHandler},
            Threading::CREATE_NO_WINDOW,
        },
        core::BOOL,
    };

    const STATUS_CONTROL_C_EXIT: i32 = 0xC000_013Au32 as i32;
    static FAKE_RUNNER_GOT_CTRL_C: AtomicBool = AtomicBool::new(false);

    unsafe extern "system" fn driver_ignore_ctrl_c(ctrl_type: u32) -> BOOL {
        if ctrl_type == CTRL_C_EVENT { 1 } else { 0 }
    }

    unsafe extern "system" fn fake_runner_ctrl_c(ctrl_type: u32) -> BOOL {
        if ctrl_type == CTRL_C_EVENT {
            FAKE_RUNNER_GOT_CTRL_C.store(true, Ordering::SeqCst);
            1
        } else {
            0
        }
    }

    #[test]
    fn backtest_and_bt_ctrl_c_preserves_runner_exit_code() {
        let current_exe = env::current_exe().unwrap();
        for (alias, expected_code) in [("backtest", 1), ("bt", 1), ("bt", 73)] {
            let temp = tempfile::tempdir().unwrap();
            let ready_file = temp.path().join("ready");
            let stdout_file = temp.path().join("stdout.json");
            let stderr_file = temp.path().join("stderr.log");
            let exit_file = temp.path().join("exit_code.txt");

            let driver_out = Command::new(&current_exe)
                .args([
                    "--exact",
                    "windows_ctrl_c::ctrl_c_console_driver",
                    "--ignored",
                    "--nocapture",
                ])
                .env("VELO_TEST_ALIAS", alias)
                .env("VELO_TEST_EXPECTED_EXIT", expected_code.to_string())
                .env("VELO_TEST_READY_FILE", &ready_file)
                .env("VELO_TEST_STDOUT_FILE", &stdout_file)
                .env("VELO_TEST_STDERR_FILE", &stderr_file)
                .env("VELO_TEST_EXIT_FILE", &exit_file)
                .creation_flags(CREATE_NO_WINDOW)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output()
                .unwrap();

            assert!(
                driver_out.status.success(),
                "console driver failed for `{alias} run`: status={:?}\nstdout={}\nstderr={}",
                driver_out.status,
                String::from_utf8_lossy(&driver_out.stdout),
                String::from_utf8_lossy(&driver_out.stderr),
            );

            let recorded_code: i32 = fs::read_to_string(&exit_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let stdout = fs::read_to_string(&stdout_file).unwrap();
            let stderr = fs::read_to_string(&stderr_file).unwrap();
            assert_ne!(
                recorded_code, STATUS_CONTROL_C_EXIT,
                "velo `{alias} run` terminated with STATUS_CONTROL_C_EXIT instead of propagating runner exit code (stdout={stdout:?}, stderr={stderr:?})"
            );
            assert_eq!(
                recorded_code, expected_code,
                "velo `{alias} run` did not preserve runner exit code on Ctrl+C (stdout={stdout:?}, stderr={stderr:?})"
            );

            // `libtest` prints its `running 1 test` header before invoking the fake runner helper.
            let json_line = stdout
                .lines()
                .rev()
                .find(|line| line.trim_start().starts_with('{'))
                .unwrap_or(&stdout);
            let json: Value = serde_json::from_str(json_line).unwrap_or_else(|err| {
                panic!("expected JSON line from `{alias} run` ({err}): stdout={stdout:?}, stderr={stderr:?}")
            });
            assert_eq!(json["status"], "failed", "{json}");
            assert_eq!(json["summary"]["frames"], 4096, "{json}");
        }
    }

    #[test]
    #[ignore]
    fn ctrl_c_console_driver() {
        let alias = env::var("VELO_TEST_ALIAS").unwrap();
        let expected_exit = env::var("VELO_TEST_EXPECTED_EXIT").unwrap();
        let ready_file = PathBuf::from(env::var_os("VELO_TEST_READY_FILE").unwrap());
        let stdout_file = PathBuf::from(env::var_os("VELO_TEST_STDOUT_FILE").unwrap());
        let stderr_file = PathBuf::from(env::var_os("VELO_TEST_STDERR_FILE").unwrap());
        let exit_file = PathBuf::from(env::var_os("VELO_TEST_EXIT_FILE").unwrap());

        // Clear any inherited `SetConsoleCtrlHandler(None, 1)` ignore attribute (which Windows
        // inherits even across `CREATE_NO_WINDOW`) before installing our non-inherited custom
        // handler and spawning descendants.
        let cleared = unsafe { SetConsoleCtrlHandler(None, 0) };
        assert_ne!(
            cleared,
            0,
            "SetConsoleCtrlHandler(None, 0) failed: {}",
            io::Error::last_os_error()
        );

        // Install a custom handler (not NULL/TRUE) so the child `velo` and grandchild fake runner
        // still receive `CTRL_C_EVENT` normally in this isolated console.
        let installed = unsafe { SetConsoleCtrlHandler(Some(driver_ignore_ctrl_c), 1) };
        assert_ne!(
            installed,
            0,
            "SetConsoleCtrlHandler failed: {}",
            io::Error::last_os_error()
        );

        let current_exe = env::current_exe().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_velo"))
            .env("VELO_RUNNER", &current_exe)
            .env("VELO_TEST_EXPECTED_EXIT", expected_exit)
            .env("VELO_TEST_READY_FILE", &ready_file)
            .args([
                &alias,
                "run",
                "--exact",
                "windows_ctrl_c::ctrl_c_fake_runner",
                "--ignored",
                "--nocapture",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::from(File::create(&stdout_file).unwrap()))
            .stderr(Stdio::from(File::create(&stderr_file).unwrap()))
            .spawn()
            .unwrap();

        let ready_deadline = Instant::now() + Duration::from_secs(10);
        while !ready_file.is_file() {
            if let Some(status) = child.try_wait().unwrap() {
                panic!(
                    "velo exited before fake runner installed Ctrl+C handler: status={status:?}"
                );
            }
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for fake runner readiness"
            );
            thread::sleep(Duration::from_millis(10));
        }

        let sent = unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) };
        assert_ne!(
            sent,
            0,
            "GenerateConsoleCtrlEvent failed: {}",
            io::Error::last_os_error()
        );

        let exit_deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= exit_deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("timed out waiting for velo `{alias} run` to exit after Ctrl+C");
            }
            thread::sleep(Duration::from_millis(20));
        };

        let code = status.code().expect("Windows process must have exit code");
        fs::write(&exit_file, code.to_string()).unwrap();
    }

    #[test]
    #[ignore]
    fn ctrl_c_fake_runner() {
        let expected_exit: i32 = env::var("VELO_TEST_EXPECTED_EXIT")
            .unwrap()
            .parse()
            .unwrap();
        let ready_file = PathBuf::from(env::var_os("VELO_TEST_READY_FILE").unwrap());

        FAKE_RUNNER_GOT_CTRL_C.store(false, Ordering::SeqCst);
        let installed = unsafe { SetConsoleCtrlHandler(Some(fake_runner_ctrl_c), 1) };
        assert_ne!(installed, 0, "fake runner SetConsoleCtrlHandler failed");
        fs::write(&ready_file, "ready").unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        while !FAKE_RUNNER_GOT_CTRL_C.load(Ordering::SeqCst) {
            if Instant::now() >= deadline {
                eprintln!("fake runner did not receive CTRL_C_EVENT within timeout");
                let _ = io::stderr().flush();
                std::process::exit(99);
            }
            thread::sleep(Duration::from_millis(10));
        }

        // Wait briefly before emitting JSON and exiting so we also verify `velo` waits for child
        // teardown instead of exiting early when Ctrl+C arrives.
        thread::sleep(Duration::from_millis(150));
        // Serial libtest leaves its test name on an unfinished stdout line.
        println!("\n{{\"status\":\"failed\",\"summary\":{{\"frames\":4096}}}}");
        let _ = io::stdout().flush();
        std::process::exit(expected_exit);
    }

    #[test]
    fn backtest_and_bt_ctrl_c_works_under_inherited_ctrl_c_ignore() {
        let current_exe = env::current_exe().unwrap();
        let out = Command::new(&current_exe)
            .args([
                "--exact",
                "windows_ctrl_c::ctrl_c_inherited_ignore_parent",
                "--ignored",
                "--nocapture",
            ])
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "inherited-ignore parent test failed: status={:?}\nstdout={}\nstderr={}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }

    #[test]
    #[ignore]
    fn ctrl_c_inherited_ignore_parent() {
        // Simulate a parent test harness/daemon that has disabled Ctrl+C via
        // `SetConsoleCtrlHandler(None, 1)` before spawning isolated console tests.
        let disabled = unsafe { SetConsoleCtrlHandler(None, 1) };
        assert_ne!(
            disabled,
            0,
            "SetConsoleCtrlHandler(None, 1) failed: {}",
            io::Error::last_os_error()
        );
        backtest_and_bt_ctrl_c_preserves_runner_exit_code();
    }
}

#[cfg(unix)]
mod unix_sigint {
    use std::{
        env,
        fs::{self, File},
        io::{self, Write},
        path::PathBuf,
        process::{Command, Stdio},
        ptr,
        sync::atomic::{AtomicBool, Ordering},
        thread,
        time::{Duration, Instant},
    };

    use serde_json::Value;

    static FAKE_RUNNER_GOT_SIGINT: AtomicBool = AtomicBool::new(false);

    extern "C" fn fake_runner_sigint(_: libc::c_int) {
        FAKE_RUNNER_GOT_SIGINT.store(true, Ordering::SeqCst);
    }

    #[test]
    fn backtest_and_bt_pid_sigint_forwards_and_preserves_runner_exit_code() {
        let current_exe = env::current_exe().unwrap();
        for (alias, expected_code) in [("backtest", 1), ("bt", 1), ("bt", 73)] {
            let temp = tempfile::tempdir().unwrap();
            let ready_file = temp.path().join("ready");
            let stdout_file = temp.path().join("stdout.json");
            let stderr_file = temp.path().join("stderr.log");

            let mut child = Command::new(env!("CARGO_BIN_EXE_velo"))
                .env("VELO_RUNNER", &current_exe)
                .env("VELO_TEST_EXPECTED_EXIT", expected_code.to_string())
                .env("VELO_TEST_READY_FILE", &ready_file)
                .args([
                    alias,
                    "run",
                    "--exact",
                    "unix_sigint::sigint_fake_runner",
                    "--ignored",
                    "--nocapture",
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::from(File::create(&stdout_file).unwrap()))
                .stderr(Stdio::from(File::create(&stderr_file).unwrap()))
                .spawn()
                .unwrap();

            let ready_deadline = Instant::now() + Duration::from_secs(10);
            while !ready_file.is_file() {
                if let Some(status) = child.try_wait().unwrap() {
                    let stdout = fs::read_to_string(&stdout_file).unwrap_or_default();
                    let stderr = fs::read_to_string(&stderr_file).unwrap_or_default();
                    panic!(
                        "velo `{alias} run` exited before fake runner installed SIGINT handler: status={status:?}, stdout={stdout:?}, stderr={stderr:?}"
                    );
                }
                assert!(
                    Instant::now() < ready_deadline,
                    "timed out waiting for fake runner readiness"
                );
                thread::sleep(Duration::from_millis(10));
            }

            // Send PID-directed SIGINT only to `velo` (not the process group) to verify `velo`
            // forwards SIGINT to its `velo-runner` child instead of swallowing it.
            let velo_pid = libc::pid_t::try_from(child.id()).unwrap();
            assert!(velo_pid > 0);
            let rc = unsafe { libc::kill(velo_pid, libc::SIGINT) };
            assert_eq!(
                rc,
                0,
                "kill({velo_pid}, SIGINT) failed: {}",
                io::Error::last_os_error()
            );

            let exit_deadline = Instant::now() + Duration::from_secs(10);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if Instant::now() >= exit_deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("timed out waiting for velo `{alias} run` to exit after PID SIGINT");
                }
                thread::sleep(Duration::from_millis(20));
            };

            let stdout = fs::read_to_string(&stdout_file).unwrap();
            let stderr = fs::read_to_string(&stderr_file).unwrap();
            assert_eq!(
                status.code(),
                Some(expected_code),
                "velo `{alias} run` did not forward PID SIGINT and preserve runner exit code: status={status:?}, stdout={stdout:?}, stderr={stderr:?}"
            );

            // `libtest` prints its `running 1 test` header before invoking the fake runner helper.
            let json_line = stdout
                .lines()
                .rev()
                .find(|line| line.trim_start().starts_with('{'))
                .unwrap_or(&stdout);
            let json: Value = serde_json::from_str(json_line).unwrap_or_else(|err| {
                panic!(
                    "expected JSON line from `{alias} run` ({err}): stdout={stdout:?}, stderr={stderr:?}"
                )
            });
            assert_eq!(json["status"], "failed", "{json}");
            assert_eq!(json["summary"]["frames"], 4096, "{json}");
        }
    }

    #[test]
    #[ignore]
    fn sigint_fake_runner() {
        let expected_exit: i32 = env::var("VELO_TEST_EXPECTED_EXIT")
            .unwrap()
            .parse()
            .unwrap();
        let ready_file = PathBuf::from(env::var_os("VELO_TEST_READY_FILE").unwrap());

        FAKE_RUNNER_GOT_SIGINT.store(false, Ordering::SeqCst);
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        unsafe { libc::sigemptyset(&mut action.sa_mask) };
        action.sa_flags = 0;
        action.sa_sigaction = fake_runner_sigint as *const () as libc::sighandler_t;
        let rc = unsafe { libc::sigaction(libc::SIGINT, &action, ptr::null_mut()) };
        assert_eq!(
            rc,
            0,
            "fake runner sigaction(SIGINT) failed: {}",
            io::Error::last_os_error()
        );
        fs::write(&ready_file, "ready").unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        while !FAKE_RUNNER_GOT_SIGINT.load(Ordering::SeqCst) {
            if Instant::now() >= deadline {
                eprintln!("fake runner did not receive SIGINT within timeout");
                let _ = io::stderr().flush();
                std::process::exit(99);
            }
            thread::sleep(Duration::from_millis(10));
        }

        thread::sleep(Duration::from_millis(150));
        // Serial libtest leaves its test name on an unfinished stdout line.
        println!("\n{{\"status\":\"failed\",\"summary\":{{\"frames\":4096}}}}");
        let _ = io::stdout().flush();
        std::process::exit(expected_exit);
    }
}
