use super::{Fixture, decode};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

#[test]
fn real_interrupt_reaps_strategy_runner() {
    #[cfg(windows)]
    if !platform::private_driver() {
        return;
    }

    let f = Fixture::new("ctrl-c");
    f.one(&["strat", "init", "demo", "--json"], 0);
    fs::write(
        f.dir.path().join("demo/tests/slow.test.ts"),
        r#"import {test} from "@velo/strategy-sdk/testing"; test("slow",()=>{while(true){}});"#,
    )
    .unwrap();
    for mode in ["single", "double", "session", "idle"] {
        interrupt(&f, mode);
    }
}

fn interrupt(f: &Fixture, mode: &str) {
    let job = [
        "strat",
        "test",
        "demo/tests/slow.test.ts",
        "--timeout-ms",
        "4000",
    ];
    let mut command = if matches!(mode, "session" | "idle") {
        f.command(&["--stdin", "--no-autostart", "--json"])
    } else {
        let mut command = f.command(&job);
        command.arg("--json");
        command
    };
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut command, 0);
    let mut cli = command
        .env_remove("VELO_DAEMON_BIN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdin = cli.stdin.as_mut().unwrap();
    if mode == "session" {
        writeln!(stdin, "{}", job.join(" ")).unwrap();
    }
    let runner = if mode == "idle" {
        // A comment larger than the pipe buffer makes the writer wait for
        // the CLI to start reading after installing its signal handler.
        writeln!(stdin, "#{}", " ".repeat(256 * 1024)).unwrap();
        None
    } else {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(runner) = platform::runner(cli.id()) {
                break Some(runner);
            }
            assert!(
                cli.try_wait().unwrap().is_none(),
                "{mode}: CLI exited early"
            );
            assert!(Instant::now() < deadline, "{mode}: runner never started");
            thread::sleep(Duration::from_millis(20));
        }
    };
    let mut stdout = BufReader::new(cli.stdout.take().unwrap());
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut line = Vec::new();
        stdout.read_until(b'\n', &mut line).unwrap();
        let _ = tx.send((line, stdout));
    });
    platform::signal(cli.id(), runner.as_ref(), mode == "double");
    let Ok((line, mut stdout)) = rx.recv_timeout(Duration::from_secs(3)) else {
        let _ = cli.kill();
        let _ = cli.wait();
        panic!("{mode}: no response before the strategy timeout");
    };
    // Check at the first response, before closing stdin or waiting for velo.
    if let Some(runner) = runner {
        platform::assert_reaped(runner);
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    while cli.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            let _ = cli.kill();
            let _ = cli.wait();
            panic!("{mode}: CLI did not exit with stdin still open");
        }
        thread::sleep(Duration::from_millis(10));
    }
    let mut output = cli.wait_with_output().unwrap();
    assert_eq!(
        stdout.read_to_end(&mut output.stdout).unwrap(),
        0,
        "{mode}: extra output"
    );
    output.stdout = line;
    let rows = decode(output, 130);
    if mode == "idle" {
        assert!(rows.is_empty());
        return;
    }
    assert_eq!(rows.len(), 1, "{mode}: {rows:?}");
    let row = &rows[0];
    assert_eq!(row["command"], "strat.test");
    assert_eq!(row["ok"], false);
    assert!(row.get("data").is_none());
    assert_eq!(row["error"]["code"], "canceled");
    assert_eq!(row["error"]["category"], "canceled");
    assert_eq!(row["error"]["retryable"], true);
}

#[cfg(unix)]
mod platform {
    use super::*;

    pub fn runner(cli: u32) -> Option<libc::pid_t> {
        let ps = Command::new("ps")
            .args(["-A", "-ww", "-o", "pid=", "-o", "ppid=", "-o", "command="])
            .output()
            .unwrap();
        assert!(ps.status.success());
        String::from_utf8_lossy(&ps.stdout)
            .lines()
            .find_map(|line| {
                let mut fields = line.split_whitespace();
                let pid = fields.next()?.parse().ok()?;
                let parent = fields.next()?.parse::<u32>().ok()?;
                (parent == cli && line.contains("velod --run-strategy-tests --jsonl"))
                    .then_some(pid)
            })
    }

    pub fn signal(cli: u32, runner: Option<&libc::pid_t>, double: bool) {
        let group = cli as libc::pid_t;
        // SAFETY: only signal the private foreground group created above.
        unsafe {
            assert_eq!(libc::getpgid(group), group);
            if let Some(&pid) = runner {
                assert_eq!(libc::getpgid(pid), pid);
            }
            assert_eq!(libc::kill(-group, libc::SIGINT), 0);
            if double {
                assert_eq!(libc::kill(-group, libc::SIGINT), 0);
            }
        }
    }

    pub fn assert_reaped(pid: libc::pid_t) {
        // Signal 0 also detects zombies still waiting for their parent.
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    };
    use windows_sys::Win32::{
        Foundation::{INVALID_HANDLE_VALUE, WAIT_OBJECT_0},
        System::{
            Console::{
                CTRL_C_EVENT, GenerateConsoleCtrlEvent, GetConsoleProcessList,
                SetConsoleCtrlHandler,
            },
            Diagnostics::ToolHelp::{
                CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
                TH32CS_SNAPPROCESS,
            },
            Threading::{CREATE_NO_WINDOW, OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject},
        },
    };

    unsafe extern "system" fn ignore_in_driver(event: u32) -> i32 {
        i32::from(event == CTRL_C_EVENT)
    }

    pub fn private_driver() -> bool {
        const DRIVER: &str = "VELO_TEST_STRAT_CTRL_C_DRIVER";
        if std::env::var_os(DRIVER).is_none() {
            let result = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "cancel::real_interrupt_reaps_strategy_runner",
                    "--nocapture",
                ])
                .env(DRIVER, "1")
                .creation_flags(CREATE_NO_WINDOW)
                .output()
                .unwrap();
            assert!(result.status.success(), "{result:?}");
            assert!(
                String::from_utf8_lossy(&result.stdout).contains("1 passed"),
                "{result:?}"
            );
            return false;
        }
        // SAFETY: only install the handler in the isolated driver process.
        unsafe {
            assert_ne!(SetConsoleCtrlHandler(None, 0), 0);
            assert_ne!(SetConsoleCtrlHandler(Some(ignore_in_driver), 1), 0);
        }
        true
    }

    pub struct Runner(u32, OwnedHandle);

    pub fn runner(cli: u32) -> Option<Runner> {
        // SAFETY: size the process entry before enumeration and own both handles.
        unsafe {
            let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
            assert_ne!(snapshot, INVALID_HANDLE_VALUE);
            let snapshot = OwnedHandle::from_raw_handle(snapshot);
            let mut entry = PROCESSENTRY32W {
                dwSize: size_of::<PROCESSENTRY32W>() as u32,
                ..Default::default()
            };
            let mut found = Process32FirstW(snapshot.as_raw_handle(), &mut entry);
            while found != 0 {
                if entry.th32ParentProcessID == cli {
                    let len = entry.szExeFile.iter().position(|&c| c == 0).unwrap();
                    assert_eq!(
                        String::from_utf16_lossy(&entry.szExeFile[..len]),
                        "velod.exe"
                    );
                    let handle = OpenProcess(PROCESS_SYNCHRONIZE, 0, entry.th32ProcessID);
                    assert!(!handle.is_null());
                    return Some(Runner(
                        entry.th32ProcessID,
                        OwnedHandle::from_raw_handle(handle),
                    ));
                }
                found = Process32NextW(snapshot.as_raw_handle(), &mut entry);
            }
        }
        None
    }

    pub fn signal(cli: u32, runner: Option<&Runner>, double: bool) {
        let mut pids = [0; 3];
        // SAFETY: never broadcast outside the driver, its CLI and the CLI's
        // verified velod child. A larger list also fails the count check.
        unsafe {
            let count = GetConsoleProcessList(pids.as_mut_ptr(), 3);
            assert_eq!(count, 2 + u32::from(runner.is_some()), "{pids:?}");
            assert!(pids.contains(&std::process::id()) && pids.contains(&cli));
            assert!(runner.is_none_or(|r| pids.contains(&r.0)));
            assert_ne!(GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0), 0);
            if double {
                assert_ne!(GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0), 0);
            }
        }
    }

    pub fn assert_reaped(runner: Runner) {
        assert_eq!(
            unsafe { WaitForSingleObject(runner.1.as_raw_handle(), 0) },
            WAIT_OBJECT_0
        );
    }
}
