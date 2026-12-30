use super::{Fixture, decode};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    process::{Child, Command, Output, Stdio},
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

struct CliGuard(Child);

impl Drop for CliGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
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
    command
        .env_remove("VELO_DAEMON_BIN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut guard = CliGuard(command.spawn().unwrap());
    let cli = &mut guard.0;
    let stdin = cli.stdin.as_mut().unwrap();
    if mode == "session" {
        writeln!(stdin, "{}", job.join(" ")).unwrap();
    }
    if mode == "idle" {
        // A comment larger than the pipe buffer makes the writer wait for
        // the CLI to start reading after installing its signal handler.
        writeln!(stdin, "#{}", " ".repeat(256 * 1024)).unwrap();
    }
    let runner = platform::wait_ready(cli, mode);
    let mut stdout = BufReader::new(cli.stdout.take().unwrap());
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut line = Vec::new();
        stdout.read_until(b'\n', &mut line).unwrap();
        let _ = tx.send((line, stdout));
    });
    assert!(
        cli.try_wait().unwrap().is_none(),
        "{mode}: CLI exited early"
    );
    platform::signal(cli.id(), runner.as_ref(), mode == "double");
    let (line, mut stdout) = rx
        .recv_timeout(Duration::from_secs(3))
        .unwrap_or_else(|_| panic!("{mode}: no response before the strategy timeout"));
    // Check at the first response, before closing stdin or waiting for velo.
    if let Some(runner) = runner {
        platform::assert_reaped(runner);
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(status) = cli.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "{mode}: CLI did not exit with stdin still open"
        );
        thread::sleep(Duration::from_millis(10));
    };
    let mut stderr = Vec::new();
    cli.stderr.take().unwrap().read_to_end(&mut stderr).unwrap();
    assert!(
        stdout.fill_buf().unwrap().is_empty(),
        "{mode}: extra output"
    );
    let rows = decode(
        Output {
            status,
            stdout: line,
            stderr,
        },
        130,
    );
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

    pub fn wait_ready(cli: &mut Child, mode: &str) -> Option<libc::pid_t> {
        if mode == "idle" {
            return None;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(
                cli.try_wait().unwrap().is_none(),
                "{mode}: CLI exited early"
            );
            if let Some(pid) = runner(cli.id()) {
                return Some(pid);
            }
            assert!(Instant::now() < deadline, "{mode}: runner never started");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn runner(cli: u32) -> Option<libc::pid_t> {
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
        Foundation::{
            ERROR_NO_MORE_FILES, FILETIME, GetLastError, INVALID_HANDLE_VALUE, WAIT_OBJECT_0,
            WAIT_TIMEOUT,
        },
        System::{
            Console::{
                CTRL_C_EVENT, GenerateConsoleCtrlEvent, GetConsoleProcessList,
                SetConsoleCtrlHandler,
            },
            Diagnostics::ToolHelp::{
                CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
                TH32CS_SNAPPROCESS,
            },
            Threading::{
                CREATE_NO_WINDOW, GetProcessTimes, INFINITE, OpenProcess,
                PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE, PROCESS_TERMINATE,
                TerminateProcess, WaitForSingleObject,
            },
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

    pub struct Runner {
        pid: u32,
        handle: OwnedHandle,
    }

    impl Runner {
        fn from_entry(entry: &PROCESSENTRY32W, cli_created: u64) -> Option<Self> {
            let len = entry.szExeFile.iter().position(|&c| c == 0)?;
            let name = String::from_utf16_lossy(&entry.szExeFile[..len]);
            if !name.eq_ignore_ascii_case("velod.exe") {
                return None;
            }
            let pid = entry.th32ProcessID;
            let access =
                PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_TERMINATE;
            // SAFETY: take ownership only of a valid handle. The process may
            // have exited between the snapshot and OpenProcess.
            let handle = unsafe { OpenProcess(access, 0, pid) };
            if handle.is_null() {
                return None;
            }
            let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
            // A stale parent PID can match an older process. Never arm the
            // cleanup guard for it, even if its executable name matches.
            if created(&handle) < cli_created {
                return None;
            }
            let runner = Self { pid, handle };
            runner.alive().then_some(runner)
        }

        fn alive(&self) -> bool {
            // SAFETY: the process handle stays open throughout the poll.
            unsafe { WaitForSingleObject(self.handle.as_raw_handle(), 0) == WAIT_TIMEOUT }
        }
    }

    impl Drop for Runner {
        fn drop(&mut self) {
            // SAFETY: terminate only the verified child, never reopen a PID on unwind.
            let handle = self.handle.as_raw_handle();
            unsafe {
                if self.alive() && TerminateProcess(handle, 1) != 0 {
                    WaitForSingleObject(handle, INFINITE);
                }
            }
        }
    }

    fn created(process: &impl AsRawHandle) -> u64 {
        let [mut creation, mut exit, mut kernel, mut user] = [FILETIME::default(); 4];
        // SAFETY: the borrowed process handle and all four output buffers are valid.
        unsafe {
            assert_ne!(
                GetProcessTimes(
                    process.as_raw_handle(),
                    &mut creation,
                    &mut exit,
                    &mut kernel,
                    &mut user
                ),
                0
            );
        }
        (u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime)
    }

    fn runner(cli: u32, cli_created: u64) -> Option<Runner> {
        let mut child = None;
        // SAFETY: size the process entry before enumeration and own the snapshot.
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
                if entry.th32ParentProcessID == cli
                    && let Some(runner) = Runner::from_entry(&entry, cli_created)
                {
                    assert!(child.is_none(), "multiple live velod children of {cli}");
                    child = Some(runner);
                }
                found = Process32NextW(snapshot.as_raw_handle(), &mut entry);
            }
            assert_eq!(GetLastError(), ERROR_NO_MORE_FILES);
        }
        child
    }

    fn console_pids() -> Vec<u32> {
        let mut pids = [0u32; 16];
        // SAFETY: the supplied capacity matches the writable array.
        let count = unsafe { GetConsoleProcessList(pids.as_mut_ptr(), pids.len() as u32) } as usize;
        assert!(
            (1..=pids.len()).contains(&count),
            "console count {count}: {pids:?}"
        );
        pids[..count].to_vec()
    }

    fn ready(pids: &[u32], cli: u32, runner: Option<&Runner>) -> bool {
        pids.len() == 2 + usize::from(runner.is_some())
            && pids.contains(&std::process::id())
            && pids.contains(&cli)
            && runner.is_none_or(|r| pids.contains(&r.pid) && r.alive())
    }

    pub fn wait_ready(cli: &mut Child, mode: &str) -> Option<Runner> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let cli_created = created(cli);
        let mut child = None;
        loop {
            assert!(
                cli.try_wait().unwrap().is_none(),
                "{mode}: CLI exited early"
            );
            if mode != "idle" && child.is_none() {
                child = runner(cli.id(), cli_created);
            }
            // Toolhelp can see a process before it attaches to this console.
            let pids = console_pids();
            if (mode == "idle" || child.is_some()) && ready(&pids, cli.id(), child.as_ref()) {
                return child;
            }
            assert!(
                Instant::now() < deadline,
                "{mode}: console not ready, CLI {}, runner {:?}, members {pids:?}",
                cli.id(),
                child.as_ref().map(|r| r.pid)
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn signal(cli: u32, runner: Option<&Runner>, double: bool) {
        let pids = console_pids();
        assert!(
            ready(&pids, cli, runner),
            "private console changed: {pids:?}"
        );
        // SAFETY: rechecked the exact private console membership and live child.
        unsafe {
            assert_ne!(GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0), 0);
            if double {
                assert_ne!(GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0), 0);
            }
        }
    }

    pub fn assert_reaped(runner: Runner) {
        assert_eq!(
            unsafe { WaitForSingleObject(runner.handle.as_raw_handle(), 0) },
            WAIT_OBJECT_0
        );
    }

    #[test]
    fn stale_snapshot_entries_and_incomplete_consoles_are_rejected() {
        // Exercise the filters and cleanup without broadcasting a signal.
        let binary = std::path::Path::new(env!("CARGO_BIN_EXE_velo")).with_file_name("velod.exe");
        let mut guard = CliGuard(
            Command::new(binary)
                .args(["--run-strategy-tests", "--jsonl"])
                .stdin(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let pid = guard.0.id();
        let time = created(&guard.0);
        let entry = |name: &str| {
            let mut entry = PROCESSENTRY32W {
                th32ProcessID: pid,
                ..Default::default()
            };
            for (dst, src) in entry.szExeFile.iter_mut().zip(name.encode_utf16()) {
                *dst = src;
            }
            entry
        };
        assert!(Runner::from_entry(&entry("vctip.exe"), time).is_none());
        let velod = entry("VELOD.EXE");
        assert!(Runner::from_entry(&velod, time + 1).is_none());
        let child = Runner::from_entry(&velod, time).unwrap();
        let driver = std::process::id();
        let cli = u32::MAX; // synthetic CLI in the membership samples below
        assert!(ready(&[driver, cli], cli, None));
        assert!(!ready(&[driver, cli, pid], cli, None));
        assert!(!ready(&[driver, cli], cli, Some(&child)));
        assert!(!ready(&[driver, cli, 0], cli, Some(&child)));
        assert!(!ready(&[driver, cli, pid, 0], cli, Some(&child)));
        assert!(ready(&[pid, cli, driver], cli, Some(&child)));
        drop(child);
        assert!(guard.0.try_wait().unwrap().is_some());
        assert!(Runner::from_entry(&velod, time).is_none());
    }
}
