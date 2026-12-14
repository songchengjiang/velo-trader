//! Stage 10 Unified Headless CLI Acceptance Suite (`step_10`):
//! End-to-end multi-process acceptance invoking the real compiled `velo`, `velod`, and
//! `velo-runner` binaries from the same build in isolated temporary workspaces.
//!
//! Scenarios:
//! 1. CLI Surface Hygiene, Binary Isolation, Mainnet RO Default & Diagnostics
//! 2. Paper Trading Day (Multi-CLI Process Lifecycle, Restart, Manual & Smart Orders)
//! 3. Quant Research & Live Strategy Workflow (`bt run`, `bt opt` grid, failure exit propagation, `replay`, `strat start/set/cmd/handover`)
//! 4. SQLite `v2 -> v3` Auto-Migration, Pre-Migration Backup, Restart Recovery, Read-Only Default Live & `connect`/`disconnect` Hot-Swap
//! 5. Emergency `nuke --all`, Protected External Order & Position, Abrupt Crash-Restart Latch & Backup Restore Reconciliation + Epoch Guard
//! 6. Owned Daemon & `velo-runner` Process-Tree Teardown When IPC Shutdown Is Unavailable

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use futures_util::{SinkExt, StreamExt};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId},
    orders::{LimitOrder, Order, OrderAny},
    types::{Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use rusqlite::{Connection, params};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{data_dir::intent_db_path_in, protocol::Environment};
use velo_storage::{
    CURRENT_FORMAT_VERSION, VeloIntentDatabase, intent_db::deterministic_cloid_hex,
};

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_ACCOUNT_ADDR: &str = "0x0000000000000000000000000000000000000001";

static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

fn next_namespace(prefix: &str) -> String {
    format!(
        "step10-{prefix}-{}-{}",
        std::process::id(),
        NEXT_NS.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(windows)]
fn apply_no_window(cmd: &mut Command) {
    use std::os::windows::process::CommandExt;
    cmd.creation_flags(CREATE_NO_WINDOW);
}

#[cfg(not(windows))]
fn apply_no_window(_: &mut Command) {}

fn velod_bin() -> PathBuf {
    let path = PathBuf::from(env!("CARGO_BIN_EXE_velod"));
    assert!(
        path.is_file(),
        "velod binary not found at {}; run `cargo build --locked --workspace --bins` first",
        path.display()
    );
    path
}

fn sibling_bin(name: &str) -> PathBuf {
    let file_name = format!("{name}{}", std::env::consts::EXE_SUFFIX);
    let path = velod_bin().with_file_name(&file_name);
    assert!(
        path.is_file(),
        "sibling binary `{file_name}` not found next to velod at {}; run `cargo build --locked --workspace --bins` first",
        path.display()
    );
    path
}

fn velo_bin() -> PathBuf {
    if let Some(path) = std::env::var_os("VELO_TEST_CLI") {
        let path = PathBuf::from(path);
        assert!(
            path.is_file(),
            "VELO_TEST_CLI points to missing binary: {}",
            path.display()
        );
        return path;
    }
    sibling_bin("velo")
}

fn velo_runner_bin() -> PathBuf {
    if let Some(path) = std::env::var_os("VELO_RUNNER") {
        let path = PathBuf::from(path);
        assert!(
            path.is_file(),
            "VELO_RUNNER points to missing binary: {}",
            path.display()
        );
        return path;
    }
    sibling_bin("velo-runner")
}

fn clear_ambient_velo_env(cmd: &mut Command) {
    for key in [
        "VELO_DATA_DIR",
        "VELO_IPC_NAMESPACE",
        "VELO_ALIASES_FILE",
        "VELO_PAPER_SIM",
        "VELO_PAPER_SIM_STATIC_QUOTES",
        "VELO_TESTNET_HTTP_URL",
        "VELO_TESTNET_WS_URL",
        "HYPERLIQUID_TESTNET_PK",
        "HYPERLIQUID_ACCOUNT_ADDRESS",
        "HYPERLIQUID_PK",
        "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS",
    ] {
        cmd.env_remove(key);
    }
}

/// Minimal platform-native owned-process & job-object helpers (zero extra crate dependencies).
#[cfg(windows)]
mod proc_guard {
    use std::{
        ffi::{OsString, c_void},
        fs,
        os::windows::ffi::OsStringExt,
        path::{Path, PathBuf},
        thread,
        time::{Duration, Instant},
    };

    type Handle = *mut c_void;
    type Bool = i32;

    const JOB_OBJECT_BASIC_PROCESS_ID_LIST_CLASS: u32 = 3;
    const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: u32 = 9;
    const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
    const PROCESS_TERMINATE: u32 = 0x0001;
    const PROCESS_SET_QUOTA: u32 = 0x0100;
    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const STILL_ACTIVE: u32 = 259;
    const WAIT_OBJECT_0: u32 = 0;
    const ERROR_MORE_DATA: i32 = 234;

    #[repr(C)]
    struct JobObjectBasicLimitInformation {
        per_process_user_time_limit: i64,
        per_job_user_time_limit: i64,
        limit_flags: u32,
        minimum_working_set_size: usize,
        maximum_working_set_size: usize,
        active_process_limit: u32,
        affinity: usize,
        priority_class: u32,
        scheduling_class: u32,
    }

    #[repr(C)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[repr(C)]
    struct JobObjectExtendedLimitInformation {
        basic_limit_information: JobObjectBasicLimitInformation,
        io_info: IoCounters,
        process_memory_limit: usize,
        job_memory_limit: usize,
        peak_process_memory_used: usize,
        peak_job_memory_used: usize,
    }

    #[repr(C)]
    struct JobObjectBasicProcessIdList {
        number_of_assigned_processes: u32,
        number_of_process_ids_in_list: u32,
        process_id_list: [usize; 1],
    }

    unsafe extern "system" {
        fn CreateJobObjectW(attributes: *const c_void, name: *const u16) -> Handle;
        fn SetInformationJobObject(
            job: Handle,
            info_class: u32,
            info: *const c_void,
            info_len: u32,
        ) -> Bool;
        fn QueryInformationJobObject(
            job: Handle,
            info_class: u32,
            info: *mut c_void,
            info_len: u32,
            return_len: *mut u32,
        ) -> Bool;
        fn AssignProcessToJobObject(job: Handle, process: Handle) -> Bool;
        fn TerminateJobObject(job: Handle, exit_code: u32) -> Bool;
        fn OpenProcess(desired_access: u32, inherit_handle: Bool, pid: u32) -> Handle;
        fn QueryFullProcessImageNameW(
            process: Handle,
            flags: u32,
            exe_name: *mut u16,
            size: *mut u32,
        ) -> Bool;
        fn TerminateProcess(process: Handle, exit_code: u32) -> Bool;
        fn GetExitCodeProcess(process: Handle, exit_code: *mut u32) -> Bool;
        fn WaitForSingleObject(handle: Handle, milliseconds: u32) -> u32;
        fn CloseHandle(handle: Handle) -> Bool;
    }

    fn normalize_win_path(path: &Path) -> String {
        let resolved = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let lowered = resolved.to_string_lossy().to_ascii_lowercase();
        lowered.strip_prefix(r"\\?\").unwrap_or(&lowered).to_owned()
    }

    fn query_image_path(handle: Handle) -> Option<PathBuf> {
        let mut buf = vec![0u16; 1024];
        let mut len = buf.len() as u32;
        // SAFETY: `buf` is writable for `len` UTF-16 code units and `handle` has query rights.
        let ok = unsafe { QueryFullProcessImageNameW(handle, 0, buf.as_mut_ptr(), &raw mut len) };
        if ok == 0 || len == 0 {
            return None;
        }
        Some(PathBuf::from(OsString::from_wide(&buf[..len as usize])))
    }

    fn is_handle_alive(handle: Handle) -> bool {
        if handle.is_null() {
            return false;
        }
        let mut exit_code: u32 = 0;
        // SAFETY: `handle` is a live process handle with `PROCESS_QUERY_LIMITED_INFORMATION`.
        let ok = unsafe { GetExitCodeProcess(handle, &raw mut exit_code) };
        ok != 0 && exit_code == STILL_ACTIVE
    }

    /// Pinned Win32 process handle for a single verified test-owned process instance.
    /// Holding the OS handle prevents PID reuse and guarantees all liveness checks and
    /// termination target ONLY that exact process instance.
    pub(super) struct OwnedProcHandle {
        pid: u32,
        handle: Handle,
    }

    // SAFETY: Windows kernel process handles are thread-safe OS handles.
    unsafe impl Send for OwnedProcHandle {}
    unsafe impl Sync for OwnedProcHandle {}

    impl OwnedProcHandle {
        pub(super) fn capture_verified(
            pid: u32,
            expected_bin: &Path,
            _expected_data_dir: &Path,
        ) -> Option<Self> {
            if pid == 0 || pid == std::process::id() {
                return None;
            }
            let access = SYNCHRONIZE
                | PROCESS_QUERY_LIMITED_INFORMATION
                | PROCESS_TERMINATE
                | PROCESS_SET_QUOTA;
            // SAFETY: opens process handle with minimal rights needed for identity, job, and wait/terminate.
            let handle = unsafe { OpenProcess(access, 0, pid) };
            if handle.is_null() {
                return None;
            }
            let verified = query_image_path(handle).is_some_and(|actual| {
                normalize_win_path(&actual) == normalize_win_path(expected_bin)
            });
            if !verified || !is_handle_alive(handle) {
                // SAFETY: handle is valid and unowned; close immediately on mismatch/exit.
                unsafe {
                    let _ = CloseHandle(handle);
                }
                return None;
            }
            Some(Self { pid, handle })
        }

        pub(super) fn pid(&self) -> u32 {
            self.pid
        }

        pub(super) fn is_alive(&self) -> bool {
            is_handle_alive(self.handle)
        }

        pub(super) fn wait_dead(&self, timeout: Duration) -> bool {
            if !self.is_alive() {
                return true;
            }
            let ms = timeout.as_millis().min(u32::MAX as u128) as u32;
            // SAFETY: `self.handle` has `SYNCHRONIZE` access.
            let rc = unsafe { WaitForSingleObject(self.handle, ms) };
            rc == WAIT_OBJECT_0 || !self.is_alive()
        }

        pub(super) fn terminate_and_wait(&self, timeout: Duration) -> bool {
            if !self.is_alive() {
                return true;
            }
            // SAFETY: terminates ONLY this verified, handle-pinned process instance.
            unsafe {
                let _ = TerminateProcess(self.handle, 1);
            }
            self.wait_dead(timeout)
        }
    }

    impl Drop for OwnedProcHandle {
        fn drop(&mut self) {
            if !self.handle.is_null() {
                // SAFETY: closes our owned process handle once retired/dropped.
                unsafe {
                    let _ = CloseHandle(self.handle);
                }
                self.handle = std::ptr::null_mut();
            }
        }
    }

    /// Anonymous per-`TestEnv` Windows Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
    pub(super) struct OwnedJob {
        handle: Handle,
    }

    // SAFETY: Windows kernel job handles are thread-safe OS handles.
    unsafe impl Send for OwnedJob {}
    unsafe impl Sync for OwnedJob {}

    impl OwnedJob {
        pub(super) fn new() -> Self {
            // SAFETY: null security attributes and null name create a private anonymous job object.
            let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
            if !handle.is_null() {
                let mut info: JobObjectExtendedLimitInformation = unsafe { std::mem::zeroed() };
                info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                // SAFETY: `info` matches `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` layout.
                unsafe {
                    SetInformationJobObject(
                        handle,
                        JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                        (&raw const info).cast(),
                        std::mem::size_of::<JobObjectExtendedLimitInformation>() as u32,
                    );
                }
            }
            Self { handle }
        }

        pub(super) fn assign_handle(&self, proc_handle: &OwnedProcHandle) -> bool {
            if self.handle.is_null() || proc_handle.handle.is_null() {
                return false;
            }
            // SAFETY: assigns our verified, handle-pinned process to this fresh anonymous job object.
            unsafe { AssignProcessToJobObject(self.handle, proc_handle.handle) != 0 }
        }

        pub(super) fn process_ids(&self) -> Vec<u32> {
            if self.handle.is_null() {
                return Vec::new();
            }
            let mut words = 64usize;
            loop {
                let mut buffer = vec![0usize; words];
                let byte_len = (buffer.len() * std::mem::size_of::<usize>()) as u32;
                let mut returned = 0u32;
                // SAFETY: `buffer` is `usize`-aligned and `byte_len` is its exact capacity in bytes.
                let ok = unsafe {
                    QueryInformationJobObject(
                        self.handle,
                        JOB_OBJECT_BASIC_PROCESS_ID_LIST_CLASS,
                        buffer.as_mut_ptr().cast(),
                        byte_len,
                        &raw mut returned,
                    )
                };
                if ok == 0 {
                    let err = std::io::Error::last_os_error();
                    if err.raw_os_error() == Some(ERROR_MORE_DATA) && words < 4096 {
                        words *= 2;
                        continue;
                    }
                    return Vec::new();
                }
                // SAFETY: `QueryInformationJobObject` succeeded and initialized the header + entries.
                let list = unsafe { &*buffer.as_ptr().cast::<JobObjectBasicProcessIdList>() };
                let count = list.number_of_process_ids_in_list as usize;
                let list_ptr = std::ptr::addr_of!(list.process_id_list) as *const usize;
                let header_words =
                    (list_ptr as usize - buffer.as_ptr() as usize) / std::mem::size_of::<usize>();
                let valid_count = count.min(buffer.len().saturating_sub(header_words));
                // SAFETY: `valid_count` entries fit within `buffer` starting at `process_id_list`.
                let pids = unsafe { std::slice::from_raw_parts(list_ptr, valid_count) };
                return pids
                    .iter()
                    .filter_map(|&pid| u32::try_from(pid).ok())
                    .filter(|&pid| pid != 0)
                    .collect();
            }
        }

        pub(super) fn child_pids_for(&self, parent: &OwnedProcHandle) -> Vec<u32> {
            self.process_ids()
                .into_iter()
                .filter(|&pid| pid != parent.pid())
                .collect()
        }

        pub(super) fn terminate(&self) {
            if !self.handle.is_null() {
                // SAFETY: terminates only processes explicitly assigned to this test's job object.
                unsafe {
                    let _ = TerminateJobObject(self.handle, 1);
                }
            }
        }

        pub(super) fn wait_until_empty(&self, timeout: Duration) -> bool {
            let deadline = Instant::now() + timeout;
            while !self.process_ids().is_empty() {
                if Instant::now() >= deadline {
                    return false;
                }
                thread::sleep(Duration::from_millis(40));
            }
            true
        }
    }

    impl Drop for OwnedJob {
        fn drop(&mut self) {
            if !self.handle.is_null() {
                // SAFETY: closes our owned job handle (`KILL_ON_JOB_CLOSE` reaps any stragglers).
                unsafe {
                    let _ = CloseHandle(self.handle);
                }
                self.handle = std::ptr::null_mut();
            }
        }
    }
}

#[cfg(unix)]
mod proc_guard {
    #[cfg(target_os = "linux")]
    use std::fs;
    use std::{
        path::Path,
        process::{Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    fn pid_is_alive_raw(pid: u32) -> bool {
        if pid == 0 {
            return false;
        }
        Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    }

    fn capture_start_time(pid: u32) -> Option<String> {
        #[cfg(target_os = "linux")]
        {
            let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
            let rparen = stat.rfind(')')?;
            let fields: Vec<&str> = stat[rparen + 1..].split_whitespace().collect();
            // Field 22 overall (`starttime`) is index 19 after `)` (field 3 is index 0).
            fields.get(19).map(|s| (*s).to_owned())
        }
        #[cfg(not(target_os = "linux"))]
        {
            let out = Command::new("ps")
                .args(["-p", &pid.to_string(), "-o", "lstart="])
                .stdin(Stdio::null())
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            let text = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            (!text.is_empty()).then_some(text)
        }
    }

    fn verify_owned_env(pid: u32, expected_data_dir: &str, expected_tmp_dir: &str) -> bool {
        let data_needle = format!("VELO_DATA_DIR={expected_data_dir}");
        let source_prefix = format!("VELO_STRATEGY_SOURCE={expected_tmp_dir}");
        #[cfg(target_os = "linux")]
        {
            if let Ok(raw) = fs::read(format!("/proc/{pid}/environ")) {
                return raw.split(|&b| b == 0).any(|entry| {
                    entry == data_needle.as_bytes() || entry.starts_with(source_prefix.as_bytes())
                });
            }
            false
        }
        #[cfg(not(target_os = "linux"))]
        {
            let Ok(out) = Command::new("ps")
                .args(["eww", "-p", &pid.to_string(), "-o", "command="])
                .stdin(Stdio::null())
                .output()
            else {
                return false;
            };
            if !out.status.success() {
                return false;
            }
            let text = String::from_utf8_lossy(&out.stdout);
            text.contains(&data_needle) || text.contains(&source_prefix)
        }
    }

    fn send_sigkill(pid: u32) {
        if pid == 0 {
            return;
        }
        let _ = Command::new("kill")
            .args(["-9", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    fn find_verified_child_pids(
        parent_pid: u32,
        expected_data_dir: &str,
        expected_tmp_dir: &str,
    ) -> Vec<u32> {
        let Ok(out) = Command::new("ps")
            .args(["-A", "-o", "pid=,ppid="])
            .stdin(Stdio::null())
            .output()
        else {
            return Vec::new();
        };
        if !out.status.success() {
            return Vec::new();
        }
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|line| {
                let mut parts = line.split_whitespace();
                let pid = parts.next()?.parse::<u32>().ok()?;
                let ppid = parts.next()?.parse::<u32>().ok()?;
                (ppid == parent_pid && verify_owned_env(pid, expected_data_dir, expected_tmp_dir))
                    .then_some(pid)
            })
            .collect()
    }

    /// Launch-identity-verified Unix process tracker requiring matching `start_time` AND
    /// immutable `VELO_DATA_DIR` / `VELO_STRATEGY_SOURCE` ownership before any signal is sent.
    pub(super) struct OwnedProcHandle {
        pid: u32,
        start_time: String,
        data_dir: String,
        tmp_dir: String,
    }

    impl OwnedProcHandle {
        pub(super) fn capture_verified(
            pid: u32,
            _expected_bin: &Path,
            expected_data_dir: &Path,
        ) -> Option<Self> {
            if pid == 0 || pid == std::process::id() || !pid_is_alive_raw(pid) {
                return None;
            }
            let data_dir = expected_data_dir.to_string_lossy().into_owned();
            let tmp_dir = expected_data_dir
                .parent()
                .map(|root| root.join("tmp"))
                .unwrap_or_else(|| expected_data_dir.to_path_buf())
                .to_string_lossy()
                .into_owned();
            if !verify_owned_env(pid, &data_dir, &tmp_dir) {
                return None;
            }
            let start_time = capture_start_time(pid)?;
            Some(Self {
                pid,
                start_time,
                data_dir,
                tmp_dir,
            })
        }

        fn verify_still_owned(&self) -> bool {
            capture_start_time(self.pid).as_deref() == Some(self.start_time.as_str())
                && verify_owned_env(self.pid, &self.data_dir, &self.tmp_dir)
        }

        pub(super) fn pid(&self) -> u32 {
            self.pid
        }

        pub(super) fn is_alive(&self) -> bool {
            pid_is_alive_raw(self.pid) && self.verify_still_owned()
        }

        pub(super) fn wait_dead(&self, timeout: Duration) -> bool {
            let deadline = Instant::now() + timeout;
            while self.is_alive() {
                if Instant::now() >= deadline {
                    return false;
                }
                thread::sleep(Duration::from_millis(40));
            }
            true
        }

        pub(super) fn terminate_and_wait(&self, timeout: Duration) -> bool {
            if !self.verify_still_owned() {
                // Fail safe: never signal an unverified or reused PID.
                return true;
            }
            let verified_children =
                find_verified_child_pids(self.pid, &self.data_dir, &self.tmp_dir);
            for child in verified_children {
                if verify_owned_env(child, &self.data_dir, &self.tmp_dir) {
                    send_sigkill(child);
                }
            }
            if self.verify_still_owned() {
                send_sigkill(self.pid);
            }
            self.wait_dead(timeout)
        }
    }

    pub(super) struct OwnedJob;

    impl OwnedJob {
        pub(super) fn new() -> Self {
            Self
        }
        pub(super) fn assign_handle(&self, _proc_handle: &OwnedProcHandle) -> bool {
            true
        }
        pub(super) fn process_ids(&self) -> Vec<u32> {
            Vec::new()
        }
        pub(super) fn child_pids_for(&self, parent: &OwnedProcHandle) -> Vec<u32> {
            find_verified_child_pids(parent.pid(), &parent.data_dir, &parent.tmp_dir)
        }
        pub(super) fn terminate(&self) {}
        pub(super) fn wait_until_empty(&self, _timeout: Duration) -> bool {
            true
        }
    }
}

fn run_command_bounded(cmd: &mut Command, timeout: Duration) -> Option<std::process::ExitStatus> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn extract_pid_from_cli_stdout(stdout: &str) -> Option<u32> {
    if let Some(val) = extract_kv(stdout, "PID")
        && let Ok(pid) = val.parse::<u32>()
    {
        return Some(pid);
    }
    if let Some(idx) = stdout.find("pid=") {
        let rest = &stdout[idx + 4..];
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if let Ok(pid) = digits.parse::<u32>() {
            return Some(pid);
        }
    }
    None
}

fn parse_cli_environment(args: &[&str]) -> Environment {
    let mut i = 0;
    while i < args.len() {
        let arg = args[i];
        let raw = if let Some(val) = arg.strip_prefix("--environment=") {
            Some(val)
        } else if let Some(val) = arg.strip_prefix("-e=") {
            Some(val)
        } else if matches!(arg, "--environment" | "-e") {
            i += 1;
            args.get(i).copied()
        } else {
            None
        };
        if let Some(val) = raw {
            return match val.to_ascii_lowercase().as_str() {
                "paper" => Environment::Paper,
                "replay" => Environment::Replay,
                "testnet" => Environment::Testnet,
                "mainnet" => Environment::Mainnet,
                _ => Environment::Paper,
            };
        }
        i += 1;
    }
    Environment::Paper
}

fn daemon_lifecycle_verb(args: &[&str]) -> Option<&'static str> {
    let first = *args.first()?;
    match first {
        "start" => Some("start"),
        "status" => Some("status"),
        "stop" => {
            let mut i = 1;
            while i < args.len() {
                let a = args[i];
                if matches!(a, "--environment" | "-e") {
                    i += 2;
                } else if a.starts_with("--environment=") || a.starts_with("-e=") {
                    i += 1;
                } else {
                    return None;
                }
            }
            Some("stop")
        }
        _ => None,
    }
}

/// Per-daemon tracked ownership record pairing a pinned process handle (Windows OS `HANDLE`
/// / Unix launch identity) with its own fresh per-daemon Windows Job Object so restarts nest
/// cleanly underneath each `velo start`'s `ChildJob` and automatically capture all child
/// `velo-runner` processes.
struct TrackedDaemon {
    handle: proc_guard::OwnedProcHandle,
    job: proc_guard::OwnedJob,
}

impl TrackedDaemon {
    fn capture(pid: u32, data_dir: &Path) -> Option<Self> {
        let handle = proc_guard::OwnedProcHandle::capture_verified(pid, &velod_bin(), data_dir)?;
        let job = proc_guard::OwnedJob::new();
        let _ = job.assign_handle(&handle);
        Some(Self { handle, job })
    }

    fn pid(&self) -> u32 {
        self.handle.pid()
    }

    fn is_alive(&self) -> bool {
        self.handle.is_alive() || !self.job.process_ids().is_empty()
    }

    fn child_pids(&self) -> Vec<u32> {
        self.job.child_pids_for(&self.handle)
    }

    fn wait_dead(&self, timeout: Duration) -> bool {
        self.handle.wait_dead(timeout) && self.job.wait_until_empty(timeout)
    }

    fn terminate_and_wait(&self, timeout: Duration) -> bool {
        self.job.terminate();
        let proc_dead = self.handle.terminate_and_wait(timeout);
        let job_empty = self.job.wait_until_empty(timeout);
        proc_dead && job_empty
    }
}

/// Isolated test environment owning a fresh `TempDir` (`data/`, `work/`, `tmp/`), per-daemon
/// Windows Job Objects + pinned process handles (or Unix launch-identity records), and bounded
/// RAII daemon + process-tree teardown.
struct TestEnv {
    data_dir: PathBuf,
    work_dir: PathBuf,
    tmp_dir: PathBuf,
    namespace: String,
    environments: Vec<Environment>,
    extra_env: Vec<(String, String)>,
    owned_daemons: Mutex<BTreeMap<&'static str, TrackedDaemon>>,
    root: Option<TempDir>,
}

impl TestEnv {
    fn new(prefix: &str, environments: &[Environment]) -> Self {
        // Eagerly assert all three matching binaries exist before spawning anything.
        let _ = velod_bin();
        let _ = velo_bin();
        let _ = velo_runner_bin();

        let root = TempDir::new().expect("create TempDir");
        let data_dir = root.path().join("data");
        let work_dir = root.path().join("work");
        let tmp_dir = root.path().join("tmp");
        fs::create_dir_all(&data_dir).expect("create temp data_dir");
        fs::create_dir_all(&work_dir).expect("create temp work_dir");
        fs::create_dir_all(&tmp_dir).expect("create temp tmp_dir");
        Self {
            data_dir,
            work_dir,
            tmp_dir,
            namespace: next_namespace(prefix),
            environments: environments.to_vec(),
            extra_env: Vec::new(),
            owned_daemons: Mutex::new(BTreeMap::new()),
            root: Some(root),
        }
    }

    fn root_path(&self) -> PathBuf {
        self.root
            .as_ref()
            .expect("TestEnv TempDir active")
            .path()
            .to_path_buf()
    }

    fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_env.push((key.into(), value.into()));
        self
    }

    fn track_owned_daemon(&self, env: Environment, pid: u32) -> bool {
        if pid == 0 {
            return false;
        }
        let env_key = env.as_str();
        {
            let daemons = self.owned_daemons.lock().unwrap();
            if let Some(existing) = daemons.get(env_key)
                && existing.pid() == pid
                && existing.handle.is_alive()
            {
                return true;
            }
        }
        let Some(tracked) = TrackedDaemon::capture(pid, &self.data_dir) else {
            return false;
        };
        self.owned_daemons.lock().unwrap().insert(env_key, tracked);
        true
    }

    fn retire_owned_daemon(&self, env: Environment) {
        let maybe_tracked = self.owned_daemons.lock().unwrap().remove(env.as_str());
        if let Some(tracked) = maybe_tracked {
            let _ = tracked.wait_dead(Duration::from_secs(2));
        }
    }

    fn tracked_daemon_count(&self) -> usize {
        self.owned_daemons.lock().unwrap().len()
    }

    fn tracked_daemon_pid(&self, env: Environment) -> Option<u32> {
        self.owned_daemons
            .lock()
            .unwrap()
            .get(env.as_str())
            .map(TrackedDaemon::pid)
    }

    fn child_pids_for_daemon(&self, env: Environment) -> Vec<u32> {
        self.owned_daemons
            .lock()
            .unwrap()
            .get(env.as_str())
            .map(TrackedDaemon::child_pids)
            .unwrap_or_default()
    }

    fn abrupt_kill_owned_daemon(&self, env: Environment) -> u32 {
        let tracked = self
            .owned_daemons
            .lock()
            .unwrap()
            .remove(env.as_str())
            .unwrap_or_else(|| panic!("expected tracked owned daemon handle for {env}"));
        let pid = tracked.pid();
        assert!(
            tracked.handle.is_alive(),
            "expected tracked owned daemon for {env} (pid {pid}) to be alive before abrupt kill"
        );
        assert!(
            tracked.terminate_and_wait(Duration::from_secs(5)),
            "abruptly killed owned daemon for {env} (pid {pid}) did not exit"
        );
        pid
    }

    fn velo_cmd(&self) -> Command {
        let mut cmd = Command::new(velo_bin());
        apply_no_window(&mut cmd);
        clear_ambient_velo_env(&mut cmd);
        cmd.current_dir(&self.work_dir)
            .env("VELO_DATA_DIR", &self.data_dir)
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("VELO_ALIASES_FILE", self.data_dir.join("aliases.json"))
            .env("VELO_RUNNER", velo_runner_bin())
            .env("TMPDIR", &self.tmp_dir)
            .env("TEMP", &self.tmp_dir)
            .env("TMP", &self.tmp_dir);
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        cmd
    }

    fn velod_cmd(&self) -> Command {
        let mut cmd = Command::new(velod_bin());
        apply_no_window(&mut cmd);
        clear_ambient_velo_env(&mut cmd);
        cmd.current_dir(&self.work_dir)
            .env("VELO_DATA_DIR", &self.data_dir)
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("VELO_RUNNER", velo_runner_bin())
            .env("TMPDIR", &self.tmp_dir)
            .env("TEMP", &self.tmp_dir)
            .env("TMP", &self.tmp_dir);
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        cmd
    }

    fn velo_runner_cmd(&self) -> Command {
        let mut cmd = Command::new(velo_runner_bin());
        apply_no_window(&mut cmd);
        clear_ambient_velo_env(&mut cmd);
        cmd.current_dir(&self.work_dir)
            .env("VELO_DATA_DIR", &self.data_dir)
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("TMPDIR", &self.tmp_dir)
            .env("TEMP", &self.tmp_dir)
            .env("TMP", &self.tmp_dir);
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        cmd
    }

    fn run_velo(&self, args: &[&str]) -> Output {
        let out = self
            .velo_cmd()
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("execute velo CLI");
        if out.status.success()
            && let Some(verb) = daemon_lifecycle_verb(args)
        {
            let target_env = parse_cli_environment(args);
            match verb {
                "start" | "status" => {
                    let stdout = String::from_utf8_lossy(&out.stdout);
                    if let Some(pid) = extract_pid_from_cli_stdout(&stdout) {
                        let _ = self.track_owned_daemon(target_env, pid);
                    }
                }
                "stop" => {
                    self.retire_owned_daemon(target_env);
                }
                _ => {}
            }
        }
        out
    }

    fn run_velo_ok(&self, args: &[&str]) -> String {
        let out = self.run_velo(args);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            out.status.success(),
            "expected `velo {:?}` to succeed, exited {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
            args,
            out.status.code()
        );
        stdout
    }

    fn run_velo_err(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let out = self.run_velo(args);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            !out.status.success(),
            "expected `velo {:?}` to fail, but succeeded!\nstdout:\n{stdout}\nstderr:\n{stderr}",
            args
        );
        (out.status.code(), stdout, stderr)
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let mut envs_to_stop: BTreeSet<&'static str> =
            self.environments.iter().map(|env| env.as_str()).collect();
        if let Ok(daemons) = self.owned_daemons.lock() {
            envs_to_stop.extend(daemons.keys().copied());
        }

        let mut any_stop_failed = false;
        for env_key in envs_to_stop {
            let mut cmd = self.velo_cmd();
            cmd.args(["stop", "--environment", env_key]);
            match run_command_bounded(&mut cmd, Duration::from_secs(5)) {
                Some(status) if status.success() => {
                    let still_alive = if let Ok(mut daemons) = self.owned_daemons.lock() {
                        if let Some(tracked) = daemons.remove(env_key) {
                            if tracked.wait_dead(Duration::from_secs(2)) {
                                false
                            } else {
                                daemons.insert(env_key, tracked);
                                true
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if still_alive {
                        any_stop_failed = true;
                    }
                }
                _ => {
                    any_stop_failed = true;
                }
            }
        }

        let remaining: Vec<TrackedDaemon> = self
            .owned_daemons
            .lock()
            .map(|mut map| std::mem::take(&mut *map).into_values().collect())
            .unwrap_or_default();

        let any_alive = remaining.iter().any(TrackedDaemon::is_alive);
        if any_stop_failed || any_alive {
            for tracked in &remaining {
                let _ = tracked.terminate_and_wait(Duration::from_secs(3));
            }
        }
        // Release all owned process and job handles before removing TempDir.
        drop(remaining);

        // Remove TempDir with bounded retry to absorb Windows async handle release after kill.
        if let Some(root) = self.root.take() {
            let root_path = root.path().to_path_buf();
            drop(root);
            let deadline = Instant::now() + Duration::from_secs(2);
            while root_path.exists() && Instant::now() < deadline {
                if fs::remove_dir_all(&root_path).is_ok() {
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

// ============================================================================
// Table Parsing Helpers (matching `apps/cli/src/output.rs` ASCII `|` tables)
// ============================================================================

fn parse_table_rows(output: &str) -> Vec<Vec<String>> {
    output
        .lines()
        .filter(|line| line.contains('|'))
        .map(|line| {
            line.split('|')
                .map(|cell| cell.trim().to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn has_kv_row(output: &str, key: &str, expected_val: &str) -> bool {
    parse_table_rows(output)
        .iter()
        .any(|cells| cells.len() == 2 && cells[0] == key && cells[1] == expected_val)
}

fn extract_kv(output: &str, key: &str) -> Option<String> {
    parse_table_rows(output)
        .into_iter()
        .find(|cells| cells.len() == 2 && cells[0] == key)
        .map(|mut cells| cells.swap_remove(1))
}

fn extract_column_for_matching_row(
    output: &str,
    match_col: usize,
    match_value: &str,
    target_col: usize,
) -> Option<String> {
    parse_table_rows(output)
        .into_iter()
        .find(|cells| cells.get(match_col).map(String::as_str) == Some(match_value))
        .and_then(|cells| cells.get(target_col).cloned())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn wait_until<T, F>(timeout: Duration, desc: &str, mut f: F) -> T
where
    F: FnMut() -> Option<T>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(val) = f() {
            return val;
        }
        assert!(Instant::now() < deadline, "timed out waiting for: {desc}");
        thread::sleep(Duration::from_millis(80));
    }
}

// ============================================================================
// Parquet & Strategy Fixture Builders
// ============================================================================

fn write_l2_parquet(path: &Path, rows: &[(i64, &str, &str)]) {
    let times: Vec<i64> = rows.iter().map(|(t, _, _)| *t).collect();
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        rows.len() * 2,
    )));
    for &(_, bid, ask) in rows {
        for px in [bid, ask] {
            let sides = levels.values();
            let level = sides.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(px);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("2.00000");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(1);
            level.append(true);
            sides.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(times)) as _),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn write_strategy(workdir: &Path, name: &str, source: &str) -> PathBuf {
    let dir = workdir.join("strategies");
    fs::create_dir_all(&dir).unwrap();
    fs::create_dir_all(workdir.join("indicators")).unwrap();
    let path = dir.join(format!("{name}.ts"));
    fs::write(&path, source).unwrap();
    path
}

// ============================================================================
// Loopback Mock Hyperliquid HTTP + WebSocket Server (Scenarios 4 & 5)
// ============================================================================

#[derive(Clone, Debug)]
struct MockOpenOrder {
    oid: u64,
    cloid: Option<String>,
    coin: String,
    side: String,
    limit_px: String,
    sz: String,
}

struct MockVenueState {
    next_oid: AtomicU64,
    next_tid: AtomicU64,
    open_orders: Mutex<Vec<MockOpenOrder>>,
    positions: Mutex<BTreeMap<String, Decimal>>,
    received_actions: Mutex<Vec<Value>>,
    fail_twap_history_times: AtomicU64,
    ws_connections: AtomicUsize,
    next_perp_meta_gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

impl MockVenueState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            next_oid: AtomicU64::new(92_000),
            next_tid: AtomicU64::new(600_000),
            open_orders: Mutex::new(Vec::new()),
            positions: Mutex::new(BTreeMap::new()),
            received_actions: Mutex::new(Vec::new()),
            fail_twap_history_times: AtomicU64::new(0),
            ws_connections: AtomicUsize::new(0),
            next_perp_meta_gate: Mutex::new(None),
        })
    }

    fn hold_next_perp_meta(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, wait_for_request) = oneshot::channel();
        let (release, wait_for_release) = oneshot::channel();
        *self.next_perp_meta_gate.lock().unwrap() = Some((reached, wait_for_release));
        (wait_for_request, release)
    }

    fn apply_fill(&self, coin: &str, side: &str, qty: Decimal) {
        let mut positions = self.positions.lock().unwrap();
        let entry = positions.entry(coin.to_owned()).or_insert(Decimal::ZERO);
        if side == "B" {
            *entry += qty;
        } else {
            *entry -= qty;
        }
        if entry.is_zero() {
            positions.remove(coin);
        }
    }

    fn coin_szi(&self, coin: &str) -> Decimal {
        self.positions
            .lock()
            .unwrap()
            .get(coin)
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    fn actions(&self) -> Vec<Value> {
        self.received_actions.lock().unwrap().clone()
    }
}

async fn spawn_mock_http_server(
    state: Arc<MockVenueState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&buf[..pos]);
                        for line in headers.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let end = header_end.unwrap_or(0);
                let body_bytes = &buf[end..buf.len().min(end + content_len)];
                let req_json: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
                let req_type = req_json.get("type").and_then(Value::as_str).unwrap_or("");
                if req_type == "allPerpMetas" {
                    let gate = state.next_perp_meta_gate.lock().unwrap().take();
                    if let Some((reached, release)) = gate {
                        let _ = reached.send(());
                        let _ = release.await;
                    }
                }
                let ts_now = now_ms();

                let resp_json = match req_type {
                    "allPerpMetas" => json!([{
                        "universe": [
                            { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                            { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                        ]
                    }]),
                    "meta" => json!({
                        "universe": [
                            { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                            { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                        ]
                    }),
                    "metaAndAssetCtxs" => json!([
                        {
                            "universe": [
                                { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                                { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                            ]
                        },
                        [
                            {
                                "funding": "0.0001",
                                "openInterest": "1000.0",
                                "prevDayPx": "50000.0",
                                "dayNtlVlm": "10000000.0",
                                "premium": "0.0001",
                                "oraclePx": "50000.0",
                                "markPx": "50000.0",
                                "midPx": "50000.0",
                                "impactPxs": ["49999.0", "50001.0"]
                            },
                            {
                                "funding": "0.0001",
                                "openInterest": "5000.0",
                                "prevDayPx": "3000.0",
                                "dayNtlVlm": "5000000.0",
                                "premium": "0.0001",
                                "oraclePx": "3000.0",
                                "markPx": "3000.0",
                                "midPx": "3000.0",
                                "impactPxs": ["2999.0", "3001.0"]
                            }
                        ]
                    ]),
                    "spotMeta" => json!({
                        "tokens": [
                            { "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }
                        ],
                        "universe": []
                    }),
                    "perpDexs" => json!([null]),
                    "clearinghouseState" => {
                        let positions_snapshot: Vec<(String, Decimal)> = state
                            .positions
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|(_, szi)| !szi.is_zero())
                            .map(|(c, q)| (c.clone(), *q))
                            .collect();
                        let asset_positions: Vec<Value> = positions_snapshot
                            .into_iter()
                            .map(|(coin, szi)| {
                                let (entry_px, liq_px, mult) = if coin == "ETH" {
                                    ("3000.0", "1500.0", Decimal::from(3_000))
                                } else {
                                    ("50000.0", "25000.0", Decimal::from(50_000))
                                };
                                let pos_val = (szi.abs() * mult).normalize().to_string();
                                json!({
                                    "type": "oneWay",
                                    "position": {
                                        "coin": coin,
                                        "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                        "entryPx": entry_px,
                                        "leverage": { "type": "cross", "value": 5 },
                                        "liquidationPx": liq_px,
                                        "marginUsed": "500.0",
                                        "maxLeverage": 50,
                                        "positionValue": pos_val,
                                        "returnOnEquity": "0.0",
                                        "szi": szi.normalize().to_string(),
                                        "unrealizedPnl": "0.0"
                                    }
                                })
                            })
                            .collect();
                        json!({
                            "assetPositions": asset_positions,
                            "crossMaintenanceMarginUsed": "0.0",
                            "crossMarginSummary": {
                                "accountValue": "100000.0",
                                "totalMarginUsed": "0.0",
                                "totalNtlPos": "0.0",
                                "totalRawUsd": "100000.0"
                            },
                            "marginSummary": {
                                "accountValue": "100000.0",
                                "totalMarginUsed": "0.0",
                                "totalNtlPos": "0.0",
                                "totalRawUsd": "100000.0"
                            },
                            "time": ts_now,
                            "withdrawable": "100000.0"
                        })
                    }
                    "frontendOpenOrders" | "openOrders" => {
                        let orders = state.open_orders.lock().unwrap();
                        let arr: Vec<Value> = orders
                            .iter()
                            .map(|o| {
                                json!({
                                    "coin": o.coin,
                                    "side": o.side,
                                    "limitPx": o.limit_px,
                                    "sz": o.sz,
                                    "oid": o.oid,
                                    "timestamp": ts_now,
                                    "origSz": o.sz,
                                    "cloid": o.cloid,
                                    "orderType": "Limit",
                                    "tif": "Gtc",
                                    "isTrigger": false,
                                    "isPositionTpsl": false,
                                    "reduceOnly": false,
                                    "triggerPx": "0.0",
                                    "triggerCondition": "N/A",
                                    "children": []
                                })
                            })
                            .collect();
                        Value::Array(arr)
                    }
                    "orderStatus" => json!({ "status": "unknownOid" }),
                    "spotClearinghouseState" => json!({ "balances": [] }),
                    "userAbstraction" => json!("disabled"),
                    "userFills" | "userFillsByTime" | "historicalOrders" | "userFunding" => {
                        json!([])
                    }
                    "twapHistory" => {
                        let should_fail = state
                            .fail_twap_history_times
                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                if v > 0 { Some(v - 1) } else { None }
                            })
                            .is_ok();
                        if should_fail {
                            json!({ "error": "simulated twapHistory outage" })
                        } else {
                            json!([])
                        }
                    }
                    "l2Book" => {
                        let coin = req_json
                            .get("coin")
                            .and_then(Value::as_str)
                            .unwrap_or("BTC");
                        let (bid, ask) = if coin == "ETH" {
                            ("2999.0", "3001.0")
                        } else {
                            ("49999.0", "50001.0")
                        };
                        json!({
                            "coin": coin,
                            "time": ts_now,
                            "levels": [
                                [{ "px": bid, "sz": "2.0", "n": 1 }],
                                [{ "px": ask, "sz": "2.0", "n": 1 }]
                            ]
                        })
                    }
                    "activeAssetData" => {
                        let coin = req_json
                            .get("coin")
                            .and_then(Value::as_str)
                            .unwrap_or("BTC");
                        let mark_px = if coin == "ETH" { "3000.0" } else { "50000.0" };
                        json!({
                            "user": TEST_ACCOUNT_ADDR,
                            "coin": coin,
                            "leverage": { "type": "cross", "value": 5 },
                            "maxTradeSzs": ["10.0", "10.0"],
                            "availableToTrade": ["100000.0", "100000.0"],
                            "markPx": mark_px
                        })
                    }
                    _ => json!({}),
                };

                let body = serde_json::to_vec(&resp_json).unwrap();
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&body).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (addr, handle)
}

async fn spawn_mock_ws_server(
    state: Arc<MockVenueState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                state.ws_connections.fetch_add(1, Ordering::Relaxed);
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else {
                        if let Message::Ping(p) = msg {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        continue;
                    };
                    let Ok(val) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    let method = val.get("method").and_then(Value::as_str).unwrap_or("");
                    match method {
                        "ping" => {
                            let _ = ws
                                .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                                .await;
                        }
                        "subscribe" => {
                            let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                            let ack = json!({
                                "channel": "subscriptionResponse",
                                "data": {
                                    "method": "subscribe",
                                    "subscription": sub
                                }
                            });
                            let _ = ws.send(Message::Text(ack.to_string().into())).await;

                            let sub_type = sub.get("type").and_then(Value::as_str).unwrap_or("");
                            let coin = sub.get("coin").and_then(Value::as_str).unwrap_or("BTC");
                            let (bid, ask) = if coin == "ETH" {
                                ("2999.0", "3001.0")
                            } else {
                                ("49999.0", "50001.0")
                            };
                            let ts_now = now_ms();
                            if sub_type == "bbo" {
                                let tick = json!({
                                    "channel": "bbo",
                                    "data": {
                                        "coin": coin,
                                        "time": ts_now,
                                        "bbo": [
                                            { "px": bid, "sz": "2.0", "n": 1 },
                                            { "px": ask, "sz": "2.0", "n": 1 }
                                        ]
                                    }
                                });
                                let _ = ws.send(Message::Text(tick.to_string().into())).await;
                            } else if sub_type == "l2Book" {
                                let book = json!({
                                    "channel": "l2Book",
                                    "data": {
                                        "coin": coin,
                                        "time": ts_now,
                                        "levels": [
                                            [{ "px": bid, "sz": "2.0", "n": 1 }],
                                            [{ "px": ask, "sz": "2.0", "n": 1 }]
                                        ]
                                    }
                                });
                                let _ = ws.send(Message::Text(book.to_string().into())).await;
                            }
                        }
                        "post" => {
                            let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                            let action = val
                                .pointer("/request/payload/action")
                                .cloned()
                                .unwrap_or(Value::Null);
                            state.received_actions.lock().unwrap().push(action.clone());
                            let action_type =
                                action.get("type").and_then(Value::as_str).unwrap_or("");
                            let ts_now = now_ms();
                            let mut ws_pushes: Vec<Value> = Vec::new();

                            let response_payload = match action_type {
                                "order" => {
                                    let orders = action
                                        .get("orders")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    let mut statuses = Vec::with_capacity(orders.len());
                                    let mut updates = Vec::with_capacity(orders.len());
                                    for o in &orders {
                                        let oid = state.next_oid.fetch_add(1, Ordering::Relaxed);
                                        let coin = match o.get("a").and_then(Value::as_u64) {
                                            Some(1) => "ETH",
                                            _ => "BTC",
                                        };
                                        let cloid = o
                                            .get("c")
                                            .and_then(Value::as_str)
                                            .map(ToOwned::to_owned);
                                        let side_str = if o
                                            .get("b")
                                            .and_then(Value::as_bool)
                                            .unwrap_or(true)
                                        {
                                            "B"
                                        } else {
                                            "A"
                                        };
                                        let limit_px = o
                                            .get("p")
                                            .and_then(Value::as_str)
                                            .unwrap_or("50000.0")
                                            .to_owned();
                                        let sz = o
                                            .get("s")
                                            .and_then(Value::as_str)
                                            .unwrap_or("0.01")
                                            .to_owned();
                                        let sz_dec =
                                            Decimal::from_str_exact(&sz).unwrap_or(Decimal::ZERO);
                                        let is_ioc =
                                            o.pointer("/t/limit/tif").and_then(Value::as_str)
                                                == Some("Ioc");

                                        if is_ioc {
                                            let tid =
                                                state.next_tid.fetch_add(1, Ordering::Relaxed);
                                            let start_pos =
                                                state.coin_szi(coin).normalize().to_string();
                                            state.apply_fill(coin, side_str, sz_dec);

                                            let mut filled = json!({
                                                "totalSz": sz,
                                                "avgPx": limit_px,
                                                "oid": oid,
                                            });
                                            if let Some(ref c) = cloid {
                                                filled["cloid"] = json!(c);
                                            }
                                            statuses.push(json!({ "filled": filled }));

                                            let mut order_obj = json!({
                                                "coin": coin,
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": "0.0",
                                                "oid": oid,
                                                "timestamp": ts_now,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": order_obj,
                                                "status": "filled",
                                                "statusTimestamp": ts_now
                                            }));

                                            let mut fill_obj = json!({
                                                "coin": coin,
                                                "px": limit_px,
                                                "sz": sz,
                                                "side": side_str,
                                                "time": ts_now,
                                                "startPosition": start_pos,
                                                "dir": if side_str == "B" { "Open Long" } else { "Close Long" },
                                                "closedPnl": "0.0",
                                                "hash": format!("0x{tid:016x}"),
                                                "oid": oid,
                                                "crossed": true,
                                                "fee": "0.0",
                                                "tid": tid,
                                                "feeToken": "USDC",
                                            });
                                            if let Some(ref c) = cloid {
                                                fill_obj["cloid"] = json!(c);
                                            }
                                            ws_pushes.push(json!({
                                                "channel": "userEvents",
                                                "data": { "fills": [fill_obj] }
                                            }));
                                        } else {
                                            state.open_orders.lock().unwrap().push(MockOpenOrder {
                                                oid,
                                                cloid: cloid.clone(),
                                                coin: coin.to_owned(),
                                                side: side_str.to_owned(),
                                                limit_px: limit_px.clone(),
                                                sz: sz.clone(),
                                            });
                                            let mut resting = json!({ "oid": oid });
                                            if let Some(ref c) = cloid {
                                                resting["cloid"] = json!(c);
                                            }
                                            statuses.push(json!({ "resting": resting }));

                                            let mut order_obj = json!({
                                                "coin": coin,
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": sz,
                                                "oid": oid,
                                                "timestamp": ts_now,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": order_obj,
                                                "status": "open",
                                                "statusTimestamp": ts_now
                                            }));
                                        }
                                    }
                                    if !updates.is_empty() {
                                        ws_pushes.push(json!({
                                            "channel": "orderUpdates",
                                            "data": updates
                                        }));
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "order",
                                            "data": { "statuses": statuses }
                                        }
                                    })
                                }
                                "cancel" | "cancelByCloid" => {
                                    let mut orders = state.open_orders.lock().unwrap();
                                    let mut statuses = Vec::new();
                                    let mut updates = Vec::new();
                                    for cancel in action["cancels"].as_array().unwrap() {
                                        let index = orders.iter().position(|order| {
                                            cancel["o"].as_u64() == Some(order.oid)
                                                || order.cloid.as_deref().is_some_and(|cloid| {
                                                    cancel["cloid"].as_str() == Some(cloid)
                                                })
                                        });
                                        let Some(index) = index else {
                                            statuses.push(json!({ "error": "order not found" }));
                                            continue;
                                        };
                                        let canceled = orders.remove(index);
                                        statuses.push(json!("success"));
                                        updates.push(json!({
                                            "order": {
                                                "coin": canceled.coin,
                                                "side": canceled.side,
                                                "limitPx": canceled.limit_px,
                                                "sz": canceled.sz,
                                                "oid": canceled.oid,
                                                "cloid": canceled.cloid,
                                                "origSz": canceled.sz,
                                                "timestamp": ts_now
                                            },
                                            "status": "canceled",
                                            "statusTimestamp": ts_now
                                        }));
                                    }
                                    if !updates.is_empty() {
                                        ws_pushes.push(json!({
                                            "channel": "orderUpdates",
                                            "data": updates
                                        }));
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "cancel",
                                            "data": { "statuses": statuses }
                                        }
                                    })
                                }
                                _ => json!({
                                    "status": "ok",
                                    "response": { "type": "default" }
                                }),
                            };

                            let post_resp = json!({
                                "channel": "post",
                                "data": {
                                    "id": req_id,
                                    "response": {
                                        "type": "action",
                                        "payload": response_payload
                                    }
                                }
                            });
                            let _ = ws.send(Message::Text(post_resp.to_string().into())).await;
                            for push in ws_pushes {
                                let _ = ws.send(Message::Text(push.to_string().into())).await;
                            }
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    (addr, handle)
}

fn seed_v2_intent_db(path: &Path, account_id: AccountId) -> (ClientOrderId, String) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE db_meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            owner_epoch INTEGER NOT NULL DEFAULT 1,
            restored_requires_reconcile INTEGER NOT NULL DEFAULT 0,
            last_backup_ms INTEGER,
            last_backup_path TEXT
         );
         INSERT INTO db_meta (id, owner_epoch, restored_requires_reconcile) VALUES (1, 1, 0);
         CREATE TABLE schema_migrations (
            version INTEGER PRIMARY KEY,
            checksum TEXT NOT NULL,
            applied_at_ms INTEGER NOT NULL
         );
         CREATE TABLE order_intents (
            account_id TEXT NOT NULL,
            client_order_id TEXT NOT NULL,
            cloid TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            side TEXT NOT NULL,
            qty TEXT NOT NULL,
            price TEXT,
            order_type TEXT NOT NULL,
            reduce_only INTEGER NOT NULL,
            client_id TEXT,
            order_json TEXT NOT NULL,
            PRIMARY KEY (account_id, client_order_id)
         );
         CREATE TABLE account_risk_settings (
            account_id TEXT PRIMARY KEY,
            max_order_notional TEXT,
            max_market_exposure TEXT,
            paused INTEGER NOT NULL DEFAULT 0
         );
         CREATE TABLE native_order_attempts (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            account_id TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            intent TEXT NOT NULL,
            venue_order_id TEXT,
            rejection TEXT,
            created_at_ms INTEGER NOT NULL
         );
         CREATE TABLE nuke_tasks (
            task_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            state TEXT NOT NULL,
            force_close_all INTEGER NOT NULL DEFAULT 0,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            report_json TEXT
         );
         INSERT INTO schema_migrations (version, checksum, applied_at_ms)
         VALUES (1, 'legacy-v1', 1700000000000), (2, 'legacy-v2', 1700000000001);",
    )
    .unwrap();

    let order = OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-STEP10"),
        StrategyId::from("STRAT-STEP10"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        ClientOrderId::from("VELO-STEP10-V2-SEED-1"),
        OrderSide::Buy,
        Quantity::from("0.0100"),
        Price::from("45000.0"),
        TimeInForce::Gtc,
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
    ));
    let cid = order.client_order_id();
    let cloid = deterministic_cloid_hex(cid);
    let order_json = serde_json::to_string(&order).unwrap();
    conn.execute(
        "INSERT INTO order_intents (
            account_id, client_order_id, cloid, instrument_id, side, qty, price,
            order_type, reduce_only, client_id, order_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            account_id.as_str(),
            cid.as_str(),
            cloid,
            "BTC-USD-PERP.HYPERLIQUID",
            "BUY",
            "0.0100",
            Some("45000.0"),
            "LIMIT",
            0i64,
            Some("HYPERLIQUID"),
            order_json,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO account_risk_settings (account_id, max_order_notional, max_market_exposure, paused)
         VALUES (?1, ?2, ?3, ?4)",
        params![account_id.as_str(), "50000", "100000", 0i64],
    )
    .unwrap();
    (cid, cloid)
}

/// Parses workspace `Cargo.lock` into `package_name -> set of direct dependency names`
/// and computes the transitive dependency closure for any root package without spawning cargo.
fn cargo_lock_transitive_deps(root_pkg: &str) -> BTreeSet<String> {
    let lock_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    let content = fs::read_to_string(&lock_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", lock_path.display()));

    let mut graph: HashMap<String, BTreeSet<String>> = HashMap::new();
    let mut current_name: Option<String> = None;
    let mut in_deps = false;

    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line == "[[package]]" {
            current_name = None;
            in_deps = false;
            continue;
        }
        if in_deps {
            if line == "]" {
                in_deps = false;
                continue;
            }
            if let Some(quoted) = line.strip_prefix('"')
                && let Some(end_quote) = quoted.find('"')
            {
                let dep_spec = &quoted[..end_quote];
                let dep_name = dep_spec.split_whitespace().next().unwrap_or("");
                if !dep_name.is_empty()
                    && let Some(ref pkg) = current_name
                {
                    graph
                        .entry(pkg.clone())
                        .or_default()
                        .insert(dep_name.to_owned());
                }
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("name = \"")
            && let Some(name) = rest.strip_suffix('"')
        {
            current_name = Some(name.to_owned());
            graph.entry(name.to_owned()).or_default();
        } else if line == "dependencies = [" {
            in_deps = true;
        }
    }

    assert!(
        graph.contains_key(root_pkg),
        "workspace Cargo.lock does not contain package `{root_pkg}`"
    );
    let mut visited = BTreeSet::new();
    let mut stack = vec![root_pkg.to_owned()];
    while let Some(pkg) = stack.pop() {
        if let Some(deps) = graph.get(&pkg) {
            for dep in deps {
                if visited.insert(dep.clone()) {
                    stack.push(dep.clone());
                }
            }
        }
    }
    visited
}

fn parse_help_commands_section(help: &str) -> (BTreeSet<String>, BTreeMap<String, String>) {
    let mut cmds = BTreeSet::new();
    let mut descriptions = BTreeMap::new();
    let mut in_commands = false;
    for line in help.lines() {
        if line.trim() == "Commands:" {
            in_commands = true;
            continue;
        }
        if in_commands {
            if line.trim().is_empty() {
                if !cmds.is_empty() {
                    break;
                }
                continue;
            }
            if !line.starts_with("  ") {
                break;
            }
            let trimmed = line.trim();
            let mut parts = trimmed.splitn(2, char::is_whitespace);
            if let Some(name) = parts.next().filter(|s| !s.is_empty()) {
                cmds.insert(name.to_owned());
                descriptions.insert(
                    name.to_owned(),
                    parts.next().unwrap_or("").trim().to_owned(),
                );
            }
        }
    }
    (cmds, descriptions)
}

// ============================================================================
// Scenario 1 — CLI Surface Hygiene, Binary Isolation, Mainnet RO & Diagnostics
// ============================================================================

#[test]
fn scenario_1_cli_surface_hygiene_binary_isolation_and_diagnostics() {
    let env = TestEnv::new("s1", &[Environment::Paper]);

    // 0. All three matching workspace binaries report `--version` cleanly with identical build version.
    let parse_version = |label: &str, out: Output| -> String {
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        assert!(
            out.status.success(),
            "`{label} --version` failed ({:?})\nstdout: {stdout}\nstderr: {stderr}",
            out.status.code()
        );
        let ver = stdout.split_whitespace().nth(1).unwrap_or("").to_owned();
        assert!(
            !ver.is_empty(),
            "`{label} --version` produced unexpected output: {stdout:?}"
        );
        ver
    };
    let velo_ver = parse_version("velo", env.run_velo(&["--version"]));
    let velod_ver = parse_version(
        "velod",
        env.velod_cmd()
            .arg("--version")
            .stdin(Stdio::null())
            .output()
            .expect("run velod --version"),
    );
    let runner_ver = parse_version(
        "velo-runner",
        env.velo_runner_cmd()
            .arg("--version")
            .stdin(Stdio::null())
            .output()
            .expect("run velo-runner --version"),
    );
    assert_eq!(
        velo_ver, velod_ver,
        "velo ({velo_ver}) and velod ({velod_ver}) versions must match"
    );
    assert_eq!(
        velod_ver, runner_ver,
        "velod ({velod_ver}) and velo-runner ({runner_ver}) versions must match"
    );

    // 1. Parse the exact `Commands:` section of `velo --help`: MUST equal
    //    `{"start", "stop", "status", "backtest", "help"}` with `bt` alias documented
    //    and ZERO unexpected top-level commands (`opt`, `db`, `connect`).
    let help = env.run_velo_ok(&["--help"]);
    let (help_commands, help_descriptions) = parse_help_commands_section(&help);
    let expected_commands: BTreeSet<String> = ["start", "stop", "status", "backtest", "help"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        help_commands, expected_commands,
        "velo --help Commands: section must strictly match {expected_commands:?}:\n{help}"
    );
    assert!(
        help_descriptions
            .get("backtest")
            .is_some_and(|d| d.contains("bt")),
        "velo --help `backtest` entry must document `bt` alias:\n{help}"
    );
    for forbidden in ["opt", "db", "connect"] {
        assert!(
            !help_commands.contains(forbidden),
            "velo --help must NOT expose `{forbidden}` as a top-level command:\n{help}"
        );
    }

    // 1b. Dependency boundary isolation directly verified from workspace `Cargo.lock`.
    let cli_deps = cargo_lock_transitive_deps("velo-cli");
    assert!(
        !cli_deps.contains("v8")
            && !cli_deps.contains("velo-engine-core")
            && !cli_deps.contains("velo-storage"),
        "velo-cli must have zero transitive v8, velo-engine-core, or velo-storage deps"
    );
    let velod_deps = cargo_lock_transitive_deps("velod");
    assert!(
        !velod_deps.contains("v8") && !velod_deps.contains("velo-ts-runtime"),
        "velod must have zero transitive v8 or velo-ts-runtime deps"
    );
    let engine_core_deps = cargo_lock_transitive_deps("velo-engine-core");
    assert!(
        !engine_core_deps.contains("rusqlite")
            && !engine_core_deps.contains("nautilus-live")
            && !engine_core_deps.contains("nautilus-network")
            && !engine_core_deps.contains("nautilus-hyperliquid")
            && !engine_core_deps.contains("velo-storage"),
        "velo-engine-core must have zero rusqlite, nautilus-live/network/hyperliquid, or velo-storage deps"
    );
    let runner_deps = cargo_lock_transitive_deps("velo-runner");
    assert!(
        runner_deps.contains("velo-ts-runtime")
            && runner_deps.contains("v8")
            && runner_deps.contains("velo-engine-core")
            && !runner_deps.contains("rusqlite")
            && !runner_deps.contains("velo-storage")
            && !runner_deps.contains("velo-venues"),
        "velo-runner must carry velo-ts-runtime, v8, and velo-engine-core with zero rusqlite, velo-storage, or velo-venues deps"
    );

    // 1c. Order param constants, backtest default chunk size, and market-order limit-price
    //     derivation parity between `velo-engine-core`, `velo-replay`, and `velo-venues`.
    assert_eq!(
        velo_engine_core::backtest_host::BACKTEST_CHUNK_FRAMES,
        2_048
    );
    assert_eq!(
        velo_engine_core::backtest_host::BACKTEST_CHUNK_FRAMES,
        velo_replay::DEFAULT_CHUNK_FRAMES
    );
    assert_eq!(
        velo_engine_core::params::DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
        velo_venues::DEFAULT_MARKET_ORDER_SLIPPAGE_BPS
    );
    assert_eq!(
        velo_engine_core::params::PARAMS_CLOSE_POSITION,
        velo_venues::PARAMS_CLOSE_POSITION
    );
    assert_eq!(
        velo_engine_core::params::PARAMS_GROUPING,
        velo_venues::PARAMS_GROUPING
    );
    assert_eq!(
        velo_engine_core::params::PARAMS_ORDER_SLIPPAGE_BPS,
        velo_venues::PARAMS_ORDER_SLIPPAGE_BPS
    );
    assert_eq!(
        velo_engine_core::params::PARAMS_ORDER_LIMIT_PRICE_CAP,
        velo_venues::PARAMS_ORDER_LIMIT_PRICE_CAP
    );
    assert_eq!(
        velo_engine_core::params::PARAMS_TRAILING_RETRACEMENT_PCT,
        velo_venues::PARAMS_TRAILING_RETRACEMENT_PCT
    );
    assert_eq!(
        velo_engine_core::params::PARAMS_TRAILING_RETRACEMENT_PX,
        velo_venues::PARAMS_TRAILING_RETRACEMENT_PX
    );
    for &(ref_px, is_buy, decimals, bps) in &[
        ("50000", true, 1u8, 50u32),
        ("50000", false, 1u8, 50u32),
        ("123.456", true, 3u8, 15u32),
        ("0.001234", true, 6u8, 100u32),
        ("99999.9", true, 2u8, 10_000u32),
    ] {
        let px = Decimal::from_str_exact(ref_px).unwrap();
        assert_eq!(
            velo_engine_core::params::derive_market_order_limit_price(px, is_buy, decimals, bps),
            velo_venues::derive_market_order_limit_price(px, is_buy, decimals, bps),
            "derive_market_order_limit_price mismatch for ({ref_px}, {is_buy}, {decimals}, {bps})"
        );
    }

    // 2. Removed `--execute` fails closed on `velo start --execute` (testnet & mainnet)
    //    and `velod --execute` with clear guidance pointing to `velo start --connect`.
    for target_env in ["testnet", "mainnet"] {
        let (_, _, velo_exec_err) =
            env.run_velo_err(&["start", "--environment", target_env, "--execute"]);
        assert!(
            velo_exec_err.contains(&format!("velo start --environment {target_env} --connect")),
            "velo start --environment {target_env} --execute must point to `--connect`, got:\n{velo_exec_err}"
        );
    }

    let velod_exec = env
        .velod_cmd()
        .args(["--environment", "testnet", "--execute"])
        .stdin(Stdio::null())
        .output()
        .expect("run velod --execute");
    assert!(
        !velod_exec.status.success(),
        "velod --execute must exit non-zero"
    );
    let velod_exec_err = String::from_utf8_lossy(&velod_exec.stderr);
    assert!(
        velod_exec_err.contains("velo start --environment testnet --connect"),
        "velod --execute must point to `--connect`, got:\n{velod_exec_err}"
    );

    // 2b. Mainnet read-only default verified safely offline (zero external network traffic).
    {
        let mainnet_env = TestEnv::new("s1-mainnet-ro", &[Environment::Mainnet]);
        let m_start =
            mainnet_env.run_velo_ok(&["start", "--environment", "mainnet", "--offline", "-d"]);
        assert!(
            m_start.contains("started velod (mainnet)") && m_start.contains("mode=read-only"),
            "mainnet must start read-only by default:\n{m_start}"
        );
        let m_status = mainnet_env.run_velo_ok(&["status", "--environment", "mainnet"]);
        assert!(
            has_kv_row(&m_status, "Environment", "mainnet")
                && has_kv_row(&m_status, "Status", "running")
                && has_kv_row(&m_status, "Execution", "read-only")
                && has_kv_row(&m_status, "Offline", "true"),
            "mainnet status must report read-only offline:\n{m_status}"
        );
        let (_, _, conn_err) =
            mainnet_env.run_velo_err(&["start", "--environment", "mainnet", "--connect", "-d"]);
        assert!(
            conn_err.contains("--offline") && conn_err.contains("incompatible settings"),
            "`--connect` must fail closed when the mainnet service is offline:\n{conn_err}"
        );
        for blocked in [
            "query orders for BTC",
            "query algos for BTC",
            "query balance",
        ] {
            let (_, _, err) = mainnet_env.run_velo_err(&["--environment", "mainnet", blocked]);
            assert!(
                err.contains("account_not_configured"),
                "mainnet read-only/offline `{blocked}` must fail closed with account_not_configured, got:\n{err}"
            );
        }
        for blocked in ["leverage 5", "margin isolated"] {
            let (_, _, err) = mainnet_env.run_velo_err(&[
                "--environment",
                "mainnet",
                "--instrument",
                "BTC",
                blocked,
            ]);
            assert!(
                err.contains("account_not_configured"),
                "mainnet read-only/offline `{blocked}` must fail closed with account_not_configured, got:\n{err}"
            );
        }
        let m_preview = mainnet_env.run_velo_ok(&[
            "--environment",
            "mainnet",
            "limit buy 0.01 at 50000 for BTC",
        ]);
        assert!(
            m_preview.contains("ok (simulated)"),
            "mainnet read-only/offline plain limit must only preview as simulated:\n{m_preview}"
        );
        let m_stop = mainnet_env.run_velo_ok(&["stop", "--environment", "mainnet"]);
        assert!(m_stop.contains("stopped velod (mainnet)"), "{m_stop}");
    }

    // 3. `velo bt --help`, `velo bt opt --help`, and `velo help` work offline without spawning velod.
    let bt_help = env.run_velo_ok(&["bt", "--help"]);
    assert!(
        bt_help.contains("run") && bt_help.contains("opt"),
        "velo bt --help must list run and opt:\n{bt_help}"
    );
    let opt_help = env.run_velo_ok(&["bt", "opt", "--help"]);
    assert!(
        opt_help.contains("--split")
            && opt_help.contains("--metric")
            && opt_help.contains("--jobs"),
        "velo bt opt --help must list optimizer flags:\n{opt_help}"
    );
    let dsl_help = env.run_velo_ok(&["help"]);
    assert!(
        dsl_help.contains("--connect")
            && dsl_help.contains("disconnect")
            && dsl_help.contains("chase")
            && dsl_help.contains("nuke"),
        "velo help must list DSL commands:\n{dsl_help}"
    );
    for help in [dsl_help, env.run_velo_ok(&["help", "connect"])] {
        assert!(
            help.lines().any(|line| line.starts_with("  connect ")),
            "{help}"
        );
        assert!(
            help.contains("interactive prompt") && help.contains("--connect"),
            "{help}"
        );
        assert!(!help.contains("  connect [") && !help.contains("now a startup option"));
    }

    let status_offline = env.run_velo_ok(&["status", "--environment", "paper"]);
    assert!(
        status_offline.contains("not running"),
        "offline help commands must not spawn velod:\n{status_offline}"
    );

    // 4. Invalid DSL commands (including `$click` without UI source) write diagnostics to stderr
    //    and exit non-zero cleanly.
    let paper_env = TestEnv::new("s1-diag", &[Environment::Paper])
        .with_env("VELO_PAPER_SIM", "1")
        .with_env("VELO_PAPER_SIM_STATIC_QUOTES", "1");
    paper_env.run_velo_ok(&["start", "--environment", "paper", "--offline", "-d"]);

    let (_, _, incomplete_err) = paper_env.run_velo_err(&["--environment", "paper", "buy"]);
    assert!(
        !incomplete_err.trim().is_empty(),
        "incomplete DSL must write diagnostic to stderr"
    );

    let (_, _, click_err) = paper_env.run_velo_err(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        "limit buy 0.01 at $click",
    ]);
    assert!(
        !click_err.trim().is_empty(),
        "$click without UI source must write diagnostic to stderr"
    );

    // Confirm no order was created by the rejected `$click` command.
    let orders_after = paper_env.run_velo_ok(&["--environment", "paper", "query orders for BTC"]);
    assert!(
        orders_after.contains("No open orders"),
        "rejected $click must not place any order:\n{orders_after}"
    );

    paper_env.run_velo_ok(&["stop", "--environment", "paper"]);
}

// ============================================================================
// Scenario 2 — Paper Trading Day (Multi-CLI Process Lifecycle + Manual + Smart Orders)
// ============================================================================

#[test]
fn scenario_2_paper_trading_day_multi_cli_manual_and_smart_orders() {
    let env = TestEnv::new("s2-paper", &[Environment::Paper])
        .with_env("VELO_PAPER_SIM", "1")
        .with_env("VELO_PAPER_SIM_STATIC_QUOTES", "1");

    // 1. Start detached paper daemon via real `velo start --environment paper --offline -d`
    //    and verify `velo status --environment paper` reports healthy `simulated` execution mode.
    let start_out = env.run_velo_ok(&["start", "--environment", "paper", "--offline", "-d"]);
    assert!(
        start_out.contains("started velod (paper)") && start_out.contains("mode=simulated"),
        "unexpected start output:\n{start_out}"
    );
    let status_out = env.run_velo_ok(&["status", "--environment", "paper"]);
    assert!(
        has_kv_row(&status_out, "Environment", "paper")
            && has_kv_row(&status_out, "Status", "running")
            && has_kv_row(&status_out, "Execution", "simulated"),
        "velo status must report healthy simulated mode:\n{status_out}"
    );

    // 2. Use independent one-shot CLI processes against the same offline paper daemon.
    let run_btc = |command: &str| {
        env.run_velo_ok(&["--environment", "paper", "--instrument", "BTC", command])
    };
    let use_out = run_btc("query instrument");
    assert!(use_out.contains("BTC-USD-PERP.HYPERLIQUID"), "{use_out}");

    let quote_out = run_btc("query quote");
    assert!(
        quote_out.contains("50000") && quote_out.contains("50001"),
        "expected BTC 50000/50001 quote:\n{quote_out}"
    );

    // Submit resting limit buy 0.010 at 50000 (at bid, below 50001 ask).
    let limit_out = run_btc("limit buy 0.010 at 50000");
    let limit_oid = extract_kv(&limit_out, "Order ID")
        .unwrap_or_else(|| panic!("missing Order ID in:\n{limit_out}"));
    let limit_cid = extract_kv(&limit_out, "Client Order ID")
        .unwrap_or_else(|| panic!("missing Client Order ID in:\n{limit_out}"));

    // Independent second `velo` CLI process sees the EXACT same client order ID!
    let cli2_orders = env.run_velo_ok(&["--environment", "paper", "query orders for BTC"]);
    assert!(
        cli2_orders.contains(&limit_cid) && cli2_orders.contains(&limit_oid),
        "second CLI must observe identical limit client/venue order ID ({limit_cid} / {limit_oid}):\n{cli2_orders}"
    );

    // Amend resting limit order to 49500 and confirm visibility in second CLI, then cancel.
    let amend_out = run_btc(&format!("amend {limit_oid} at 49500"));
    assert!(amend_out.contains("49500"), "{amend_out}");
    let cli2_amended = env.run_velo_ok(&["--environment", "paper", "query orders for BTC"]);
    assert!(
        cli2_amended.contains("49500"),
        "second CLI must see amended price 49500:\n{cli2_amended}"
    );

    let _ = run_btc(&format!("cancel {limit_oid}"));
    let cli2_empty_orders = env.run_velo_ok(&["--environment", "paper", "query orders for BTC"]);
    assert!(
        cli2_empty_orders.contains("No open orders"),
        "orders must be empty after cancel:\n{cli2_empty_orders}"
    );

    // Market buy 0.010 + protect + close.
    let mkt_out = run_btc("buy 0.010");
    let mkt_oid = extract_kv(&mkt_out, "Order ID")
        .unwrap_or_else(|| panic!("missing market Order ID:\n{mkt_out}"));
    let mkt_cid = extract_kv(&mkt_out, "Client Order ID")
        .unwrap_or_else(|| panic!("missing market Client Order ID:\n{mkt_out}"));
    assert!(
        mkt_cid.starts_with("VELO-"),
        "unexpected market CID: {mkt_cid}"
    );

    let cli2_pos = env.run_velo_ok(&["--environment", "paper", "query positions for BTC"]);
    assert!(
        cli2_pos.contains("BTC-USD-PERP.HYPERLIQUID") && cli2_pos.contains("0.01"),
        "second CLI must observe LONG 0.010 BTC position:\n{cli2_pos}"
    );
    let cli2_fills = env.run_velo_ok(&["--environment", "paper", "query fills for BTC"]);
    assert!(
        cli2_fills.contains(&mkt_oid) && cli2_fills.contains("50001.0"),
        "second CLI must observe market buy fill for {mkt_oid}:\n{cli2_fills}"
    );

    let prot_out = run_btc("protect sl 48000 tp 52000");
    assert!(
        prot_out.contains("STOP_MARKET")
            && prot_out.contains("MARKET_IF_TOUCHED")
            && prot_out.contains("48000.0")
            && prot_out.contains("52000.0"),
        "protect must submit SL & TP legs:\n{prot_out}"
    );
    let cli2_prot_orders = env.run_velo_ok(&["--environment", "paper", "query orders for BTC"]);
    assert!(
        cli2_prot_orders.contains("48000") && cli2_prot_orders.contains("52000"),
        "second CLI must observe SL/TP protection orders:\n{cli2_prot_orders}"
    );

    // Cancel protection orders & close position cleanly.
    let _ = run_btc("cancel all");
    let _ = run_btc("close");

    let cli2_pos_flat = env.run_velo_ok(&["--environment", "paper", "query positions for BTC"]);
    assert!(
        cli2_pos_flat.contains("No open positions"),
        "position must be net zero after close:\n{cli2_pos_flat}"
    );

    // 3. Local smart orders: swarm, local twap, passive chase + `query algos` + `cancel algo`.
    let swarm_out = run_btc("swarm buy 0.006 into 3 irregular seed 42 over 0");
    let swarm_id = extract_kv(&swarm_out, "Parent ID")
        .unwrap_or_else(|| panic!("missing swarm Parent ID:\n{swarm_out}"));

    wait_until(Duration::from_secs(10), "swarm completion", || {
        let out = env.run_velo_ok(&["--environment", "paper", "query algos for BTC"]);
        let status = extract_column_for_matching_row(&out, 0, &swarm_id, 4);
        (status.as_deref() == Some("completed")).then_some(out)
    });

    let twap_out = run_btc("twap buy 0.004 into 2 over 0.2");
    let twap_id = extract_kv(&twap_out, "Parent ID")
        .unwrap_or_else(|| panic!("missing local twap Parent ID:\n{twap_out}"));

    wait_until(Duration::from_secs(10), "local twap completion", || {
        let out = env.run_velo_ok(&["--environment", "paper", "query algos for BTC"]);
        let status = extract_column_for_matching_row(&out, 0, &twap_id, 4);
        (status.as_deref() == Some("completed")).then_some(out)
    });

    let chase_out = run_btc("chase buy 0.010 to 40000");
    let chase_id = extract_kv(&chase_out, "Parent ID")
        .unwrap_or_else(|| panic!("missing chase Parent ID:\n{chase_out}"));

    // Independent second CLI queries algos and sees all 3 smart orders (with chase active).
    let cli2_algos = env.run_velo_ok(&["--environment", "paper", "query algos for BTC"]);
    assert!(
        cli2_algos.contains(&swarm_id)
            && cli2_algos.contains(&twap_id)
            && cli2_algos.contains(&chase_id),
        "second CLI must see swarm, twap, and chase parent IDs:\n{cli2_algos}"
    );
    assert_eq!(
        extract_column_for_matching_row(&cli2_algos, 0, &chase_id, 4).as_deref(),
        Some("active"),
        "chase should be active:\n{cli2_algos}"
    );

    // Cancel chase via CLI, then verify halt blocks opening orders while permitting queries/cancels/reduce-only.
    let cancel_algo_out = run_btc(&format!("cancel algo {chase_id}"));
    assert!(
        has_kv_row(&cancel_algo_out, "Status", "canceled"),
        "chase must transition to canceled:\n{cancel_algo_out}"
    );

    // Halt while holding the 0.010 BTC position from swarm (0.006) + twap (0.004).
    let halt_out = run_btc("halt");
    assert!(has_kv_row(&halt_out, "Trading Pause", "On"), "{halt_out}");

    // Opening order MUST be rejected while halted.
    let (_, _, halted_buy_err) = env.run_velo_err(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        "limit buy 0.005 at 49000",
    ]);
    assert!(
        halted_buy_err.contains("risk_paused") || halted_buy_err.to_lowercase().contains("paused"),
        "opening order while halted must fail with risk_paused:\n{halted_buy_err}"
    );

    // Queries and reduce-only close MUST remain permitted while halted!
    let cli2_halted_bal = env.run_velo_ok(&["--environment", "paper", "query balance"]);
    assert!(cli2_halted_bal.contains("USDC"), "{cli2_halted_bal}");

    let _ = run_btc("close");

    // Resume restores opening orders.
    let resume_out = run_btc("resume");
    assert!(
        has_kv_row(&resume_out, "Trading Pause", "Off"),
        "{resume_out}"
    );

    let resumed_order = env.run_velo_ok(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        "limit buy 0.005 at 49000",
    ]);
    let resumed_oid = extract_kv(&resumed_order, "Order ID")
        .unwrap_or_else(|| panic!("missing Order ID after resume:\n{resumed_order}"));
    env.run_velo_ok(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        &format!("cancel {resumed_oid}"),
    ]);

    // Independent second CLI confirms final shared state: zero open orders, net zero position,
    // consistent fills, algos, and balance/fee state.
    let final_orders = env.run_velo_ok(&["--environment", "paper", "query orders for BTC"]);
    let final_positions = env.run_velo_ok(&["--environment", "paper", "query positions for BTC"]);
    let final_fills = env.run_velo_ok(&["--environment", "paper", "query fills for BTC"]);
    let final_balance = env.run_velo_ok(&["--environment", "paper", "query balance"]);
    let final_algos = env.run_velo_ok(&["--environment", "paper", "query algos for BTC"]);

    assert!(final_orders.contains("No open orders"), "{final_orders}");
    assert!(
        final_positions.contains("No open positions"),
        "{final_positions}"
    );
    assert!(
        final_fills.contains(&mkt_oid) && final_fills.contains("USDC"),
        "fills must contain manual and smart-order fills with fees:\n{final_fills}"
    );
    let fill_rows = parse_table_rows(&final_fills)
        .into_iter()
        .filter(|cells| cells.first().map(String::as_str) == Some("BTC-USD-PERP.HYPERLIQUID"))
        .count();
    assert!(
        fill_rows >= 7,
        "expected >= 7 BTC fills (manual buy+close + 3 swarm + 2 twap + close), got {fill_rows}:\n{final_fills}"
    );
    assert!(final_balance.contains("USDC"), "{final_balance}");
    assert!(
        final_algos.contains(&swarm_id)
            && final_algos.contains(&twap_id)
            && final_algos.contains(&chase_id),
        "{final_algos}"
    );

    let first_paper_pid = extract_kv(&status_out, "PID").expect("initial paper PID");
    let stop_out = env.run_velo_ok(&["stop", "--environment", "paper"]);
    assert!(stop_out.contains("stopped velod (paper)"), "{stop_out}");
    let status_stopped = env.run_velo_ok(&["status", "--environment", "paper"]);
    assert!(
        status_stopped.contains("not running"),
        "status after stop must report not running:\n{status_stopped}"
    );

    // 4. Restart Paper daemon cleanly against the same isolated data dir & namespace,
    //    verify new PID, healthy simulated execution, and responsive CLI orders across restart.
    let restart_out = env.run_velo_ok(&["start", "--environment", "paper", "--offline", "-d"]);
    assert!(
        restart_out.contains("started velod (paper)") && restart_out.contains("mode=simulated"),
        "unexpected paper restart output:\n{restart_out}"
    );
    let restart_status = env.run_velo_ok(&["status", "--environment", "paper"]);
    let restarted_pid = extract_kv(&restart_status, "PID").expect("restarted paper PID");
    assert_ne!(
        restarted_pid, first_paper_pid,
        "restarted paper daemon must have a new PID"
    );
    assert!(
        has_kv_row(&restart_status, "Status", "running")
            && has_kv_row(&restart_status, "Execution", "simulated"),
        "restarted paper status must be healthy simulated:\n{restart_status}"
    );
    let post_restart_quote = env.run_velo_ok(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        "query quote",
    ]);
    assert!(
        post_restart_quote.contains("50000") && post_restart_quote.contains("50001"),
        "quote after paper restart must be healthy:\n{post_restart_quote}"
    );
    let post_restart_order = env.run_velo_ok(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        "limit buy 0.005 at 49000",
    ]);
    let post_restart_oid =
        extract_kv(&post_restart_order, "Order ID").expect("Order ID after paper restart");
    env.run_velo_ok(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        &format!("cancel {post_restart_oid}"),
    ]);
    env.run_velo_ok(&["stop", "--environment", "paper"]);
    let final_stopped = env.run_velo_ok(&["status", "--environment", "paper"]);
    assert!(
        final_stopped.contains("not running"),
        "status after final stop must report not running:\n{final_stopped}"
    );
}

// ============================================================================
// Scenario 3 — Quant Research & Live Strategy Workflow
// (`bt run`, `bt opt`, `replay`, `strat start/set/cmd/handover`)
// ============================================================================

// Synthetic BTC settlement receipts follow the phase4 funding fixture. The short-funding
// catalog alone cannot cover the six hourly events inside this window.
fn write_synthetic_btc_funding(dir: &Path, from_ms: i64, to_ms: i64) {
    use sha2::{Digest, Sha256};

    const HOUR_MS: i64 = 3_600_000;
    const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";

    fs::create_dir(dir).unwrap();
    let write_json = |path: &str, value: Value| {
        let bytes = serde_json::to_vec(&value).unwrap();
        fs::write(dir.join(path), &bytes).unwrap();
        format!("{:x}", Sha256::digest(bytes))
    };

    // Include the opening partial hour to prove that it settled before the first quote.
    let first_hour = from_ms / HOUR_MS * HOUR_MS;
    let mut rates = Vec::new();
    let mut prices = Vec::new();
    for t in (first_hour..to_ms).step_by(HOUR_MS as usize) {
        rates.push(json!({"coin": "BTC", "time": t, "fundingRate": "0.0001", "premium": "0"}));
        let receipt = format!("BTC-{t}.json");
        let hash = write_json(
            &receipt,
            json!({
                "instrument": BTC, "block": t / HOUR_MS, "event_ns": t * 1_000_000,
                "settlement_oracle_price": "51000", "currency": "USD"
            }),
        );
        prices.push(json!({
            "period_ms": t, "event_ms": t, "visible_ms": t, "rate_visible_ms": t,
            "basis": "settlement_event", "source": format!("https://synthetic.invalid/{receipt}"),
            "path": receipt, "sha256": hash
        }));
    }
    let mut shards = Vec::new();
    for (source, rows) in [("funding", rates), ("settlement_oracle", prices)] {
        let path = format!("BTC-{source}.json");
        let hash = write_json(&path, Value::Array(rows));
        shards.push(json!({
            "source": source, "time_unit": "ms", "from": first_hour, "to": to_ms,
            "path": path, "sha256": hash
        }));
    }
    write_json(
        "catalog.json",
        json!({"version": 1, "instruments": [{
            "instrument_id": BTC, "aliases": ["BTC"], "shards": shards,
            "specs": [{"version": 1, "from": first_hour, "to": to_ms, "szDecimals": 5}]
        }]}),
    );
}

#[test]
fn scenario_3_quant_research_opt_replay_and_live_strategy_workflow() {
    let env = TestEnv::new("s3-quant", &[Environment::Replay, Environment::Paper])
        .with_env("VELO_PAPER_SIM", "1")
        .with_env("VELO_PAPER_SIM_STATIC_QUOTES", "1");

    // 1. Build deterministic local BTC L2 Parquet fixture (60 frames spanning 6 hours, 6 min apart)
    //    with clean oscillatory price waves so train / validate / holdout splits all have trades
    //    and non-degenerate Sharpe statistics.
    let base_ms: i64 = 1_700_000_000_000;
    let step_ms: i64 = 6 * 60 * 1_000; // 6 minutes -> 60 frames = 6 hours
    let to_ms = base_ms + 60 * step_ms;
    let frame_prices: Vec<(i64, String, String)> = (0..60)
        .map(|i| {
            let phase = i % 6;
            let mid = match phase {
                0 => 50_000,
                1 => 50_150,
                2 => 50_300,
                3 => 50_200,
                4 => 49_950,
                _ => 50_050,
            } + (i / 6) * 40;
            (
                base_ms + i * step_ms,
                format!("{:.1}", mid as f64 - 1.0),
                format!("{:.1}", mid as f64 + 1.0),
            )
        })
        .collect();
    let borrowed_rows: Vec<(i64, &str, &str)> = frame_prices
        .iter()
        .map(|(t, b, a)| (*t, b.as_str(), a.as_str()))
        .collect();
    let parquet_path = env.work_dir.join("btc_l2_step10.parquet");
    write_l2_parquet(&parquet_path, &borrowed_rows);
    let funding_dir = env.work_dir.join("synthetic-funding");
    write_synthetic_btc_funding(&funding_dir, base_ms, to_ms);

    // 2. Write TS strategy fixtures using `@velo/strategy-sdk` declaring typed `params`,
    //    `on_param_change`, and `registerCommand`, plus a handover target strategy.
    let alpha_path = write_strategy(
        &env.work_dir,
        "quant_alpha",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

let lastMid = 0;

registerCommand({
  name: "inspect_alpha",
  description: "Return live param version and params",
  execute(ctx) {
    return {
      strategy: "quant_alpha",
      version: ctx.paramVersion,
      params: ctx.params,
      lastMid,
    };
  },
});

export default VeloStrategy({
  params: {
    trigger_delta: { type: "number", default: 50, min: 10, max: 500 },
    qty: { type: "decimal", default: "0.01", min: "0.001", max: "1.0" },
  },
  on_param_change(ctx, nextParams, version) {
    ctx.log(`alpha_param_v${version}:delta=${nextParams.trigger_delta}:qty=${nextParams.qty}`);
  },
  on_quote(ctx, quote) {
    const mid = (Number(quote.bid_price) + Number(quote.ask_price)) / 2;
    if (lastMid === 0) {
      lastMid = mid;
      return;
    }
    const diff = mid - lastMid;
    const openPositions = ctx.query.positions();
    const hasPos = Array.isArray(openPositions) && openPositions.length > 0;
    if (diff >= ctx.params.trigger_delta && !hasPos) {
      ctx.trade.market({ side: "BUY", amount: ctx.params.qty });
    } else if (diff <= -ctx.params.trigger_delta && hasPos) {
      ctx.trade.market({ side: "SELL", amount: ctx.params.qty, reduce_only: true });
    }
    lastMid = mid;
  },
});
"#,
    );

    let _beta_path = write_strategy(
        &env.work_dir,
        "quant_beta",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "whoami_beta",
  description: "Identify handover target strategy",
  execute() {
    return { strategy: "quant_beta" };
  },
});

export default VeloStrategy({
  on_start(ctx) {
    ctx.log("quant_beta_started");
  },
  on_quote() {},
});
"#,
    );

    let parquet_str = parquet_path.to_string_lossy().into_owned();
    let funding_str = funding_dir.to_string_lossy().into_owned();
    let alpha_str = alpha_path.to_string_lossy().into_owned();
    let from_str = base_ms.to_string();
    let to_str = to_ms.to_string();

    // 3. Headless Backtest (`velo bt run --json --param ...`): exact determinism & param propagation.
    let bt_run_1 = env.run_velo_ok(&[
        "bt",
        "run",
        "--json",
        "--parquet",
        &parquet_str,
        "--funding-catalog",
        &funding_str,
        "--from",
        &from_str,
        "--to",
        &to_str,
        "--strategy",
        &alpha_str,
        "--param",
        "trigger_delta=50",
        "--param",
        "qty=0.01",
    ]);
    let bt_run_2 = env.run_velo_ok(&[
        "bt",
        "run",
        "--json",
        "--parquet",
        &parquet_str,
        "--funding-catalog",
        &funding_str,
        "--from",
        &from_str,
        "--to",
        &to_str,
        "--strategy",
        &alpha_str,
        "--param",
        "trigger_delta=50",
        "--param",
        "qty=0.01",
    ]);
    let sum1: Value = serde_json::from_str(&bt_run_1)
        .unwrap_or_else(|e| panic!("invalid bt run #1 JSON ({e}):\n{bt_run_1}"));
    let sum2: Value = serde_json::from_str(&bt_run_2)
        .unwrap_or_else(|e| panic!("invalid bt run #2 JSON ({e}):\n{bt_run_2}"));
    assert_eq!(sum1["status"], json!("completed"), "{sum1}");
    assert_eq!(sum2["status"], json!("completed"), "{sum2}");
    assert_eq!(
        sum1["summary"], sum2["summary"],
        "two independent bt runs must produce identical BacktestSummary"
    );
    assert_eq!(sum1["summary"]["frames"], json!(60));
    assert!(
        sum1["summary"]["fill_count"].as_u64().unwrap_or(0) > 0,
        "expected trades at trigger_delta=50:\n{sum1}"
    );

    // Different `--param` (trigger_delta=500) suppresses trades, proving `--param` propagation.
    let bt_run_high = env.run_velo_ok(&[
        "bt",
        "run",
        "--json",
        "--parquet",
        &parquet_str,
        "--funding-catalog",
        &funding_str,
        "--from",
        &from_str,
        "--to",
        &to_str,
        "--strategy",
        &alpha_str,
        "--param",
        "trigger_delta=500",
        "--param",
        "qty=0.01",
    ]);
    let sum_high: Value = serde_json::from_str(&bt_run_high).expect("valid bt run high JSON");
    assert_eq!(sum_high["status"], json!("completed"), "{sum_high}");
    assert_eq!(
        sum_high["summary"]["fill_count"],
        json!(0),
        "trigger_delta=500 must propagate and yield zero trades:\n{sum_high}"
    );

    // 4. Unified Optimizer: multi-parameter grid expansion (`START..END:STEP` x list -> 6 trials),
    //    full `--json` grid export, deterministic ranking, top-2 holdout, AND non-JSON summary table.
    let opt_json_args = [
        "bt",
        "opt",
        "--json",
        "--parquet",
        &parquet_str,
        "--funding-catalog",
        &funding_str,
        "--from",
        &from_str,
        "--to",
        &to_str,
        "--strategy",
        &alpha_str,
        "--param",
        "trigger_delta=50..250:100",
        "--param",
        "qty=0.01,0.02",
        "--split",
        "60/20/20",
        "--metric",
        "sharpe",
        "--return-bucket-ms",
        "600000",
        "--jobs",
        "2",
        "--top",
        "2",
    ];
    let opt_out_1 = env.run_velo_ok(&opt_json_args);
    let opt_out_2 = env.run_velo_ok(&opt_json_args);
    let opt1: Value = serde_json::from_str(&opt_out_1)
        .unwrap_or_else(|e| panic!("invalid opt #1 JSON ({e}):\n{opt_out_1}"));
    let opt2: Value = serde_json::from_str(&opt_out_2)
        .unwrap_or_else(|e| panic!("invalid opt #2 JSON ({e}):\n{opt_out_2}"));

    assert_eq!(opt1["metric"], json!("sharpe"));
    assert_eq!(opt1["total_trials"], json!(6));
    assert_eq!(opt1["completed_trials"], json!(6));
    assert_eq!(opt1["failed_trials"], json!(0));
    assert!(
        opt1["windows"]["train"].is_object()
            && opt1["windows"]["validate"].is_object()
            && opt1["windows"]["holdout"].is_object(),
        "opt report must include train/validate/holdout windows:\n{opt1}"
    );
    let trials1 = opt1["trials"].as_array().expect("opt1 trials array");
    let trials2 = opt2["trials"].as_array().expect("opt2 trials array");
    assert_eq!(trials1.len(), 6);
    assert_eq!(
        opt1["top_trials"].as_array().map(Vec::len),
        Some(2),
        "top_trials must contain top 2 trials"
    );
    // Deterministic ranking order & complete train/validate metrics across all 6 grid trials.
    let ranks1: Vec<_> = trials1.iter().map(|t| (&t["rank"], &t["params"])).collect();
    let ranks2: Vec<_> = trials2.iter().map(|t| (&t["rank"], &t["params"])).collect();
    assert_eq!(ranks1, ranks2, "optimizer ranking must be deterministic");
    for (idx, trial) in trials1.iter().enumerate() {
        assert!(
            trial["params"]["trigger_delta"].is_string() && trial["params"]["qty"].is_string(),
            "trial {idx} must include full grid params:\n{trial}"
        );
        assert!(
            trial["train"].is_object() && trial["validate"].is_object(),
            "trial {idx} must include train and validate metrics:\n{trial}"
        );
        if idx < 2 {
            assert_eq!(trial["holdout_status"], json!("completed"));
            assert!(trial["holdout"].is_object());
        } else {
            assert!(
                trial["holdout_status"].is_null(),
                "rank {} outside --top 2 should not run holdout:\n{trial}",
                idx + 1
            );
        }
    }

    // Non-JSON human-readable summary table mode also succeeds cleanly.
    let opt_table_out = env.run_velo_ok(&[
        "bt",
        "opt",
        "--parquet",
        &parquet_str,
        "--funding-catalog",
        &funding_str,
        "--from",
        &from_str,
        "--to",
        &to_str,
        "--strategy",
        &alpha_str,
        "--param",
        "trigger_delta=50,150",
        "--param",
        "qty=0.01",
        "--split",
        "60/20/20",
        "--metric",
        "sharpe",
        "--return-bucket-ms",
        "600000",
        "--jobs",
        "2",
        "--top",
        "1",
    ]);
    assert!(
        opt_table_out.contains("sharpe") && opt_table_out.contains("trigger_delta"),
        "non-JSON bt opt must render human-readable summary table:\n{opt_table_out}"
    );

    // 4b. Runner failure exit-code propagation: compare direct `velo-runner run` vs `velo bt run`
    //     on a deliberately throwing TS strategy, plus `velo bt opt` fault reporting.
    let failing_path = write_strategy(
        &env.work_dir,
        "failing_strat",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_quote() {
    throw new Error("deliberate_step10_runner_failure");
  },
});
"#,
    );
    let failing_str = failing_path.to_string_lossy().into_owned();
    let direct_runner = env
        .velo_runner_cmd()
        .args([
            "run",
            "--json",
            "--parquet",
            &parquet_str,
            "--funding-catalog",
            &funding_str,
            "--from",
            &from_str,
            "--to",
            &to_str,
            "--strategy",
            &failing_str,
        ])
        .stdin(Stdio::null())
        .output()
        .expect("run direct velo-runner on failing strategy");
    assert!(
        !direct_runner.status.success(),
        "direct velo-runner run on throwing strategy must exit non-zero"
    );
    let (bt_fail_code, bt_fail_stdout, bt_fail_stderr) = env.run_velo_err(&[
        "bt",
        "run",
        "--json",
        "--parquet",
        &parquet_str,
        "--funding-catalog",
        &funding_str,
        "--from",
        &from_str,
        "--to",
        &to_str,
        "--strategy",
        &failing_str,
    ]);
    assert_eq!(
        bt_fail_code,
        direct_runner.status.code(),
        "velo bt run must propagate exact non-zero exit code from velo-runner"
    );
    let combined_diag = format!("{bt_fail_stdout}\n{bt_fail_stderr}");
    assert!(
        combined_diag.contains("deliberate_step10_runner_failure")
            || combined_diag.contains("faulted"),
        "failing bt run must emit strategy failure diagnostic:\n{combined_diag}"
    );
    let (opt_fail_code, opt_fail_stdout, opt_fail_stderr) = env.run_velo_err(&[
        "bt",
        "opt",
        "--json",
        "--parquet",
        &parquet_str,
        "--funding-catalog",
        &funding_str,
        "--from",
        &from_str,
        "--to",
        &to_str,
        "--strategy",
        &failing_str,
        "--param",
        "dummy=1,2",
        "--jobs",
        "2",
    ]);
    assert!(
        opt_fail_code.is_some_and(|c| c != 0),
        "bt opt with all failing trials must exit non-zero"
    );
    assert!(
        !opt_fail_stdout.trim().is_empty() || !opt_fail_stderr.trim().is_empty(),
        "failing bt opt must emit failure details"
    );

    // 5. Interactive Replay (`velo start --environment replay -d`):
    //    load Parquet -> start -> pause -> smart order + `query algos` -> `halt`/`resume` -> stop.
    let replay_parquet = env.work_dir.join("btc_replay_step10.parquet");
    write_l2_parquet(
        &replay_parquet,
        &[
            (1_000, "50000.0", "50002.0"),
            (2_000, "50005.0", "50007.0"),
            (3_000, "50010.0", "50012.0"),
            (4_000, "50015.0", "50017.0"),
            (5_000, "50020.0", "50022.0"),
            (6_000, "50025.0", "50027.0"),
            (7_000, "50030.0", "50032.0"),
            (8_000, "50035.0", "50037.0"),
        ],
    );

    env.run_velo_ok(&["start", "--environment", "replay", "-d"]);
    let replay_path_escaped = replay_parquet.to_string_lossy().replace('\\', "/");
    env.run_velo_ok(&[
        "--environment",
        "replay",
        &format!("replay input \"{replay_path_escaped}\" from 1000 to 9000 speed 1"),
    ]);
    env.run_velo_ok(&["--environment", "replay", "replay start"]);
    // Wait briefly for frame 0 to populate the quote, then pause cleanly.
    wait_until(Duration::from_secs(10), "replay frame 0 quote", || {
        let out = env.run_velo(&[
            "--environment",
            "replay",
            "--instrument",
            "BTC",
            "query quote",
        ]);
        out.status.success().then_some(())
    });
    env.run_velo_ok(&["--environment", "replay", "replay pause"]);

    let replay_swarm = env.run_velo_ok(&[
        "--environment",
        "replay",
        "swarm buy 0.006 into 3 irregular seed 7 over 2 for BTC",
    ]);
    let replay_algo_id = extract_kv(&replay_swarm, "Parent ID")
        .unwrap_or_else(|| panic!("missing replay swarm Parent ID:\n{replay_swarm}"));
    let replay_algos = env.run_velo_ok(&["--environment", "replay", "query algos for BTC"]);
    assert!(
        replay_algos.contains(&replay_algo_id),
        "replay query algos must list {replay_algo_id}:\n{replay_algos}"
    );

    let replay_halt = env.run_velo_ok(&["--environment", "replay", "halt"]);
    assert!(
        has_kv_row(&replay_halt, "Trading Pause", "On"),
        "{replay_halt}"
    );
    let (_, _, replay_halted_err) = env.run_velo_err(&[
        "--environment",
        "replay",
        "limit buy 0.005 at 49000 for BTC",
    ]);
    assert!(
        replay_halted_err.contains("risk_paused")
            || replay_halted_err.to_lowercase().contains("paused"),
        "replay opening order while halted must fail closed:\n{replay_halted_err}"
    );
    let replay_resume = env.run_velo_ok(&["--environment", "replay", "resume"]);
    assert!(
        has_kv_row(&replay_resume, "Trading Pause", "Off"),
        "{replay_resume}"
    );

    env.run_velo_ok(&["--environment", "replay", "replay stop"]);
    env.run_velo_ok(&["stop", "--environment", "replay"]);
    let replay_stopped = env.run_velo_ok(&["status", "--environment", "replay"]);
    assert!(replay_stopped.contains("not running"), "{replay_stopped}");

    // 6. Live-hosted TS Strategy in Paper (`velo start --environment paper --offline -d`):
    //    strat start -> strat set (valid + atomic out-of-bounds reject) ->
    //    strat commands + strat cmd + shorthand -> handover -> strat stop * -> velo stop.
    env.run_velo_ok(&["start", "--environment", "paper", "--offline", "-d"]);
    let workdir_str = env.work_dir.to_string_lossy().into_owned();

    let strat_start_out = env.run_velo_ok(&[
        "--environment",
        "paper",
        "--workdir",
        &workdir_str,
        "strat start quant_alpha for btc",
    ]);
    let run_id = extract_column_for_matching_row(&strat_start_out, 0, "quant_alpha", 2)
        .unwrap_or_else(|| panic!("missing quant_alpha run_id in:\n{strat_start_out}"));

    wait_until(Duration::from_secs(15), "quant_alpha Running", || {
        let out = env.run_velo_ok(&["--environment", "paper", &format!("strat status {run_id}")]);
        let state = extract_column_for_matching_row(&out, 2, &run_id, 4);
        (state.as_deref() == Some("running")).then_some(out)
    });

    // Valid atomic `strat set` increments param version 1 -> 2.
    env.run_velo_ok(&[
        "--environment",
        "paper",
        &format!("strat set {run_id} trigger_delta=125 qty=0.02 version 1"),
    ]);

    // Out-of-bounds `strat set` rejects atomically without mutating version or params.
    let (_, _, oob_err) = env.run_velo_err(&[
        "--environment",
        "paper",
        &format!("strat set {run_id} trigger_delta=9999 qty=0.03 version 2"),
    ]);
    assert!(
        oob_err.contains("invalid_strategy_param"),
        "out-of-bounds strat set must fail with invalid_strategy_param:\n{oob_err}"
    );

    // `strat commands` discovers `inspect_alpha`.
    let cmds_out = env.run_velo_ok(&["--environment", "paper", "strat commands"]);
    assert!(
        cmds_out.contains("inspect_alpha") && cmds_out.contains(&run_id),
        "strat commands must list inspect_alpha for {run_id}:\n{cmds_out}"
    );

    // Invoke via explicit `strat cmd <run_id> inspect_alpha` AND direct shorthand `inspect_alpha`.
    let explicit_cmd_out = env.run_velo_ok(&[
        "--environment",
        "paper",
        &format!("strat cmd {run_id} inspect_alpha"),
    ]);
    let explicit_data: Value =
        serde_json::from_str(&extract_kv(&explicit_cmd_out, "Data").expect("Data row"))
            .expect("valid Data JSON");
    assert_eq!(explicit_data["version"], json!(2));
    assert_eq!(
        explicit_data["params"]["trigger_delta"].as_f64(),
        Some(125.0)
    );
    assert_eq!(explicit_data["params"]["qty"], json!("0.02"));

    let shorthand_out = env.run_velo_ok(&["--environment", "paper", "inspect_alpha"]);
    let shorthand_data: Value =
        serde_json::from_str(&extract_kv(&shorthand_out, "Data").expect("Data row"))
            .expect("valid shorthand Data JSON");
    assert_eq!(shorthand_data["version"], json!(2));
    assert_eq!(shorthand_data["strategy"], json!("quant_alpha"));

    // Handover `quant_alpha` -> `quant_beta`: clean freeze -> order check -> run_epoch 1 -> 2 -> target Running.
    let handover_out = env.run_velo_ok(&[
        "--environment",
        "paper",
        "--workdir",
        &workdir_str,
        &format!("handover {run_id} to quant_beta"),
    ]);
    assert!(
        has_kv_row(&handover_out, "From Run ID", &run_id)
            && has_kv_row(&handover_out, "Old Epoch", "1")
            && has_kv_row(&handover_out, "New Epoch", "2"),
        "handover must advance run_epoch 1 -> 2:\n{handover_out}"
    );
    let to_run_id = extract_kv(&handover_out, "To Run ID")
        .unwrap_or_else(|| panic!("missing To Run ID in:\n{handover_out}"));
    assert_ne!(to_run_id, run_id);

    wait_until(Duration::from_secs(15), "quant_beta Running", || {
        let out = env.run_velo_ok(&[
            "--environment",
            "paper",
            &format!("strat status {to_run_id}"),
        ]);
        let state = extract_column_for_matching_row(&out, 2, &to_run_id, 4);
        (state.as_deref() == Some("running")).then_some(out)
    });

    // Confirm handover target custom command works.
    let beta_cmd = env.run_velo_ok(&["--environment", "paper", "whoami_beta"]);
    assert!(beta_cmd.contains("quant_beta"), "{beta_cmd}");

    env.run_velo_ok(&["--environment", "paper", "strat stop *"]);
    env.run_velo_ok(&["stop", "--environment", "paper"]);
}

// ============================================================================
// Scenario 4 — SQLite `v2 -> v3` Auto-Migration, Pre-Migration Backup,
// Read-Only Default Live & `connect`/`disconnect` Hot-Swap
// ============================================================================

#[test]
fn start_connect_rejects_same_daemon_during_disconnect() {
    let (rt, mock, env) = startup_fixture("connect-race");
    let args = ["start", "--environment", "testnet", "--connect", "-d"];
    let first = env.run_velo_ok(&args);
    assert!(first.contains("mode=LIVE"), "{first}");
    let status = env.run_velo_ok(&["status", "--environment", "testnet"]);
    let pid = extract_kv(&status, "PID").unwrap();
    let live_connections = mock.ws_connections.load(Ordering::Relaxed);

    for _ in 0..2 {
        let repeated = env.run_velo_ok(&args);
        assert!(repeated.contains("mode=LIVE") && repeated.contains(&format!("pid={pid},")));
    }
    assert_eq!(
        mock.ws_connections.load(Ordering::Relaxed),
        live_connections
    );

    // Hold the replacement host inside its market metadata request, after the live host stopped.
    let (reached, release) = mock.hold_next_perp_meta();
    let disconnect = env
        .velo_cmd()
        .args(["--environment", "testnet", "disconnect"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let gate = rt.block_on(async { timeout(Duration::from_secs(10), reached).await });
    let during_status = env.run_velo(&["status", "--environment", "testnet"]);
    let attempts = [env.run_velo(&args), env.run_velo(&args)];
    let _ = release.send(());
    let disconnect = disconnect.wait_with_output().unwrap();
    assert!(
        matches!(gate, Ok(Ok(()))),
        "replacement host did not reach mock"
    );
    assert!(disconnect.status.success(), "{disconnect:?}");
    let readonly = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(
        has_kv_row(&readonly, "Execution", "read-only"),
        "{readonly}"
    );
    assert_eq!(extract_kv(&readonly, "PID").as_deref(), Some(pid.as_str()));
    for out in attempts {
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success()
                && !stdout.contains("mode=LIVE")
                && stderr.contains("transition_in_progress"),
            "same daemon entered read-only after disconnect but racing start reported {out:?}"
        );
    }
    assert!(!during_status.status.success() && during_status.stdout.is_empty());
    assert!(String::from_utf8_lossy(&during_status.stderr).contains("transition_in_progress"));
}

#[test]
fn start_connect_validates_instrument_when_stdio_is_redirected() {
    let (_rt, mock, env) = startup_fixture("start-instrument");
    let empty = env.run_velo(&[
        "start",
        "--environment",
        "testnet",
        "--connect",
        "--instrument=",
    ]);
    assert!(
        !empty.status.success()
            && String::from_utf8_lossy(&empty.stderr).contains("--instrument")
            && mock.ws_connections.load(Ordering::Relaxed) == 0,
        "empty instrument must fail before cold start: {empty:?}"
    );
    let cold = env.run_velo(&[
        "start",
        "--environment",
        "testnet",
        "--connect",
        "--instrument",
        "INVALID_123",
    ]);
    let readonly = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(
        !cold.status.success()
            && String::from_utf8_lossy(&cold.stderr).contains("unknown_instrument")
            && has_kv_row(&readonly, "Execution", "read-only"),
        "cold invalid instrument: {cold:?}\n{readonly}"
    );
    let readonly_connections = mock.ws_connections.load(Ordering::Relaxed);
    for detach in [false, true] {
        let mut args = vec![
            "start",
            "--environment",
            "testnet",
            "--connect",
            "--instrument",
            "INVALID_123",
        ];
        if detach {
            args.push("-d");
        }
        let out = env.run_velo(&args);
        assert!(!out.status.success(), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("unknown_instrument"));
    }
    let after = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(has_kv_row(&after, "Execution", "read-only"), "{after}");
    assert_eq!(extract_kv(&after, "PID"), extract_kv(&readonly, "PID"));
    assert_eq!(
        mock.ws_connections.load(Ordering::Relaxed),
        readonly_connections
    );
    let live = env.run_velo_ok(&[
        "start",
        "--environment",
        "testnet",
        "--connect",
        "--instrument",
        "BTC",
        "-d",
    ]);
    assert!(live.contains("mode=LIVE"), "{live}");
}

fn startup_fixture(prefix: &str) -> (tokio::runtime::Runtime, Arc<MockVenueState>, TestEnv) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mock = MockVenueState::new();
    let (http_addr, ws_addr) = rt.block_on(async {
        let (http, _) = spawn_mock_http_server(Arc::clone(&mock)).await;
        let (ws, _) = spawn_mock_ws_server(Arc::clone(&mock)).await;
        (http, ws)
    });
    let env = TestEnv::new(prefix, &[Environment::Testnet])
        .with_env("VELO_TESTNET_HTTP_URL", format!("http://{http_addr}"))
        .with_env("VELO_TESTNET_WS_URL", format!("ws://{ws_addr}/ws"))
        .with_env("HYPERLIQUID_TESTNET_PK", TEST_PRIVATE_KEY)
        .with_env("HYPERLIQUID_ACCOUNT_ADDRESS", TEST_ACCOUNT_ADDR);
    (rt, mock, env)
}

#[test]
fn scenario_4_sqlite_v2_to_v3_migration_readonly_live_and_connect_disconnect() {
    let (_rt, mock_state, env) = startup_fixture("s4-v2v3");

    // 1. Seed a pre-existing legacy v2 SQLite intent DB at `<velo_data_dir>/state/velo-testnet.<ns_hash>.sqlite3`.
    let db_path = intent_db_path_in(&env.data_dir, Environment::Testnet, Some(&env.namespace))
        .expect("resolve intent db path");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let (_seeded_cid, _seeded_cloid) = seed_v2_intent_db(&db_path, account_id);
    let legacy_v2_bytes = fs::read(&db_path).expect("read seeded legacy v2 db bytes");

    // 2. Start detached testnet daemon via real `velo start --environment testnet -d` (read-only default).
    let start_out = env.run_velo_ok(&["start", "--environment", "testnet", "-d"]);
    assert!(
        start_out.contains("started velod (testnet)") && start_out.contains("mode=read-only"),
        "testnet must start read-only by default:\n{start_out}"
    );
    let ro_status = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(
        has_kv_row(&ro_status, "Execution", "read-only"),
        "velo status must show read-only before connect:\n{ro_status}"
    );
    let initial_pid =
        extract_kv(&ro_status, "PID").expect("velo status must show daemon PID before connect");

    // 3. In read-only mode: `query quote` (for BTC) succeeds while private/mutating commands fail closed
    //    with `testnet_account_not_configured`.
    let quote_out = env.run_velo_ok(&[
        "--environment",
        "testnet",
        "--instrument",
        "BTC",
        "query quote",
    ]);
    assert!(
        quote_out.contains("49999") && quote_out.contains("50001"),
        "read-only quote should reflect mock BBO:\n{quote_out}"
    );

    for denied_cmd in [
        "query orders for BTC",
        "query algos for BTC",
        "chase buy 0.005 to 40000 for BTC",
        "limit buy 0.001 at 49000 reduce for BTC",
        "halt",
        "nuke --all",
    ] {
        let (_, _, stderr) = env.run_velo_err(&["--environment", "testnet", denied_cmd]);
        assert!(
            stderr.contains("testnet_account_not_configured"),
            "read-only `{denied_cmd}` must fail closed with testnet_account_not_configured, got:\n{stderr}"
        );
    }

    // Plain `buy 0.001 for BTC` in read-only testnet produces a simulated estimate only (zero venue actions!).
    let ro_preview = env.run_velo_ok(&["--environment", "testnet", "buy 0.001 for BTC"]);
    assert!(
        ro_preview.contains("ok (simulated)") && ro_preview.contains("Market Order Estimate"),
        "read-only plain market buy must only return simulated estimate:\n{ro_preview}"
    );
    assert!(
        mock_state.actions().is_empty(),
        "read-only mode must dispatch ZERO actions to mock venue: {:?}",
        mock_state.actions()
    );

    // 4. Legacy v2 DB MUST be refused fail-closed with `db_schema_version_unsupported`
    //    and ZERO byte mutation; removing the legacy file allows `velo start --connect` to cleanly
    //    initialize a fresh current-format database in a single atomic transaction.
    let (_, _, legacy_err) =
        env.run_velo_err(&["start", "--environment", "testnet", "--connect", "-d"]);
    assert!(
        legacy_err.contains("db_schema_version_unsupported")
            && legacy_err.contains("reason=legacy_schema")
            && legacy_err.contains("actual=2"),
        "legacy v2 database must be refused with db_schema_version_unsupported:\n{legacy_err}"
    );
    assert_eq!(
        fs::read(&db_path).expect("re-read legacy v2 db"),
        legacy_v2_bytes,
        "rejected legacy v2 database bytes must remain 100% untouched"
    );
    fs::remove_file(&db_path).expect("remove rejected legacy v2 fixture");

    let connect_out = env.run_velo_ok(&["start", "--environment", "testnet", "--connect", "-d"]);
    assert!(
        connect_out.contains("mode=LIVE"),
        "connect must activate LIVE mode:\n{connect_out}"
    );

    let expected_schema_label = format!("v{CURRENT_FORMAT_VERSION}/v{CURRENT_FORMAT_VERSION}");
    // Both `velo status --environment testnet` and `velo --environment testnet 'query status'`
    // MUST display `v<N>/v<N>`, `DB Integrity: ok`, `DB Writable: true`, `DB Owner Epoch: 1`, and LIVE mode.
    let live_status = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(
        has_kv_row(&live_status, "Execution", "LIVE")
            && has_kv_row(&live_status, "DB Schema", &expected_schema_label)
            && has_kv_row(&live_status, "DB Integrity", "ok")
            && has_kv_row(&live_status, "DB Writable", "true")
            && has_kv_row(&live_status, "DB Owner Epoch", "1"),
        "velo status must show clean DB health & LIVE mode:\n{live_status}"
    );
    let query_status = env.run_velo_ok(&["--environment", "testnet", "query status"]);
    assert!(
        has_kv_row(&query_status, "DB Schema", &expected_schema_label)
            && has_kv_row(&query_status, "DB Integrity", "ok")
            && has_kv_row(&query_status, "DB Writable", "true")
            && has_kv_row(&query_status, "DB Owner Epoch", "1"),
        "query status must show clean DB health:\n{query_status}"
    );

    // 5. Submit passive `chase` -> verify SQLite v3 persistence across daemon stop + restart + connect ->
    //    `disconnect` MUST reject fail-closed with `active_algos_present` ->
    //    `cancel algo <id>` -> `disconnect` succeeds and returns to read-only without dropping IPC!
    let chase_out = env.run_velo_ok(&[
        "--environment",
        "testnet",
        "chase buy 0.005 to 40000 for BTC",
    ]);
    let chase_id = extract_kv(&chase_out, "Parent ID")
        .unwrap_or_else(|| panic!("missing chase Parent ID:\n{chase_out}"));
    assert!(has_kv_row(&chase_out, "Status", "active"), "{chase_out}");

    // Stop & restart testnet daemon against same SQLite v3 DB and verify persisted smart order recovers!
    env.run_velo_ok(&["stop", "--environment", "testnet"]);
    let mid_stopped = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(mid_stopped.contains("not running"), "{mid_stopped}");
    let cold_connect = env.run_velo_ok(&["start", "--environment", "testnet", "--connect", "-d"]);
    assert!(
        cold_connect.contains("started velod (testnet)") && cold_connect.contains("mode=LIVE"),
        "cold start must wait for the daemon and activate execution:\n{cold_connect}"
    );
    let restarted_status = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(
        has_kv_row(&restarted_status, "Execution", "LIVE")
            && has_kv_row(&restarted_status, "DB Schema", &expected_schema_label)
            && has_kv_row(&restarted_status, "DB Integrity", "ok")
            && has_kv_row(&restarted_status, "DB Owner Epoch", "1"),
        "restarted testnet daemon must show healthy SQLite state:\n{restarted_status}"
    );
    let pid_before = extract_kv(&restarted_status, "PID").expect("restarted testnet PID");
    assert_ne!(
        pid_before, initial_pid,
        "restarted testnet daemon must have a new PID"
    );
    let recovered_algos = env.run_velo_ok(&["--environment", "testnet", "query algos for BTC"]);
    assert_eq!(
        extract_column_for_matching_row(&recovered_algos, 0, &chase_id, 4).as_deref(),
        Some("active"),
        "persisted chase smart order must recover across daemon restart:\n{recovered_algos}"
    );

    let (_, _, disc_err) = env.run_velo_err(&["--environment", "testnet", "disconnect"]);
    assert!(
        disc_err.contains("active_algos_present"),
        "disconnect with active chase must fail closed with active_algos_present:\n{disc_err}"
    );

    let cancel_out = env.run_velo_ok(&[
        "--environment",
        "testnet",
        &format!("cancel algo {chase_id}"),
    ]);
    assert!(
        has_kv_row(&cancel_out, "Status", "canceled"),
        "cancel algo must cancel chase:\n{cancel_out}"
    );

    let disc_out = env.run_velo_ok(&["--environment", "testnet", "disconnect"]);
    assert!(
        has_kv_row(&disc_out, "Mode", "read-only"),
        "disconnect must return to read-only:\n{disc_out}"
    );

    let after_disc_status = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(
        has_kv_row(&after_disc_status, "Execution", "read-only")
            && has_kv_row(&after_disc_status, "PID", &pid_before),
        "disconnect must keep same daemon IPC alive in read-only mode:\n{after_disc_status}"
    );
    let quote_after_disc = env.run_velo_ok(&[
        "--environment",
        "testnet",
        "--instrument",
        "BTC",
        "query quote",
    ]);
    assert!(quote_after_disc.contains("49999"), "{quote_after_disc}");

    env.run_velo_ok(&["stop", "--environment", "testnet"]);
    let stopped = env.run_velo_ok(&["status", "--environment", "testnet"]);
    assert!(stopped.contains("not running"), "{stopped}");
}

// ============================================================================
// Scenario 5 — Emergency `nuke --all`, Conservative External-Order Protection,
// Latch Persistence & Backup Restore Epoch Guard
// ============================================================================

#[test]
fn scenario_5_nuke_all_external_protection_latch_persistence_and_restore_epoch_guard() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // ------------------------------------------------------------------------
    // Part A: `nuke --all` with resting Velo order + active SmartOrderManager
    //         parent + external non-Velo order -> HaltedForManualReview, latch
    //         persists across restart, explicit `resume` unlatches cleanly.
    // ------------------------------------------------------------------------
    {
        let mock_state = MockVenueState::new();
        let (http_addr, ws_addr, _handles) = rt.block_on(async {
            let (h_addr, h_handle) = spawn_mock_http_server(Arc::clone(&mock_state)).await;
            let (w_addr, w_handle) = spawn_mock_ws_server(Arc::clone(&mock_state)).await;
            (h_addr, w_addr, (h_handle, w_handle))
        });

        let env = TestEnv::new("s5-nuke", &[Environment::Testnet])
            .with_env("VELO_TESTNET_HTTP_URL", format!("http://{http_addr}"))
            .with_env("VELO_TESTNET_WS_URL", format!("ws://{ws_addr}/ws"))
            .with_env("HYPERLIQUID_TESTNET_PK", TEST_PRIVATE_KEY)
            .with_env("HYPERLIQUID_ACCOUNT_ADDRESS", TEST_ACCOUNT_ADDR);

        env.run_velo_ok(&["start", "--environment", "testnet", "-d"]);
        env.run_velo_ok(&["start", "--environment", "testnet", "--connect", "-d"]);

        // Wait for quote readiness, then place resting Velo limit order + passive chase smart order.
        let _ = env.run_velo_ok(&[
            "--environment",
            "testnet",
            "--instrument",
            "BTC",
            "query quote",
        ]);

        let resting_out = env.run_velo_ok(&[
            "--environment",
            "testnet",
            "limit buy 0.005 at 48000 for BTC",
        ]);
        let resting_oid: u64 = extract_kv(&resting_out, "Order ID")
            .expect("resting Order ID")
            .parse()
            .expect("numeric resting oid");

        let chase_out = env.run_velo_ok(&[
            "--environment",
            "testnet",
            "chase buy 0.005 to 40000 for BTC",
        ]);
        let chase_id = extract_kv(&chase_out, "Parent ID").expect("chase Parent ID");
        // Wait for chase child order to rest on the mock venue.
        wait_until(
            Duration::from_secs(10),
            "chase child resting on mock venue",
            || (mock_state.open_orders.lock().unwrap().len() >= 2).then_some(()),
        );

        // Inject BOTH an external non-Velo resting order (`cloid: None`) AND an external
        // non-Velo open position (`0.050 BTC`) directly on the mock venue.
        let external_oid: u64 = 888_888;
        mock_state.open_orders.lock().unwrap().push(MockOpenOrder {
            oid: external_oid,
            cloid: None,
            coin: "BTC".to_owned(),
            side: "B".to_owned(),
            limit_px: "41000.0".to_owned(),
            sz: "0.0200".to_owned(),
        });
        let external_pos_qty = Decimal::from_str_exact("0.050").unwrap();
        mock_state
            .positions
            .lock()
            .unwrap()
            .insert("BTC".to_owned(), external_pos_qty);
        let order_actions_before_nuke = mock_state
            .actions()
            .into_iter()
            .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
            .count();

        // Execute real `velo --environment testnet 'nuke --all'`.
        let nuke_out = env.run_velo_ok(&["--environment", "testnet", "nuke --all"]);
        assert!(
            has_kv_row(&nuke_out, "State", "Halted for Manual Review")
                && has_kv_row(&nuke_out, "Mode", "Conservative (Velo-only)")
                && has_kv_row(&nuke_out, "Account Latched", "true")
                && has_kv_row(&nuke_out, "External Orders Untouched", "1")
                && has_kv_row(&nuke_out, "Residual Positions", "1"),
            "nuke --all with external order & external position must enter conservative HaltedForManualReview:\n{nuke_out}"
        );

        // Verify on mock venue: ONLY Velo orders canceled; external order untouched AND ZERO
        // close/reduce-only orders dispatched against the protected external position!
        {
            let remaining = mock_state.open_orders.lock().unwrap();
            assert_eq!(
                remaining.len(),
                1,
                "only the external order must remain open after conservative nuke: {remaining:?}"
            );
            assert_eq!(remaining[0].oid, external_oid);
            assert!(
                !remaining.iter().any(|o| o.oid == resting_oid),
                "resting Velo order {resting_oid} must be canceled"
            );
        }
        assert_eq!(
            mock_state.coin_szi("BTC"),
            external_pos_qty,
            "conservative nuke must NEVER flatten protected external position"
        );
        let order_actions_after_nuke = mock_state
            .actions()
            .into_iter()
            .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
            .count();
        assert_eq!(
            order_actions_after_nuke, order_actions_before_nuke,
            "conservative nuke must dispatch ZERO close/order actions against external position"
        );
        for action in mock_state.actions() {
            if matches!(
                action.get("type").and_then(Value::as_str),
                Some("cancel" | "cancelByCloid")
            ) && let Some(cancels) = action.get("cancels").and_then(Value::as_array)
            {
                for cancel in cancels {
                    assert_ne!(
                        cancel.get("o").and_then(Value::as_u64),
                        Some(external_oid),
                        "conservative nuke must NEVER cancel external order {external_oid}"
                    );
                }
            }
        }

        // Verify SmartOrderManager froze the chase parent strictly into `halted`.
        let algos_after_nuke =
            env.run_velo_ok(&["--environment", "testnet", "query algos for BTC"]);
        let chase_status = extract_column_for_matching_row(&algos_after_nuke, 0, &chase_id, 4);
        assert_eq!(
            chase_status.as_deref(),
            Some("halted"),
            "chase must be halted after nuke --all:\n{algos_after_nuke}"
        );

        // Opening order MUST fail closed while latched.
        let (_, _, latched_err) = env.run_velo_err(&[
            "--environment",
            "testnet",
            "limit buy 0.001 at 47000 for BTC",
        ]);
        assert!(
            latched_err.contains("risk_paused") || latched_err.to_lowercase().contains("paused"),
            "opening order while nuke-latched must fail closed:\n{latched_err}"
        );

        // Abrupt crash-restart: kill the owned `velod` process abruptly using its pinned OS
        // handle (Windows `TerminateProcess`) / launch-verified identity (Unix `SIGKILL`),
        // then start fresh + `connect` and verify latch persists with ZERO venue dispatches!
        let pre_crash_status = env.run_velo_ok(&["status", "--environment", "testnet"]);
        let pre_crash_pid: u32 = extract_kv(&pre_crash_status, "PID")
            .expect("pre-crash velod PID")
            .parse()
            .expect("numeric pre-crash PID");
        let killed_pid = env.abrupt_kill_owned_daemon(Environment::Testnet);
        assert_eq!(
            killed_pid, pre_crash_pid,
            "abrupt crash must target the exact tracked testnet daemon PID"
        );
        assert_eq!(
            env.tracked_daemon_count(),
            0,
            "abruptly killed daemon handle must be retired immediately"
        );

        env.run_velo_ok(&["start", "--environment", "testnet", "-d"]);
        env.run_velo_ok(&["start", "--environment", "testnet", "--connect", "-d"]);

        let risk_after_restart = env.run_velo_ok(&["--environment", "testnet", "query risk"]);
        assert!(
            has_kv_row(&risk_after_restart, "Trading Pause", "On"),
            "nuke latch must persist across abrupt crash-restart:\n{risk_after_restart}"
        );
        let status_after_crash = env.run_velo_ok(&["--environment", "testnet", "query status"]);
        assert!(
            status_after_crash.contains("Halted for Manual Review")
                || status_after_crash.contains("true"),
            "query status must reflect persisted nuke latch after crash:\n{status_after_crash}"
        );
        let orders_before_latched_attempt = mock_state
            .actions()
            .into_iter()
            .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
            .count();
        let (_, _, still_latched_err) = env.run_velo_err(&[
            "--environment",
            "testnet",
            "limit buy 0.001 at 47000 for BTC",
        ]);
        assert!(
            still_latched_err.contains("risk_paused")
                || still_latched_err.to_lowercase().contains("paused"),
            "opening order must still fail closed after abrupt crash before explicit resume:\n{still_latched_err}"
        );
        let orders_after_latched_attempt = mock_state
            .actions()
            .into_iter()
            .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
            .count();
        assert_eq!(
            orders_after_latched_attempt, orders_before_latched_attempt,
            "latched opening order rejection must dispatch ZERO orders to venue"
        );

        // While the external orphan open order still rests on the venue, `resume` MUST fail closed
        // with `reconciliation_required` (`reason=orphan_open_orders`) and preserve `paused=true`.
        let (_, _, orphan_resume_err) = env.run_velo_err(&["--environment", "testnet", "resume"]);
        assert!(
            orphan_resume_err.contains("reconciliation_required")
                && orphan_resume_err.contains("reason=orphan_open_orders"),
            "resume must fail closed while external orphan open order remains on venue:\n{orphan_resume_err}"
        );
        let risk_still_paused = env.run_velo_ok(&["--environment", "testnet", "query risk"]);
        assert!(
            has_kv_row(&risk_still_paused, "Trading Pause", "On"),
            "rejected resume must preserve Trading Pause = On:\n{risk_still_paused}"
        );

        // Operator resolves the external open order during manual review, then explicit `resume`
        // reconciles zero orphans, unlatches cleanly, and restores opening orders.
        mock_state.open_orders.lock().unwrap().clear();
        let resume_out = env.run_velo_ok(&["--environment", "testnet", "resume"]);
        assert!(
            has_kv_row(&resume_out, "Trading Pause", "Off"),
            "resume must clear latch:\n{resume_out}"
        );
        let reopened = env.run_velo_ok(&[
            "--environment",
            "testnet",
            "limit buy 0.001 at 47000 for BTC",
        ]);
        let reopened_oid = extract_kv(&reopened, "Order ID").expect("reopened Order ID");
        env.run_velo_ok(&[
            "--environment",
            "testnet",
            &format!("cancel {reopened_oid} for BTC"),
        ]);

        env.run_velo_ok(&["stop", "--environment", "testnet"]);
    }

    // ------------------------------------------------------------------------
    // Part B: Backup Restore Epoch Guard — restore backup containing an active
    //         `smart_order_parents` row -> `owner_epoch` increments 1 -> 2 ->
    //         reconnect via real `velo`/`velod` -> pre-restore smart order halts
    //         fail-closed with ZERO child slices dispatched to mock venue!
    // ------------------------------------------------------------------------
    {
        let mock_state = MockVenueState::new();
        let (http_addr, ws_addr, _handles) = rt.block_on(async {
            let (h_addr, h_handle) = spawn_mock_http_server(Arc::clone(&mock_state)).await;
            let (w_addr, w_handle) = spawn_mock_ws_server(Arc::clone(&mock_state)).await;
            (h_addr, w_addr, (h_handle, w_handle))
        });

        let env = TestEnv::new("s5-restore", &[Environment::Testnet])
            .with_env("VELO_TESTNET_HTTP_URL", format!("http://{http_addr}"))
            .with_env("VELO_TESTNET_WS_URL", format!("ws://{ws_addr}/ws"))
            .with_env("HYPERLIQUID_TESTNET_PK", TEST_PRIVATE_KEY)
            .with_env("HYPERLIQUID_ACCOUNT_ADDRESS", TEST_ACCOUNT_ADDR);

        let db_path = intent_db_path_in(&env.data_dir, Environment::Testnet, Some(&env.namespace))
            .expect("resolve restore db path");
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let backup_path = env
            .data_dir
            .join("backups")
            .join("pre-restore-smart.sqlite3");
        fs::create_dir_all(backup_path.parent().unwrap()).unwrap();
        let account_id = AccountId::from("HYPERLIQUID-001");
        let pre_restore_parent_id = "ALGO-STEP10-RESTORE-1";

        // 1. Seed active smart_order_parents row at owner_epoch = 1 and take online backup.
        {
            let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id)
                .expect("open intent db");
            assert_eq!(db.owner_epoch(), 1);
            let parent = smart_orders::SmartOrderParent::new_local_twap(
                smart_orders::SmartOrderParams {
                    parent_id: pre_restore_parent_id.to_owned(),
                    account_id: account_id.to_string(),
                    instrument_id: "BTC-USD-PERP.HYPERLIQUID".to_owned(),
                    side: OrderSide::Buy,
                    reduce_only: false,
                    total_qty: Decimal::from_str_exact("0.010").unwrap(),
                    size_increment: Decimal::from_str_exact("0.001").unwrap(),
                    price_increment: Decimal::from_str_exact("1").unwrap(),
                    deadline_ms: Some(9_999_999_999_999),
                    price_bound: None,
                    owner_epoch: 1,
                    run_epoch: 1,
                    seed: 99,
                    now_ms: 1_700_000_000_000,
                },
                4,
                60_000,
            )
            .expect("build LocalTwap parent");
            let row =
                velo_storage::parent_to_persisted(&parent).expect("serialize smart order parent");
            db.upsert_smart_order_parent(&row).unwrap();
            db.flush_writes().unwrap();
            db.backup_to(&backup_path).expect("take online backup");
        }

        // 2. Restore backup via `VeloIntentDatabase::restore_from_backup` -> owner_epoch 1 -> 2,
        //    restored_requires_reconcile = true.
        let restore_receipt = VeloIntentDatabase::restore_from_backup(&backup_path, &db_path)
            .expect("restore backup");
        assert_eq!(restore_receipt.new_owner_epoch, 2);
        assert!(restore_receipt.restored_requires_reconcile);

        // 3. Inject startup reconciliation outage (`twapHistory` fails) so `restored_requires_reconcile`
        //    remains pending on connect, and verify BOTH order admission gating AND owner_epoch halt!
        mock_state
            .fail_twap_history_times
            .store(100, Ordering::SeqCst);

        env.run_velo_ok(&["start", "--environment", "testnet", "-d"]);
        env.run_velo_ok(&["start", "--environment", "testnet", "--connect", "-d"]);

        let status_after_restore = env.run_velo_ok(&["status", "--environment", "testnet"]);
        assert!(
            has_kv_row(&status_after_restore, "DB Owner Epoch", "2")
                && has_kv_row(&status_after_restore, "DB Schema", "v4/v4")
                && has_kv_row(&status_after_restore, "DB Integrity", "ok")
                && has_kv_row(&status_after_restore, "DB Restored Reconcile", "required"),
            "status after restore with pending reconciliation must report epoch 2 + reconcile required:\n{status_after_restore}"
        );

        let algos_after_restore =
            env.run_velo_ok(&["--environment", "testnet", "query algos for BTC"]);
        assert_eq!(
            extract_column_for_matching_row(&algos_after_restore, 0, pre_restore_parent_id, 4)
                .as_deref(),
            Some("halted"),
            "pre-restore smart order must halt fail-closed on owner_epoch bump:\n{algos_after_restore}"
        );

        // New opening order MUST fail closed (`reconciliation_required`) while restore reconcile is pending!
        let (_, _, reconcile_err) = env.run_velo_err(&[
            "--environment",
            "testnet",
            "limit buy 0.001 at 47000 for BTC",
        ]);
        assert!(
            reconcile_err.contains("reconciliation_required"),
            "opening order must fail closed while restore reconciliation is pending:\n{reconcile_err}"
        );

        // Assert ZERO order actions were dispatched to the mock venue (neither slices nor gated opening order)!
        let order_actions: Vec<_> = mock_state
            .actions()
            .into_iter()
            .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
            .collect();
        assert!(
            order_actions.is_empty(),
            "restored owner_epoch bump & pending reconcile must dispatch ZERO orders to venue, got: {order_actions:?}"
        );

        // 4. Allow reconciliation to succeed -> wait until restore reconciliation clears
        //    `DB Restored Reconcile: required`, then confirm a fresh opening order is admitted!
        mock_state
            .fail_twap_history_times
            .store(0, Ordering::SeqCst);
        wait_until(
            Duration::from_secs(15),
            "DB Restored Reconcile clears after mock outage resolves",
            || {
                let _ = env.run_velo(&["--environment", "testnet", "query twap"]);
                let status = env.run_velo_ok(&["status", "--environment", "testnet"]);
                (!has_kv_row(&status, "DB Restored Reconcile", "required")).then_some(())
            },
        );
        let post_reconcile_order = env.run_velo_ok(&[
            "--environment",
            "testnet",
            "limit buy 0.001 at 47000 for BTC",
        ]);
        let post_reconcile_oid = extract_kv(&post_reconcile_order, "Order ID")
            .expect("Order ID admitted after restore reconciliation completes");
        env.run_velo_ok(&[
            "--environment",
            "testnet",
            &format!("cancel {post_reconcile_oid} for BTC"),
        ]);
        let status_cleared = env.run_velo_ok(&["status", "--environment", "testnet"]);
        assert!(
            !has_kv_row(&status_cleared, "DB Restored Reconcile", "required"),
            "DB Restored Reconcile must clear after successful reconciliation:\n{status_cleared}"
        );

        env.run_velo_ok(&["stop", "--environment", "testnet"]);
    }
}

// ============================================================================
// Scenario 6 — Owned Daemon & `velo-runner` Process-Tree Teardown When IPC
// Shutdown Is Unavailable (Without Touching Sibling Unrelated Control Daemon)
// ============================================================================

fn list_staged_strategy_files(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name.starts_with("velo-strategy-") && name.ends_with(".ts")).then_some(name)
        })
        .collect()
}

#[test]
fn scenario_6_teardown_reaps_owned_daemon_and_runner_when_ipc_unavailable() {
    let mut env_a = TestEnv::new("s6-victim", &[Environment::Paper])
        .with_env("VELO_PAPER_SIM", "1")
        .with_env("VELO_PAPER_SIM_STATIC_QUOTES", "1");
    let env_b = TestEnv::new("s6-control", &[Environment::Paper])
        .with_env("VELO_PAPER_SIM", "1")
        .with_env("VELO_PAPER_SIM_STATIC_QUOTES", "1");

    // 0. Graceful stop retirement & unverified-PID safety checks:
    //    - Rejects unverified / wrong-image PIDs (e.g. current test runner PID).
    //    - Graceful `velo stop` immediately retires the tracked daemon handle so a later
    //      fallback teardown can never alias an already-stopped PID.
    assert!(
        !env_a.track_owned_daemon(Environment::Replay, std::process::id()),
        "teardown tracker must reject unverified / non-daemon PIDs"
    );
    assert_eq!(env_a.tracked_daemon_count(), 0);

    env_a.run_velo_ok(&["start", "--environment", "paper", "--offline", "-d"]);
    let first_pid = env_a
        .tracked_daemon_pid(Environment::Paper)
        .expect("initial paper daemon tracked after start");
    assert_eq!(env_a.tracked_daemon_count(), 1);
    env_a.run_velo_ok(&["stop", "--environment", "paper"]);
    assert_eq!(
        env_a.tracked_daemon_count(),
        0,
        "graceful `velo stop` must immediately retire tracked daemon handle (pid {first_pid})"
    );

    // 1. Restart victim `TestEnv` A with an active TS strategy (`velo-runner` child process)
    //    AND sibling unrelated control `TestEnv` B, verifying child `TEMP`/`TMP`/`TMPDIR`
    //    isolation keeps staged `velo-strategy-*.ts` strictly inside `env_a.tmp_dir`.
    let ambient_temp_dir = std::env::temp_dir();
    let ambient_staged_before = list_staged_strategy_files(&ambient_temp_dir);

    write_strategy(
        &env_a.work_dir,
        "keepalive_strat",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_quote() {},
});
"#,
    );

    env_a.run_velo_ok(&["start", "--environment", "paper", "--offline", "-d"]);
    let status_a = env_a.run_velo_ok(&["status", "--environment", "paper"]);
    let velod_a_pid: u32 = extract_kv(&status_a, "PID")
        .expect("victim velod PID")
        .parse()
        .expect("numeric victim velod PID");
    assert_eq!(
        env_a.tracked_daemon_pid(Environment::Paper),
        Some(velod_a_pid)
    );
    let velod_a_probe =
        proc_guard::OwnedProcHandle::capture_verified(velod_a_pid, &velod_bin(), &env_a.data_dir)
            .expect("capture verified probe handle for victim velod");
    assert!(velod_a_probe.is_alive());

    let workdir_a = env_a.work_dir.to_string_lossy().into_owned();
    let strat_out = env_a.run_velo_ok(&[
        "--environment",
        "paper",
        "--workdir",
        &workdir_a,
        "strat start keepalive_strat for btc",
    ]);
    let run_id = extract_column_for_matching_row(&strat_out, 0, "keepalive_strat", 2)
        .expect("keepalive_strat run_id");
    wait_until(Duration::from_secs(15), "keepalive_strat running", || {
        let out = env_a.run_velo_ok(&["--environment", "paper", &format!("strat status {run_id}")]);
        let state = extract_column_for_matching_row(&out, 2, &run_id, 4);
        (state.as_deref() == Some("running")).then_some(())
    });

    // Assert staged `velo-strategy-*.ts` landed inside `env_a.tmp_dir` and NOT ambient temp dir.
    let owned_staged = list_staged_strategy_files(&env_a.tmp_dir);
    assert!(
        !owned_staged.is_empty(),
        "expected staged velo-strategy-*.ts inside owned tmp dir {}",
        env_a.tmp_dir.display()
    );
    let ambient_staged_during = list_staged_strategy_files(&ambient_temp_dir);
    let leaked_ambient: Vec<_> = ambient_staged_during
        .difference(&ambient_staged_before)
        .cloned()
        .collect();
    assert!(
        leaked_ambient.is_empty(),
        "child staging must NOT write velo-strategy-*.ts to ambient temp dir {}: {leaked_ambient:?}",
        ambient_temp_dir.display()
    );

    // Discover child `velo-runner` PID strictly via `env_a`'s OwnedJob / VELO_DATA_DIR (no PowerShell).
    let runner_a_probes = wait_until(
        Duration::from_secs(10),
        "child velo-runner handle under victim velod",
        || {
            let probes: Vec<_> = env_a
                .child_pids_for_daemon(Environment::Paper)
                .into_iter()
                .filter_map(|rpid| {
                    proc_guard::OwnedProcHandle::capture_verified(
                        rpid,
                        &velo_runner_bin(),
                        &env_a.data_dir,
                    )
                })
                .collect();
            (!probes.is_empty()).then_some(probes)
        },
    );
    for probe in &runner_a_probes {
        assert!(
            probe.is_alive(),
            "expected child velo-runner PID {} alive before drop",
            probe.pid()
        );
    }
    let root_a_path = env_a.root_path();
    let tmp_a_path = env_a.tmp_dir.clone();

    // Start sibling unrelated control `TestEnv` B.
    env_b.run_velo_ok(&["start", "--environment", "paper", "--offline", "-d"]);
    let status_b_before = env_b.run_velo_ok(&["status", "--environment", "paper"]);
    let velod_b_pid: u32 = extract_kv(&status_b_before, "PID")
        .expect("control velod PID")
        .parse()
        .expect("numeric control velod PID");
    assert_ne!(velod_a_pid, velod_b_pid);
    let velod_b_probe =
        proc_guard::OwnedProcHandle::capture_verified(velod_b_pid, &velod_bin(), &env_b.data_dir)
            .expect("capture verified probe handle for sibling control velod");
    assert!(velod_b_probe.is_alive());

    // 2. Render A's IPC shutdown unreachable so graceful `velo stop` cannot reach A's daemon,
    //    then drop A and verify bounded fallback teardown reaps BOTH `velod_a` and its `velo-runner`
    //    child, cleans up A's TempDir & owned `tmp/` (including staged `velo-strategy-*.ts`),
    //    and leaves control `TestEnv` B completely untouched!
    env_a.namespace = next_namespace("s6-unreachable");
    let drop_start = Instant::now();
    drop(env_a);
    let drop_elapsed = drop_start.elapsed();
    assert!(
        drop_elapsed < Duration::from_secs(10),
        "TestEnv drop took too long when IPC unavailable: {drop_elapsed:?}"
    );

    assert!(
        !velod_a_probe.is_alive(),
        "victim velod PID {} must be dead after TestEnv drop",
        velod_a_probe.pid()
    );
    for probe in &runner_a_probes {
        assert!(
            !probe.is_alive(),
            "victim child velo-runner PID {} must be dead after TestEnv drop",
            probe.pid()
        );
    }
    assert!(
        !root_a_path.exists(),
        "victim TempDir {} must be removed after owned processes exit",
        root_a_path.display()
    );
    assert!(
        !tmp_a_path.exists(),
        "victim owned tmp dir {} (including staged velo-strategy-*.ts) must be removed",
        tmp_a_path.display()
    );
    let ambient_staged_after = list_staged_strategy_files(&ambient_temp_dir);
    let leaked_ambient_after: Vec<_> = ambient_staged_after
        .difference(&ambient_staged_before)
        .cloned()
        .collect();
    assert!(
        leaked_ambient_after.is_empty(),
        "ambient temp dir must have zero leaked velo-strategy-*.ts after forced teardown: {leaked_ambient_after:?}"
    );

    // Sibling unrelated control daemon B MUST still be alive and healthy!
    assert!(
        velod_b_probe.is_alive(),
        "sibling control velod PID {} must stay alive",
        velod_b_probe.pid()
    );
    let status_b_after = env_b.run_velo_ok(&["status", "--environment", "paper"]);
    assert!(
        has_kv_row(&status_b_after, "PID", &velod_b_pid.to_string())
            && has_kv_row(&status_b_after, "Status", "running"),
        "sibling control daemon must remain healthy:\n{status_b_after}"
    );
    let quote_b = env_b.run_velo_ok(&[
        "--environment",
        "paper",
        "--instrument",
        "BTC",
        "query quote",
    ]);
    assert!(quote_b.contains("50000"), "{quote_b}");

    env_b.run_velo_ok(&["stop", "--environment", "paper"]);
    assert_eq!(
        env_b.tracked_daemon_count(),
        0,
        "graceful stop of sibling control daemon must retire its tracked handle"
    );
    assert!(
        !velod_b_probe.is_alive(),
        "sibling control daemon must exit cleanly after graceful stop"
    );
}
