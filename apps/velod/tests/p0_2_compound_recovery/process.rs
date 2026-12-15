use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use nautilus_core::UUID4;
use tempfile::TempDir;
use velo_command::{
    data_dir::intent_db_path_in,
    ipc::{Endpoint, LocalClient, connect, read_frame, write_frame},
    protocol::{
        CommandError, ControlRequest, DaemonInfo, Environment, ExchangeResult, IpcRequest,
        RecoveryStatus, Reply, Request,
    },
};

use super::venue::Venue;

pub const WAIT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(20);
static NEXT_NAMESPACE: AtomicU32 = AtomicU32::new(0);

pub struct Case {
    root: TempDir,
    workdir: PathBuf,
    data_dir: PathBuf,
    namespace: String,
    fixture_key: String,
}

impl Case {
    pub fn new() -> Self {
        let root = tempfile::tempdir().expect("case directory");
        let workdir = root.path().join("work");
        let data_dir = root.path().join("data");
        fs::create_dir_all(workdir.join("strategies")).unwrap();
        fs::create_dir_all(data_dir.join("state")).unwrap();
        let namespace = format!(
            "p0-2-{}-{}",
            std::process::id(),
            NEXT_NAMESPACE.fetch_add(1, Ordering::Relaxed)
        );
        let fixture_key = format!("0x{}{}", UUID4::new(), UUID4::new()).replace('-', "");
        Self {
            root,
            workdir,
            data_dir,
            namespace,
            fixture_key,
        }
    }

    pub fn root(&self) -> &Path {
        self.root.path()
    }

    pub fn db_path(&self) -> PathBuf {
        intent_db_path_in(&self.data_dir, Environment::Testnet, Some(&self.namespace)).unwrap()
    }

    pub fn close_journal(&self) -> PathBuf {
        velo_command::data_dir::close_batch_journal_path_in(
            &self.data_dir,
            Environment::Testnet,
            Some(&self.namespace),
        )
        .unwrap()
    }

    /// Relay the CLI's requests to the owned daemon so the test can inspect the same
    /// bounded reply that the CLI renders without submitting a second close command.
    pub async fn close_all_via_cli(
        &self,
        daemon: &Daemon,
    ) -> (String, velo_command::protocol::CloseBatchResult) {
        use velo_command::ipc::{LocalListener, MAX_FRAME_BYTES};

        let namespace = format!("{}-cli", self.namespace);
        let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let cli = Path::new(env!("CARGO_BIN_EXE_velod"))
            .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
        let mut command = tokio::process::Command::new(cli);
        command
            .env_clear()
            .current_dir(&self.workdir)
            .env("VELO_DATA_DIR", &self.data_dir)
            .env("VELO_IPC_NAMESPACE", namespace)
            .env("HOME", self.root())
            .env("USERPROFILE", self.root())
            .args(["--environment", "testnet", "close all --account"])
            .kill_on_drop(true);
        for name in ["SystemRoot", "WINDIR", "XDG_RUNTIME_DIR"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        #[cfg(windows)]
        command.creation_flags(0x0800_0000); // CREATE_NO_WINDOW

        let mut output = Box::pin(command.output());
        let mut receipt = None;
        let result = loop {
            let mut client = tokio::select! {
                result = &mut output => break result.expect("build the workspace binaries before running the CLI test"),
                connection = listener.accept() => connection.unwrap(),
            };
            let Some(request) = read_frame(&mut client).await.unwrap() else {
                continue;
            };
            let reply = daemon.send(request).await.expect("owned daemon reply");
            write_frame(&mut client, &reply).await.unwrap();
            let bytes = serde_json::to_vec(&reply).unwrap().len();
            if let Reply::CommandResult { result, .. } = reply
                && let Some(ExchangeResult::CloseBatch(batch)) = result.exchange
            {
                assert!(bytes <= MAX_FRAME_BYTES);
                eprintln!("close all IPC payload: {bytes} bytes");
                assert!(receipt.replace(batch).is_none());
            }
        };
        let text = String::from_utf8(result.stdout).unwrap();
        assert_eq!(result.status.code(), Some(1), "{text} {:?}", result.stderr);
        (text, receipt.expect("close all IPC reply"))
    }

    pub fn strategy(&self, name: &str, source: &str) {
        fs::write(
            self.workdir.join("strategies").join(format!("{name}.ts")),
            source,
        )
        .unwrap();
    }

    pub async fn spawn(&self, venue: &Venue, args: &[&str]) -> Daemon {
        assert_eq!(
            option_env!("VELO_CI_LOOPBACK_ONLY"),
            Some("1"),
            "rebuild the test and velod with VELO_CI_LOOPBACK_ONLY=1"
        );
        let binary = Path::new(env!("CARGO_BIN_EXE_velod"));
        let runner = binary.with_file_name(format!("velo-runner{}", std::env::consts::EXE_SUFFIX));
        let mut command = Command::new(binary);
        command
            .env_clear()
            .current_dir(&self.workdir)
            .args(["--environment", "testnet"])
            .args(args)
            .env("VELO_DATA_DIR", &self.data_dir)
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("VELO_RUNNER", runner)
            .env("HOME", self.root())
            .env("USERPROFILE", self.root())
            .env("APPDATA", self.root())
            .env("LOCALAPPDATA", self.root())
            .env("TMPDIR", self.root())
            .env("TMP", self.root())
            .env("TEMP", self.root())
            .env("VELO_TESTNET_HTTP_URL", venue.http_url())
            .env("VELO_TESTNET_WS_URL", venue.ws_url())
            .env("HYPERLIQUID_TESTNET_PK", &self.fixture_key)
            .env("HYPERLIQUID_ACCOUNT_ADDRESS", super::venue::ACCOUNT)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            for name in ["SystemRoot", "WINDIR"] {
                if let Some(value) = std::env::var_os(name) {
                    command.env(name, value);
                }
            }
            command.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
            if let Some(value) = std::env::var_os("XDG_RUNTIME_DIR") {
                command.env("XDG_RUNTIME_DIR", value);
            }
        }
        let endpoint = Endpoint::with_namespace(Environment::Testnet, &self.namespace).unwrap();
        let daemon = Daemon {
            child: command.spawn().expect("spawn owned velod"),
            #[cfg(windows)]
            job: None,
            #[cfg(unix)]
            group_reaped: false,
            endpoint,
            workdir: self.workdir.clone(),
        };
        #[cfg(windows)]
        let daemon = {
            let mut daemon = daemon;
            daemon.job =
                Some(windows_job::Job::attach(&daemon.child).expect("isolate owned velod in job"));
            daemon
        };
        let pid = daemon.child.id();
        eprintln!("started owned velod process {pid}");
        until("owned velod read-only IPC", || async {
            match daemon.try_info().await {
                Some(info) => {
                    assert_eq!(info.pid, pid);
                    assert!(!info.execute_enabled);
                    Some(())
                }
                None => None,
            }
        })
        .await;
        daemon
    }
}

pub async fn until<T>(name: &str, mut probe: impl AsyncFnMut() -> Option<T>) -> T {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(value) = probe().await {
                return value;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {name}"))
}

pub struct Daemon {
    child: Child,
    #[cfg(windows)]
    job: Option<windows_job::Job>,
    #[cfg(unix)]
    group_reaped: bool,
    endpoint: Endpoint,
    workdir: PathBuf,
}

impl Daemon {
    async fn send(&self, req: IpcRequest) -> Option<Reply> {
        tokio::time::timeout(WAIT, async {
            let mut conn = connect(&self.endpoint).await.ok()?;
            write_frame(&mut conn, &req.with_reply_fragments())
                .await
                .ok()?;
            velo_command::ipc::read_reply(&mut conn)
                .await
                .inspect_err(|e| eprintln!("read reply failed: {e}"))
                .ok()
                .flatten()
        })
        .await
        .expect("deadline for owned daemon IPC")
    }

    async fn try_info(&self) -> Option<DaemonInfo> {
        match self
            .send(IpcRequest::Control(ControlRequest::DaemonInfo))
            .await?
        {
            Reply::DaemonInfo { info } => Some(info),
            response => panic!("unexpected daemon info response: {response:?}"),
        }
    }

    pub async fn info(&self) -> DaemonInfo {
        self.try_info().await.expect("owned daemon info")
    }

    pub async fn begin(&self, expression: &str) -> LocalClient {
        tokio::time::timeout(WAIT, async {
            let mut conn = connect(&self.endpoint).await.expect("owned daemon IPC");
            write_frame(&mut conn, &self.request(expression).with_reply_fragments())
                .await
                .expect("send owned daemon command");
            conn
        })
        .await
        .expect("deadline to send owned daemon command")
    }

    fn request(&self, expression: &str) -> IpcRequest {
        IpcRequest::Command(Request {
            expression: expression.to_owned(),
            instrument: Some("BTC".into()),
            workdir: Some(self.workdir.clone()),
        })
    }

    pub async fn command(&self, expression: &str) -> Result<Option<ExchangeResult>, CommandError> {
        Self::result(expression, self.send(self.request(expression)).await)
    }

    /// Issue a real account-wide request, with no implicit BTC session.
    pub async fn account_command(
        &self,
        expression: &str,
    ) -> Result<Option<ExchangeResult>, CommandError> {
        let request = IpcRequest::Command(Request {
            expression: expression.to_owned(),
            instrument: None,
            workdir: Some(self.workdir.clone()),
        });
        Self::result(expression, self.send(request).await)
    }

    pub async fn finish(
        expression: &str,
        conn: LocalClient,
    ) -> Result<Option<ExchangeResult>, CommandError> {
        Self::finish_with_timeout(expression, conn, WAIT).await
    }

    pub async fn finish_with_timeout(
        expression: &str,
        mut conn: LocalClient,
        deadline: Duration,
    ) -> Result<Option<ExchangeResult>, CommandError> {
        let response = tokio::time::timeout(deadline, velo_command::ipc::read_reply(&mut conn))
            .await
            .expect("command reply deadline")
            .expect("command frame");
        Self::result(expression, response)
    }

    fn result(
        expression: &str,
        response: Option<Reply>,
    ) -> Result<Option<ExchangeResult>, CommandError> {
        match response {
            Some(Reply::CommandResult { result, .. }) => Ok(result.exchange),
            Some(Reply::CommandError { error }) => Err(error),
            response => panic!("unexpected reply to `{expression}`: {response:?}"),
        }
    }

    pub async fn status(&self) -> RecoveryStatus {
        match self
            .command("query status")
            .await
            .expect("query recovery status")
        {
            Some(ExchangeResult::RecoveryStatus(status)) => status,
            other => panic!("unexpected recovery status: {other:?}"),
        }
    }

    pub fn crash(mut self) {
        #[cfg(windows)]
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "daemon {} exited before injection",
            self.child.id()
        );
        self.reap().expect("kill and reap owned daemon tree");
        let status = self
            .child
            .try_wait()
            .unwrap()
            .expect("reaped daemon exit status");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                status.signal(),
                Some(9),
                "daemon exited before injected SIGKILL"
            );
        }
        #[cfg(windows)]
        assert!(!status.success());
    }

    fn reap(&mut self) -> std::io::Result<()> {
        let pid = self.child.id();
        #[cfg(unix)]
        if !std::mem::replace(&mut self.group_reaped, true) {
            unsafe extern "C" {
                fn kill(pid: i32, sig: i32) -> i32;
            }
            let group = i32::try_from(pid).expect("spawned POSIX process group ID");
            // The child created this process group at spawn. Signal it before reaping the
            // leader, so the kernel cannot recycle that ID into a different process group.
            let result = unsafe { kill(-group, 9) }; // SIGKILL
            if result == -1 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(3) {
                    // ESRCH: the owned group already exited.
                    return Err(error);
                }
            }
        }
        let was_running = self.child.try_wait()?.is_none();
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            job.terminate()?;
        }
        #[cfg(windows)]
        if self.child.try_wait()?.is_none() {
            self.child.kill()?;
        }
        self.child.wait()?;
        if was_running {
            eprintln!("reaped owned velod process {pid}");
        }
        Ok(())
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Err(err) = self.reap() {
            eprintln!("owned velod cleanup failed: {err}");
            if !std::thread::panicking() {
                panic!("reap owned velod: {err}");
            }
        }
    }
}

#[cfg(windows)]
mod windows_job {
    use std::{ffi::c_void, io, os::windows::io::AsRawHandle, process::Child, ptr};

    type Handle = *mut c_void;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateJobObjectW(attrs: *const c_void, name: *const u16) -> Handle;
        fn AssignProcessToJobObject(job: Handle, process: Handle) -> i32;
        fn SetInformationJobObject(job: Handle, class: u32, info: *const c_void, size: u32) -> i32;
        fn TerminateJobObject(job: Handle, code: u32) -> i32;
        fn QueryInformationJobObject(
            job: Handle,
            class: u32,
            info: *mut c_void,
            size: u32,
            written: *mut u32,
        ) -> i32;
        fn CloseHandle(handle: Handle) -> i32;
    }

    #[derive(Default)]
    #[repr(C)]
    struct Accounting {
        total_user_time: i64,
        total_kernel_time: i64,
        period_user_time: i64,
        period_kernel_time: i64,
        total_page_faults: u32,
        total_processes: u32,
        active_processes: u32,
        terminated_processes: u32,
    }

    #[derive(Default)]
    #[repr(C)]
    struct BasicLimits {
        process_user_time: i64,
        job_user_time: i64,
        flags: u32,
        min_working_set: usize,
        max_working_set: usize,
        active_process_limit: u32,
        affinity: usize,
        priority_class: u32,
        scheduling_class: u32,
    }

    #[derive(Default)]
    #[repr(C)]
    struct ExtendedLimits {
        basic: BasicLimits,
        io_counters: [u64; 6],
        process_memory_limit: usize,
        job_memory_limit: usize,
        peak_process_memory: usize,
        peak_job_memory: usize,
    }

    pub struct Job(Handle);

    impl Job {
        pub fn attach(child: &Child) -> io::Result<Self> {
            // An unnamed job receives only the handle from our own spawn before strategy IPC.
            let handle = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }
            let job = Self(handle);
            let limits = ExtendedLimits {
                basic: BasicLimits {
                    flags: 0x2000,
                    ..BasicLimits::default()
                }, // KILL_ON_JOB_CLOSE
                ..ExtendedLimits::default()
            };
            // JobObjectExtendedLimitInformation. The kernel also cleans up if libtest is killed.
            check(unsafe {
                SetInformationJobObject(
                    job.0,
                    9,
                    ptr::from_ref(&limits).cast(),
                    size_of::<ExtendedLimits>() as u32,
                )
            })?;
            check(unsafe { AssignProcessToJobObject(job.0, child.as_raw_handle()) })?;
            Ok(job)
        }

        pub fn terminate(&self) -> io::Result<()> {
            check(unsafe { TerminateJobObject(self.0, 1) })?;
            let deadline = std::time::Instant::now() + super::WAIT;
            loop {
                let mut info = Accounting::default();
                // JobObjectBasicAccountingInformation, using its exact C layout.
                check(unsafe {
                    QueryInformationJobObject(
                        self.0,
                        1,
                        ptr::from_mut(&mut info).cast(),
                        size_of::<Accounting>() as u32,
                        ptr::null_mut(),
                    )
                })?;
                if info.active_processes == 0 {
                    return Ok(());
                }
                if std::time::Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "owned job still has active processes",
                    ));
                }
                std::thread::sleep(super::POLL);
            }
        }
    }

    impl Drop for Job {
        fn drop(&mut self) {
            unsafe { CloseHandle(self.0) };
        }
    }

    fn check(result: i32) -> io::Result<()> {
        if result == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}
