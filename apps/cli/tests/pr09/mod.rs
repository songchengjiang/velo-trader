// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! A real TLS frontend with a frame-aware relay to one private Paper daemon.
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use velo_command::{
    ipc::{self, Endpoint, read_frame, write_frame},
    protocol::{ENGINE_PARITY_VERSION, Environment, IPC_SCHEMA_VERSION},
};
use velo_remote::gateway_stub::{GatewaySession, LoopbackGatewayServer};

pub const BIND: &str = "--bind signal=ETH,exec=BTC";
pub const WAIT: Duration = Duration::from_secs(60);

pub fn sha(bytes: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Default, Clone, Copy, PartialEq, Debug)]
pub enum Fault {
    #[default]
    Clean,
    Schema,
    Engine,
    Sdk,
    Code,
    Map,
    Sandbox,
    WidePage,
}
impl Fault {
    pub fn drift(self, info: &mut Value) {
        match self {
            Self::Schema => info["ipc_schema_version"] = json!(IPC_SCHEMA_VERSION + 1),
            Self::Engine => info["engine_parity_version"] = json!(ENGINE_PARITY_VERSION + 1),
            Self::Sdk => info["sdk_sha256"] = json!("a".repeat(64)),
            _ => {}
        }
    }
}

#[derive(Default)]
pub struct Trace {
    pub fault: Fault,
    pub payload_drift: Fault,
    pub infos: usize,
    pub calls: Vec<String>,
    pub starts: Vec<Value>,
    pub pages: Vec<usize>,
}

async fn relay(mut session: GatewaySession, endpoint: Arc<Endpoint>, trace: Arc<Mutex<Trace>>) {
    if session.handshake.environment != Environment::Paper {
        return;
    }
    let mut backend = ipc::connect(&endpoint).await.unwrap();
    while let Ok(Some(mut request)) = read_frame::<_, Value>(&mut session.stream).await {
        let fault = trace.lock().unwrap().fault;
        if let Some(cmd) = request.get_mut("command") {
            let name = format!(
                "{}.{}",
                cmd["kind"].as_str().unwrap(),
                cmd["cmd"]["op"].as_str().unwrap()
            );
            let mut t = trace.lock().unwrap();
            if name == "strat.start" {
                let mut drift = Value::Object(Default::default());
                t.payload_drift.drift(&mut drift);
                for (key, value) in drift.as_object().unwrap() {
                    cmd["cmd"][format!("expected_{key}")] = value.clone();
                }
            }
            if name == "strat.deploy" {
                let p = &mut cmd["cmd"]["payload"];
                t.payload_drift.drift(p);
                match fault {
                    Fault::Code => p["bundle_sha256"] = json!("0".repeat(64)),
                    Fault::Map => p["sourcemap_sha256"] = json!("0".repeat(64)),
                    Fault::Sandbox => {
                        let code = format!("{}\nvoid process;\n", p["code"].as_str().unwrap());
                        p["bundle_sha256"] = json!(sha(&code));
                        p["code"] = json!(code);
                    }
                    _ => {}
                }
            }
            if name.ends_with(".logs") && fault == Fault::WidePage {
                cmd["cmd"]["limit"] = json!(10000);
            }
            if name == "strat.start" {
                t.starts.push(request.clone());
            }
            t.calls.push(name);
        }
        write_frame(&mut backend, &request).await.unwrap();
        let Some(mut reply) = read_frame::<_, Value>(&mut backend).await.unwrap() else {
            return;
        };
        if let Some(info) = reply.get_mut("info") {
            trace.lock().unwrap().infos += 1;
            fault.drift(info);
        }
        if let Some(rows) = reply
            .pointer("/result/exchange/data/entries")
            .and_then(Value::as_array)
        {
            trace.lock().unwrap().pages.push(rows.len());
        }
        if write_frame(&mut session.stream, &reply).await.is_err() {
            return;
        }
    }
}

// CLI stdout can be larger than an OS pipe. Keep the deadline independent of
// output volume and ensure a failed assertion cannot orphan a child.
pub struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Process {
    pub fn running(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }
    pub fn finish(&mut self) -> bool {
        let deadline = Instant::now() + WAIT;
        while self.running() {
            assert!(Instant::now() < deadline, "private child timed out");
            thread::sleep(Duration::from_millis(20));
        }
        self.0.wait().unwrap().success()
    }
}

fn binary(name: &str) -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_velo"))
        .with_file_name(format!("{name}{}", std::env::consts::EXE_SUFFIX))
}

pub struct Lab {
    paper: Option<Process>,
    historical: Option<Process>,
    server: LoopbackGatewayServer,
    token: String,
    pub trace: Arc<Mutex<Trace>>,
    pub client: PathBuf,
    pub remote: PathBuf,
    pub ns: String,
    root: TempDir,
}

pub async fn scenario(case: fn(&mut Lab)) {
    let root = tempfile::tempdir().unwrap();
    let mut random = [0; 32];
    rustls::crypto::aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut random)
        .unwrap();
    let token = format!("velo_pat_{}", sha(random));
    let ns = format!("pr09-{}-{}", std::process::id(), &sha(&token)[..12]);
    let endpoint = Arc::new(Endpoint::with_namespace(Environment::Paper, &ns).unwrap());
    let trace = Arc::new(Mutex::new(Trace::default()));
    let log = trace.clone();
    let server = LoopbackGatewayServer::start(token.clone(), move |s| {
        relay(s, endpoint.clone(), log.clone())
    })
    .await
    .unwrap();
    let client = root.path().join("client");
    let remote = root.path().join("server");
    fs::create_dir_all(&client).unwrap();
    fs::create_dir_all(&remote).unwrap();
    fs::write(client.join("ca.pem"), server.ca_cert_pem()).unwrap();
    let mut lab = Lab {
        root,
        client,
        remote,
        token,
        ns,
        server,
        trace,
        paper: None,
        historical: None,
    };
    tokio::task::spawn_blocking(move || {
        lab.login();
        case(&mut lab);
        assert!(!lab.client.join("data/artifacts").exists());
        assert!(!lab.client.join("data/logs/strategies").exists());
    })
    .await
    .unwrap();
}

impl Lab {
    pub fn path(&self) -> &Path {
        self.root.path()
    }
    pub fn artifacts(&self) -> PathBuf {
        self.remote.join("data/artifacts")
    }
    pub fn fault(&self, fault: Fault) {
        *self.trace.lock().unwrap() = Trace {
            fault,
            ..Default::default()
        };
    }
    fn process(&self, name: &str, remote: bool) -> Command {
        let dir = if remote { &self.remote } else { &self.client };
        let mut cmd = Command::new(binary(name));
        cmd.current_dir(dir)
            .env_clear()
            .stdin(Stdio::null())
            .env(
                "VELO_IPC_NAMESPACE",
                if remote {
                    self.ns.clone()
                } else {
                    format!("{}-cli", self.ns)
                },
            )
            .env("VELO_DATA_DIR", dir.join("data"))
            .env("VELO_ALIASES_FILE", dir.join("aliases.json"))
            .env("VELO_CI_LOOPBACK_ONLY", "1")
            .env("CARGO_NET_OFFLINE", "true")
            .env("VELO_DAEMON_BIN", dir.join("no-autostart"))
            .env("VELO_VELOT_BIN", binary("velot"));
        for key in [
            "SystemRoot",
            "SystemDrive",
            "WINDIR",
            "TEMP",
            "TMP",
            "TMPDIR",
            "XDG_RUNTIME_DIR",
            "HOME",
            "USERPROFILE",
            "LOCALAPPDATA",
        ] {
            if let Some(value) = std::env::var_os(key) {
                cmd.env(key, value);
            }
        }
        cmd
    }
    pub fn cloud(&self) -> Command {
        let mut cmd = self.process("velo", false);
        cmd.args([
            "--target",
            "cloud",
            "--environment",
            "paper",
            "--no-autostart",
        ]);
        cmd
    }
    pub fn direct_paper(&self) -> Command {
        let mut cmd = self.process("velo", true);
        cmd.current_dir(&self.client);
        cmd
    }
    pub fn local(&self) -> Command {
        self.process("velo", false)
    }
    pub fn execute(&self, cmd: &mut Command, input: &str) -> Value {
        let mut stdout = tempfile::tempfile().unwrap();
        let mut stderr = tempfile::tempfile().unwrap();
        let mut child = Process(
            cmd.stdin(Stdio::piped())
                .stdout(stdout.try_clone().unwrap())
                .stderr(stderr.try_clone().unwrap())
                .spawn()
                .unwrap(),
        );
        child
            .0
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let success = child.finish();
        let read = |file: &mut File| {
            file.rewind().unwrap();
            let mut text = String::new();
            file.read_to_string(&mut text).unwrap();
            assert!(
                !text.contains(&self.token),
                "CLI leaked authentication token"
            );
            text
        };
        let out = read(&mut stdout);
        let err = read(&mut stderr);
        let row: Value = serde_json::from_str(&out)
            .unwrap_or_else(|_| panic!("expected one JSON envelope: {out} {err}"));
        assert_eq!(row["schema_version"], 1);
        // Lifecycle status may return a negative probe while starting up.
        if row["command"] != "status" {
            assert_eq!(row["ok"], success, "{row} {err}");
        }
        row
    }
    fn login(&self) {
        let mut cmd = self.local();
        cmd.args([
            "--json",
            "auth",
            "login",
            "--token-stdin",
            "--profile",
            "pr09",
            "--endpoint",
            &self.server.endpoint(),
            "--ca-cert",
            "ca.pem",
        ]);
        let row = self.execute(&mut cmd, &format!("{}\n", self.token));
        assert_eq!(row["data"]["authenticated"], true);
    }
    pub fn top(&self, args: &[&str]) -> Value {
        self.execute(self.cloud().arg("--json").args(args), "")
    }
    pub fn session(&self, line: &str) -> Value {
        self.execute(
            self.cloud().args(["--json", "--stdin"]),
            &format!("{line}\n"),
        )
    }
    pub fn launch(&mut self, env: &str, feed: bool) {
        let remote = env == "paper";
        let mut cmd = self.process(if remote { "velod" } else { "velot" }, remote);
        if remote {
            assert!(self.paper.is_none());
            cmd.args(["--environment", "paper", "--offline"])
                .env("VELO_PAPER_SIM", "1");
            if feed {
                cmd.env("VELO_PAPER_SIM_FEED", self.remote.join("feed.json"));
            }
        } else {
            assert_eq!(env, "backtest");
            assert!(self.historical.is_none());
            cmd.arg("serve");
        }
        let out = File::create(self.path().join(format!("{env}.events"))).unwrap();
        let mut child = Process(cmd.stdout(out).spawn().unwrap());
        let deadline = Instant::now() + WAIT;
        loop {
            let status = self.execute(
                self.process("velo", remote)
                    .args(["status", "--environment", env, "--json"]),
                "",
            );
            if status["data"]["running"] == true {
                assert_eq!(status["data"]["pid"], child.0.id());
                break;
            }
            assert!(
                child.running() && Instant::now() < deadline,
                "{env}: {status}"
            );
            thread::sleep(Duration::from_millis(40));
        }
        if remote {
            self.paper = Some(child)
        } else {
            self.historical = Some(child)
        }
    }
    pub fn restart(&mut self) {
        let mut child = self.paper.take().unwrap();
        assert!(child.running());
        ok(self.execute(
            self.process("velo", true)
                .args(["stop", "--environment", "paper", "--json"]),
            "",
        ));
        assert!(child.finish());
        self.launch("paper", false);
    }
    pub fn complete(&mut self, frames: usize) -> Value {
        let deadline = Instant::now() + WAIT;
        loop {
            let events = fs::read_to_string(self.path().join("paper.events")).unwrap();
            if let Some(event) = events
                .lines()
                .filter_map(|s| serde_json::from_str::<Value>(s).ok())
                .find(|e| e["event"] == "paper_sim_feed_complete")
            {
                assert_eq!(event["frames"], frames);
                return event;
            }
            assert!(
                self.paper.as_mut().unwrap().running() && Instant::now() < deadline,
                "feed timeout: {events}"
            );
            thread::sleep(Duration::from_millis(25));
        }
    }
    pub fn follow(&self, run: &str) -> Process {
        Process(
            self.cloud()
                .args(["strat", "logs", run, "--tail", "1", "-f"])
                .stdout(File::create(self.path().join("follow.txt")).unwrap())
                .spawn()
                .unwrap(),
        )
    }
}

#[track_caller]
pub fn ok(mut row: Value) -> Value {
    assert_eq!(row["ok"], true, "{row}");
    if let Some(data) = row.pointer_mut("/data/exchange/data") {
        data.take()
    } else {
        row["data"].take()
    }
}
#[track_caller]
pub fn rejected(row: &Value, code: &str) {
    assert_eq!(row["ok"], false, "{row}");
    assert_eq!(row["error"]["code"], code, "{row}");
    assert_eq!(row["error"]["retryable"], false, "{row}");
}
