//! Black-box contract for the non-backtest CLI. All IPC uses a private namespace.
#[path = "json_envelope/cancel.rs"]
mod cancel;

use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    process::{Command, Output, Stdio},
    time::Duration,
};
use velo_command::{
    command::Command as TradingCommand,
    ipc::{Endpoint, LocalListener, namespace_hash, read_frame, write_frame},
    protocol::{
        CancelBatchResult, CloseBatchResult, CloseBatchSummary, CommandError, CommandResult,
        ControlRequest, DaemonInfo, Environment, ExchangeResult, IpcRequest, Reply,
    },
};

struct Fixture {
    dir: tempfile::TempDir,
    namespace: String,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            namespace: format!("json-{name}-{}", std::process::id()),
        }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cli = Command::new(env!("CARGO_BIN_EXE_velo"));
        cli.current_dir(self.dir.path())
            .env("VELO_CI_LOOPBACK_ONLY", "1")
            .env("VELO_DAEMON_BIN", self.dir.path().join("missing"))
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("VELO_DATA_DIR", self.dir.path().join("data"))
            .env("VELO_ALIASES_FILE", self.dir.path().join("aliases.json"))
            .args(args);
        cli
    }

    fn one(&self, args: &[&str], status: i32) -> Value {
        let mut rows = decode(self.command(args).output().unwrap(), status);
        assert_eq!(rows.len(), 1, "{args:?}: {rows:?}");
        let row = rows.pop().unwrap();
        assert_eq!(row["ok"], status == 0, "{row}");
        row
    }

    fn batch(&self, env: &str, input: impl AsRef<[u8]>, status: i32) -> Vec<Value> {
        self.batch_in(self.dir.path(), env, input, status)
    }

    fn batch_in(
        &self,
        cwd: &std::path::Path,
        env: &str,
        input: impl AsRef<[u8]>,
        status: i32,
    ) -> Vec<Value> {
        let mut child = self
            .command(&["--environment", env, "--no-autostart", "--stdin", "--json"])
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_ref())
            .unwrap();
        decode(child.wait_with_output().unwrap(), status)
    }
}

fn decode(output: Output, status: i32) -> Vec<Value> {
    assert_eq!(output.status.code(), Some(status), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert!(output.stdout.is_empty() || output.stdout.ends_with(b"\n"));
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value =
                serde_json::from_str(line).unwrap_or_else(|err| panic!("{line}: {err}"));
            assert!(line.starts_with('{') && line.ends_with('}'));
            assert_eq!(row["schema_version"], 1);
            assert!(row["command"].is_string());
            if row["ok"].as_bool().unwrap() {
                assert!(
                    row.get("data").is_some() && row.get("error").is_none(),
                    "{row}"
                );
            } else {
                for key in ["code", "message", "category"] {
                    assert!(row["error"][key].is_string(), "{row}");
                }
                assert!(row["error"]["retryable"].is_boolean());
            }
            row
        })
        .collect()
}

#[test]
fn flags_help_and_top_level_rejections_do_not_launch() {
    let f = Fixture::new("flags");
    for args in [
        &["--json", "strat", "start", "demo"][..],
        &["strat", "list", "--json"],
        &["strat status --json"],
        &["--json", "strat", "logs", "demo", "-f"],
        &["strat", "status", "--watch", "--json"],
        &["--json", "--execute"],
        &["start", "--connect", "--json"],
        &["--workdir", "bad", "--json"],
        &["--json", "--environment", "bad", "status"],
        &["--json", "query", "bad"],
        &["--json", "data", "pull"],
        &["data", "ls", "--source", "bad", "--json"],
        &["strat", "test", "--timeout-ms", "0", "--json"],
    ] {
        let error = &f.one(args, 2)["error"];
        assert_eq!(error["category"], "invalid_input", "{args:?}");
        if args.contains(&"-f") || args.contains(&"--watch") {
            assert_eq!(error["code"], "interactive_only");
        }
    }
    for args in [
        &["--json", "--help"][..],
        &["--json", "query", "balance", "-h"],
        &["data", "ls", "--json", "--help"],
        &["strat", "build", "--help", "--json"],
        &["--json", "strat", "logs", "--help"],
        &["--json", "query", "bad", "--help"],
        &["--json", "-V"],
        &["--version", "--json"],
    ] {
        let out = f.command(args).output().unwrap();
        assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
        assert!(!out.stdout.is_empty() && !out.stdout.starts_with(b"{"));
    }
    // A literal flag after the separator must not activate JSON mode.
    let literal = f
        .command(&["query", "order", "--", "--json"])
        .arg("--extra")
        .output()
        .unwrap();
    assert!(!literal.status.success() && literal.stdout.is_empty() && !literal.stderr.is_empty());
    assert!(!f.dir.path().join("data").exists());
}

#[test]
fn help_after_splitting_and_literal_switches_after_a_separator() {
    let f = Fixture::new("literal");
    let help = f
        .command(&["--no-autostart", "query", "bad", "--help", "--json"])
        .output()
        .unwrap();
    assert_eq!(help.status.code(), Some(0));
    assert!(help.stderr.is_empty() && help.stdout.starts_with(b"Velo"));
    for args in [
        &["--no-autostart", "query bad --help --json"][..],
        &["--json", "--no-autostart", "query bad --help"],
        &["--no-autostart", "query bad -h --json"],
    ] {
        let quoted = f.command(args).output().unwrap();
        assert_eq!(quoted, help, "{args:?}");
    }
    for tail in [
        &["query", "balance", "--version"][..],
        &["query", "balance", "--help"],
        &["query", "balance", "--help", "--"],
        &["--", "query", "balance", "--version"],
        &["query balance --help --json"],
        &["query", "balance", "--json"],
    ] {
        let mut args = vec!["--json", "--no-autostart", "--"];
        args.extend_from_slice(tail);
        let row = f.one(&args, 2);
        assert_eq!(row["error"]["code"], "invalid_command", "{args:?}");
        assert_eq!(row["error"]["category"], "invalid_input");
    }
    let literal = f
        .command(&["--no-autostart", "--", "query balance --json"])
        .output()
        .unwrap();
    assert_eq!(literal.status.code(), Some(2));
    assert!(literal.stdout.is_empty() && !literal.stderr.is_empty());
}

#[test]
fn invalid_utf8_is_one_failed_line_even_without_a_final_newline() {
    let f = Fixture::new("utf8");
    let rows = f.batch("paper", b"strat list\n\xff\nstrat list\nquit\n", 1);
    assert_eq!(rows.len(), 3);
    for row in [&rows[0], &rows[2]] {
        assert_eq!(row["command"], "strat.list");
        assert_eq!(row["ok"], true);
    }
    assert_eq!(rows[1]["environment"], "paper");
    assert_eq!(rows[1]["ok"], false);
    assert_eq!(rows[1]["error"]["code"], "invalid_input");
    assert_eq!(rows[1]["error"]["category"], "invalid_input");
    assert_eq!(rows[1]["error"]["retryable"], false);
    let partial = f.batch("paper", b"strat list\r\nstrat list\n\xc3", 1);
    assert_eq!(partial, [rows[0].clone(), rows[2].clone(), rows[1].clone()]);
}

#[test]
fn invalid_explicit_paths_and_an_absent_test_directory_are_distinct() {
    let f = Fixture::new("paths");
    f.one(&["strat", "init", "demo", "--json"], 0);
    f.one(&["strat", "init", "sibling", "--json"], 0);
    let root = f.dir.path().join("demo");
    let outside = f.dir.path().join("outside.test.ts");
    fs::write(&outside, "// no owning project").unwrap();
    let test_file = |path: &str, status| {
        let output = f
            .command(&["strat", "test", path, "--json"])
            .current_dir(&root)
            .env_remove("VELO_DAEMON_BIN")
            .output()
            .unwrap();
        let mut rows = decode(output, status);
        assert_eq!(rows.len(), 1, "{path}: {rows:?}");
        let row = rows.pop().unwrap();
        assert_eq!(row["command"], "strat.test");
        assert_eq!(row["ok"], status == 0);
        row
    };
    let invalid_file = |row: &Value| {
        assert_eq!(row["command"], "strat.test");
        assert_eq!(row["ok"], false);
        assert_eq!(row["error"]["code"], "invalid_input");
        assert_eq!(row["error"]["category"], "invalid_input");
        assert_eq!(row["error"]["retryable"], false);
    };
    fs::create_dir(root.join("dir.test.ts")).unwrap();
    for path in [
        "missing.test.ts",
        "demo/dir.test.ts",
        "demo/../outside.test.ts",
    ] {
        invalid_file(&f.one(&["strat", "test", path, "--json"], 2));
    }
    for path in ["../outside.test.ts", outside.to_str().unwrap()] {
        invalid_file(&test_file(path, 2));
    }
    let rows = f.batch_in(
        &root,
        "paper",
        "strat test ../outside.test.ts\nstrat list .\nquit\n",
        1,
    );
    assert_eq!(rows.len(), 2);
    invalid_file(&rows[0]);
    assert_eq!(rows[1]["command"], "strat.list");
    assert_eq!(rows[1]["ok"], true);

    let sibling = "../sibling/tests/strategy.test.ts";
    for path in [sibling, "tests/../tests/strategy.test.ts"] {
        let row = test_file(path, 0);
        assert_eq!(row["data"]["passed"], 2);
        assert_eq!(row["data"]["failed"], 0);
        assert_eq!(row["data"]["tests"][0]["file"], "tests/strategy.test.ts");
    }
    let implicit = f.one(&["strat", "test", "--json"], 1);
    assert_eq!(implicit["error"]["code"], "ERR_NOT_IN_STRATEGY_PROJECT");
    assert_eq!(implicit["error"]["category"], "strategy_error");
    for (path, code) in [
        ("src", "ERR_EXPECTED_PROJECT_ROOT"),
        ("demo.velo.mjs", "ERR_BUNDLE_FILE_NOT_ACCEPTED"),
    ] {
        let row = test_file(path, 1);
        assert_eq!(row["error"]["code"], code);
        assert_eq!(row["error"]["category"], "strategy_error");
    }
    let rows = f.batch(
        "paper",
        "strat list missing_dir\nstrat list demo/src/index.ts\nstrat list .\n",
        1,
    );
    assert_eq!(rows.len(), 3);
    for row in &rows[..2] {
        assert_eq!(row["command"], "strat.list");
        assert_eq!(row["error"]["code"], "invalid_input");
        assert_eq!(row["error"]["category"], "invalid_input");
        assert_eq!(row["error"]["retryable"], false);
    }
    assert_eq!(rows[2]["ok"], true);
    let manifest = f.dir.path().join("sibling/velo.strategy.json");
    for contents in [
        "{",
        r#"{"schema_version":1,"name":"sibling","version":"0.1.0","entry":"missing.ts"}"#,
    ] {
        fs::write(&manifest, contents).unwrap();
        let broken = test_file(sibling, 1);
        assert_eq!(broken["error"]["category"], "strategy_error");
        assert_eq!(broken["error"]["retryable"], false);
    }
    fs::rename(root.join("tests"), root.join("saved")).unwrap();
    let args = ["strat", "test", "demo", "--json"];
    let empty = f.one(&args, 1);
    assert_eq!(empty["error"]["code"], "no_matching_tests");
    assert_eq!(
        empty["data"],
        json!({"total":0, "passed":0, "failed":0, "tests":[]})
    );
    fs::write(root.join("tests"), "not a directory").unwrap();
    let invalid = f.one(&args, 2);
    assert_eq!(invalid["error"]["code"], "invalid_strategy_project");
    assert_eq!(invalid["error"]["category"], "invalid_input");
    let missing = f.one(&["strat", "test", "unknown", "--json"], 1);
    assert_eq!(missing["error"]["code"], "ERR_EXPECTED_PROJECT_ROOT");
    assert_eq!(missing["error"]["category"], "strategy_error");
}

#[test]
fn explicit_test_file_rejects_linked_directories_and_manifest_errors_separately() {
    #[cfg(unix)]
    use std::os::unix::fs::{symlink as link_dir, symlink as link_file};
    #[cfg(windows)]
    use std::os::windows::fs::{symlink_dir as link_dir, symlink_file as link_file};

    let f = Fixture::new("test-links");
    f.one(&["strat", "init", "demo", "--json"], 0);
    let root = f.dir.path().join("demo");
    let link = link_dir(root.join("tests"), root.join("linked"));
    #[cfg(windows)]
    if link.as_ref().is_err_and(|e| e.raw_os_error() == Some(1314)) {
        // Creating symlinks requires Developer Mode or SeCreateSymbolicLinkPrivilege.
        return;
    }
    link.unwrap();
    let linked = f.one(
        &["strat", "test", "demo/linked/strategy.test.ts", "--json"],
        2,
    );
    assert_eq!(linked["error"]["code"], "invalid_input");
    link_file(
        root.join("velo.strategy.json"),
        root.join("tests/velo.strategy.json"),
    )
    .unwrap();
    let broken = f.one(
        &["strat", "test", "demo/tests/strategy.test.ts", "--json"],
        1,
    );
    assert_eq!(broken["error"]["category"], "strategy_error");
}

#[test]
fn stopped_environments_and_no_autostart_batch() {
    let f = Fixture::new("stopped");
    let quoted = f.one(&["status --environment mainnet --json"], 0);
    assert_eq!(quoted["environment"], "mainnet");
    let override_env = f.one(
        &[
            "--environment",
            "paper",
            "status",
            "--environment",
            "mainnet",
            "--json",
        ],
        0,
    );
    assert_eq!(quoted, override_env);
    for env in ["paper", "testnet", "mainnet", "backtest"] {
        let before = f.one(&["--environment", env, "--json", "status"], 0);
        let after = f.one(&["status", "--environment", env, "--json"], 0);
        assert_eq!(before, after);
        assert_eq!(before["environment"], env);
        assert_eq!(before["data"], json!({"environment":env,"running":false}));
        let stop = f.one(&["stop", "--environment", env, "--json"], 0);
        assert_eq!(
            stop["data"],
            json!({"environment":env,"running":false,"was_running":false,"stopped":true})
        );
        let offline = env == "backtest";
        let single = f.one(
            &[
                "--environment",
                env,
                "--no-autostart",
                "query balances --json",
            ],
            if offline { 2 } else { 1 },
        );
        assert_eq!(single["command"], "query.balance");
        assert_eq!(
            single["error"]["code"],
            if offline {
                "wrong_environment"
            } else {
                "daemon_not_running"
            },
            "{single}"
        );
        assert_eq!(single["error"]["retryable"], !offline);
        let rows = f.batch(
            env,
            "\n # ignored\nstrat list\nquery balance\nhelp strat\nquit\nquery quote\n",
            1,
        );
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["data"], json!([]));
        assert_eq!(rows[1], single);
        assert_eq!(rows[2]["command"], "help");
    }
    assert!(!f.dir.path().join("data").exists());
}

#[test]
fn one_reply_per_line_including_local_commands_and_errors() {
    let f = Fixture::new("batch");
    let rows = f.batch(
        "mainnet",
        "
        # comment
        alias funds query balances
        alias list
        funds
        unalias funds
        help
        strat status --watch
        strat logs demo -f
        strat start missing
        invalid
        query 'bad
        strat list
        exit
        help
    ",
        1,
    );
    assert_eq!(rows.len(), 11, "{rows:?}");
    for i in [0, 1, 3, 4, 10] {
        assert_eq!(rows[i]["ok"], true);
    }
    assert_eq!(rows[2]["command"], "query.balance");
    assert_eq!(rows[2]["error"]["code"], "daemon_not_running");
    for i in [5, 6] {
        assert_eq!(rows[i]["error"]["code"], "interactive_only");
    }
    assert_eq!(rows[7]["error"]["category"], "strategy_error");
    for i in [8, 9] {
        assert_eq!(rows[i]["error"]["category"], "invalid_input");
    }
    assert!(f.batch("paper", "\n#ignore\nexit\n", 0).is_empty());
    assert!(!f.dir.path().join("data").exists());
}

#[test]
fn offline_logs_aggregate_and_resume_without_skipping_rows() {
    let f = Fixture::new("logs");
    let hash = namespace_hash(&f.namespace).unwrap();
    let path = f
        .dir
        .path()
        .join(format!("data/logs/strategies/backtest.{hash}"));
    fs::create_dir_all(&path).unwrap();
    let mut file = fs::File::create(path.join("run-1.jsonl")).unwrap();
    for seq in 1..=600 {
        writeln!(
            file,
            "{}",
            json!({"v":1,"seq":seq,"ts_ms":seq,"run_id":"run-1","strategy":"demo",
                "source":"strategy","level":"info","msg":"ready"})
        )
        .unwrap();
    }
    drop(file);
    let rows = f.batch(
        "backtest",
        "
        strat logs run-1 --offline --tail 300
        strat logs run-1 --offline --after-seq 0 --tail 300
        strat logs run-1 --offline --after-seq 300
        strat logs run-1 --offline --after-seq 600
        strat logs run-1 --offline --tail 10001
        strat logs run-1 --offline --tail 0
    ",
        1,
    );
    assert_eq!(rows.len(), 6);
    for (index, count, first, next, more) in [
        (0, 300, 301, 600, false),
        (1, 300, 1, 300, true),
        (2, 100, 301, 400, true),
        (3, 0, 0, 600, false),
        (5, 0, 0, 600, false),
    ] {
        let page = &rows[index]["data"];
        assert_eq!(page["run_id"], "run-1");
        assert!(page.get("run_state").is_some());
        assert_eq!(page["entries"].as_array().unwrap().len(), count);
        if count > 0 {
            assert_eq!(page["entries"][0]["seq"], first);
        }
        assert_eq!(page["next_seq"], next);
        assert_eq!(page["has_more"], more);
        assert_eq!(page["truncated"], more);
    }
    assert_eq!(rows[4]["error"]["category"], "invalid_input");
}

#[test]
fn project_build_warnings_errors_and_test_summary() {
    let f = Fixture::new("project");
    let init = f.one(&["--json", "strat", "init", "demo"], 0);
    assert_eq!(init["command"], "strat.init");
    assert!(init["data"]["sdk_version"].is_string());
    let entry = f.dir.path().join("demo/src/index.ts");
    fs::write(
        &entry,
        format!(
            "export default {{on_start(ctx) {{ctx.log('{}')}}}}",
            "x".repeat(530_000)
        ),
    )
    .unwrap();
    let built = f.one(&["strat", "build", "demo", "--json"], 0);
    assert!(built["data"]["bundle_sha256"].is_string());
    assert!(!built["warnings"].as_array().unwrap().is_empty());
    let start = f.batch("paper", "strat start demo -s BTC\n", 1);
    assert_eq!(start[0]["warnings"], built["warnings"]);
    assert_eq!(start[0]["error"]["code"], "daemon_not_running");
    fs::write(&entry, "export default { on_start(ctx) { eval('1'); } }").unwrap();
    let failure = f.one(&["--json", "strat", "build", "demo"], 1);
    assert_eq!(failure["error"]["category"], "strategy_error");
    assert_eq!(
        f.command(&["strat", "build", "demo"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    let tests = f
        .command(&["--json", "strat", "test", "demo", "--filter", "absent-case"])
        .env_remove("VELO_DAEMON_BIN")
        .output()
        .unwrap();
    let rows = decode(tests, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["error"]["code"], "no_matching_tests", "{rows:?}");
    assert_eq!(rows[0]["data"]["total"], 0);
}

fn command_reply(command: TradingCommand) -> Reply {
    let exchange = match command {
        TradingCommand::CancelAll { .. } => ExchangeResult::CancelBatch(CancelBatchResult {
            canceled: 1,
            rejected: 0,
            unknown: 1,
            not_sent: 0,
            omitted: 0,
            items: vec![],
        }),
        TradingCommand::Close { .. } => ExchangeResult::CloseBatch(CloseBatchResult {
            items: vec![],
            omitted: 0,
            summary: Some(CloseBatchSummary {
                total: 2,
                failed: 1,
                unsubmitted: 1,
                ..Default::default()
            }),
        }),
        _ => {
            let code = match command {
                TradingCommand::Halt => "read_only",
                TradingCommand::Resume => "risk_halted",
                TradingCommand::Strat { .. } => "strategy_control_unavailable",
                _ => "canceled",
            };
            let mut error = CommandError::new(code, "mock reply");
            error.offset = Some(4);
            return Reply::CommandError { error };
        }
    };
    Reply::CommandResult {
        simulated: true,
        result: CommandResult {
            command,
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: Some(exchange),
        },
    }
}

// Serve the real IPC grammar without opening an exchange connection or reading credentials.
async fn serve(mut listener: LocalListener, environment: Environment, live: bool) {
    let info: DaemonInfo = serde_json::from_value(json!({
        "daemon_kind":if environment == Environment::Backtest { "velot" } else { "velod" },
        "engine_parity_version":velo_command::protocol::ENGINE_PARITY_VERSION,
        "sdk_version":velo_command::sdk_assets::SDK_VERSION,
        "sdk_sha256":*velo_command::sdk_assets::SDK_SHA256,
        "daemon_version":"fixture", "ipc_schema_version":1,"environment":environment, "pid":42, "execute_enabled":live,
        "offline":environment == Environment::Backtest, "book_feed":"l2Book",
        "capabilities":[velo_command::jobs::CAPABILITY], "server_instance_id":"fixture"
    }))
    .unwrap();
    loop {
        let mut stream = listener.accept().await.unwrap();
        while let Some(req) = read_frame::<_, IpcRequest>(&mut stream).await.unwrap() {
            let reply = match req {
                IpcRequest::Control(ControlRequest::DaemonInfo) => {
                    Reply::DaemonInfo { info: info.clone() }
                }
                IpcRequest::Control(ControlRequest::Shutdown) => {
                    write_frame(&mut stream, &Reply::ShutdownAck).await.unwrap();
                    return;
                }
                IpcRequest::Command(req) => command_reply(req.command),
                IpcRequest::Backtest(_) => panic!("unexpected historical job"),
            };
            write_frame(&mut stream, &reply).await.unwrap();
        }
    }
}

#[tokio::test]
async fn daemon_modes_partial_execution_business_errors_and_cancellation() {
    for (environment, mode) in [
        (Environment::Backtest, "offline"),
        (Environment::Paper, "simulated"),
        (Environment::Mainnet, "read_only"),
        (Environment::Testnet, "live"),
    ] {
        let f = Fixture::new(mode);
        let env = environment.as_str();
        let endpoint = Endpoint::with_namespace(environment, &f.namespace).unwrap();
        let listener = LocalListener::bind(&endpoint).unwrap();
        let server = tokio::spawn(serve(listener, environment, mode == "live"));
        tokio::task::spawn_blocking(move || {
            let start = f.one(&["start", "--environment", env, "--detach", "--json"], 0);
            let status = f.one(&["--json", "status", "--environment", env], 0);
            assert_eq!(start["data"], status["data"]);
            assert_eq!(status["data"]["pid"], 42);
            assert_eq!(status["data"]["running"], true);
            assert_eq!(status["data"]["mode"], mode);
            if environment == Environment::Paper {
                for cmd in ["close --all", "cancel-all"] {
                    let reply = f.one(&["--no-autostart", "--json", cmd], 1);
                    assert_eq!(reply["data"]["simulated"], true);
                    assert!(reply["data"]["exchange"]["data"].is_object());
                    assert_eq!(reply["error"]["category"], "execution_incomplete");
                    assert_eq!(reply["error"]["retryable"], false);
                }
                let canceled = f.one(&["--no-autostart", "query", "balance", "--json"], 130);
                assert_eq!(canceled["error"]["category"], "canceled");
                assert_eq!(canceled["error"]["details"]["offset"], 4);
                let rows = f.batch(env, "halt\nresume\nstrat stop run-1\n", 1);
                assert_eq!(rows.len(), 3);
                for (row, category) in
                    rows.iter()
                        .zip(["policy_denied", "risk_denied", "strategy_error"])
                {
                    assert_eq!(row["error"]["category"], category);
                    assert_eq!(row["error"]["retryable"], false);
                }
            }
            let stop = f.one(&["--json", "stop", "--environment", env], 0);
            assert_eq!(
                stop["data"],
                json!({"environment":env,"running":false,"was_running":true,"stopped":true})
            );
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn incompatible_daemons_only_receive_control_frames() {
    // Raw JSON here deliberately omits all new fields in the legacy case.
    for (name, version, schema) in [("old", "", 0), ("new", "future", 2), ("empty", "", 1)] {
        let f = Fixture::new(name);
        let endpoint = Endpoint::with_namespace(Environment::Paper, &f.namespace).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let server = tokio::spawn(async move {
            let mut reply = serde_json::to_value(Reply::DaemonInfo {
                info: serde_json::from_value(json!({
                    "pid":42, "environment":"paper", "execute_enabled":false,
                    "offline":false, "book_feed":"l2Book"
                }))
                .unwrap(),
            })
            .unwrap();
            let info = reply["info"].as_object_mut().unwrap();
            for field in [
                "daemon_kind",
                "daemon_version",
                "ipc_schema_version",
                "engine_parity_version",
                "sdk_version",
                "sdk_sha256",
            ] {
                info.remove(field);
            }
            if schema != 0 {
                info.insert("daemon_version".into(), json!(version));
                info.insert("ipc_schema_version".into(), json!(schema));
            }
            loop {
                let mut stream = listener.accept().await.unwrap();
                while let Some(req) = read_frame::<_, IpcRequest>(&mut stream).await.unwrap() {
                    match req {
                        IpcRequest::Control(ControlRequest::DaemonInfo) => {
                            write_frame(&mut stream, &reply).await.unwrap()
                        }
                        IpcRequest::Control(ControlRequest::Shutdown) => {
                            write_frame(&mut stream, &Reply::ShutdownAck).await.unwrap();
                            return;
                        }
                        _ => panic!("business frame before compatible handshake"),
                    }
                }
            }
        });
        tokio::task::spawn_blocking(move || {
            let status = f.one(&["--json", "status", "--environment", "paper"], 0);
            assert_eq!(status["data"]["ipc_schema_version"], schema);
            let mut replies = vec![
                f.one(
                    &["--json", "start", "--environment", "paper", "--detach"],
                    1,
                ),
                f.one(&["--json", "query", "balance"], 1),
                f.one(&["--json", "--no-autostart", "close", "--all"], 1),
            ];
            let batch = f.batch("paper", "query balance\nhalt\n", 1);
            assert_eq!(batch.len(), 2);
            replies.extend(batch);
            for row in replies {
                let error = &row["error"];
                assert_eq!(error["code"], "daemon_version_mismatch", "{row}");
                assert_eq!(error["category"], "daemon_unavailable");
                assert_eq!(error["retryable"], false);
                assert!(
                    error["message"]
                        .as_str()
                        .unwrap()
                        .contains("velo stop --environment paper")
                );
            }
            f.one(&["--json", "stop", "--environment", "paper"], 0);
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn incompatible_local_upgrade_respects_activity_and_binary_availability() {
    for (jobs, binary, upgrade) in [(2, true, false), (0, false, false), (0, true, true)] {
        let f = Fixture::new(&format!("upgrade-{jobs}-{binary}"));
        let endpoint = Endpoint::with_namespace(Environment::Backtest, &f.namespace).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let server = tokio::spawn(async move {
            let info: DaemonInfo = serde_json::from_value(json!({
                "daemon_kind":"velot", "daemon_version":"old", "ipc_schema_version":1,
                "environment":"backtest", "pid":42, "execute_enabled":false,
                "offline":true, "book_feed":"historical", "active_jobs":jobs,
                "capabilities":[velo_command::jobs::CAPABILITY], "server_instance_id":"fixture"
            }))
            .unwrap();
            for attempt in 0..=usize::from(upgrade) {
                let mut peer = listener.accept().await.unwrap();
                assert!(matches!(
                    read_frame(&mut peer).await.unwrap(),
                    Some(IpcRequest::Control(ControlRequest::DaemonInfo))
                ));
                write_frame(&mut peer, &Reply::DaemonInfo { info: info.clone() })
                    .await
                    .unwrap();
                let next = read_frame::<_, IpcRequest>(&mut peer).await.unwrap();
                if attempt == 1 {
                    assert!(matches!(
                        next,
                        Some(IpcRequest::Control(ControlRequest::Shutdown))
                    ));
                    write_frame(&mut peer, &Reply::ShutdownAck).await.unwrap();
                } else {
                    assert!(next.is_none());
                }
            }
        });
        tokio::task::spawn_blocking(move || {
            let mut cmd = f.command(&["start", "--environment", "backtest", "--detach", "--json"]);
            cmd.env_remove("VELO_VELOT_BIN");
            if binary {
                cmd.env_remove("VELO_DAEMON_BIN");
            }
            let out = cmd.output().unwrap();
            if upgrade {
                let stop = f
                    .command(&["stop", "--environment", "backtest"])
                    .output()
                    .unwrap();
                assert!(stop.status.success());
                let v = decode(out, 0);
                assert_eq!(v[0]["data"]["daemon_kind"], "velot");
                assert_eq!(v[0]["data"]["active_jobs"], 0);
                assert_ne!(v[0]["data"]["server_instance_id"], "fixture");
            } else {
                let v = decode(out, 1);
                assert_eq!(v[0]["error"]["code"], "daemon_version_mismatch");
                if jobs > 0 {
                    assert!(
                        v[0]["error"]["message"]
                            .as_str()
                            .unwrap()
                            .contains("2 active jobs")
                    );
                }
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn backtest_checks_the_job_connection_before_sending_bundles() {
    for command in ["run", "opt"] {
        let f = Fixture::new(&format!("bt-version-{command}"));
        let endpoint = Endpoint::with_namespace(Environment::Backtest, &f.namespace).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let server = tokio::spawn(async move {
            // The launch probe succeeds but the instance on the job pipe is incompatible.
            for version in [1, 2] {
                let mut peer = listener.accept().await.unwrap();
                assert!(matches!(
                    read_frame(&mut peer).await.unwrap(),
                    Some(IpcRequest::Control(ControlRequest::DaemonInfo))
                ));
                let info = serde_json::from_value(json!({
                    "daemon_kind":"velot",
                    "engine_parity_version":velo_command::protocol::ENGINE_PARITY_VERSION,
                    "sdk_version":velo_command::sdk_assets::SDK_VERSION,
                    "sdk_sha256":*velo_command::sdk_assets::SDK_SHA256,
                    "pid":42, "environment":"backtest", "execute_enabled":false,
                    "offline":true, "book_feed":"historical", "server_instance_id":"fixture",
                    "capabilities":[velo_command::jobs::CAPABILITY],
                    "daemon_version":"fixture", "ipc_schema_version":version
                }))
                .unwrap();
                write_frame(&mut peer, &Reply::DaemonInfo { info })
                    .await
                    .unwrap();
                assert!(
                    read_frame::<_, IpcRequest>(&mut peer)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
        });
        tokio::task::spawn_blocking(move || {
            let reply = f.one(
                &[
                    "strat",
                    "bt",
                    command,
                    "--json",
                    "--strategy",
                    concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../../examples/strategies/observe-btc"
                    ),
                ],
                1,
            );
            let error = &reply["error"];
            assert_eq!(error["code"], "daemon_version_mismatch", "{reply}");
            assert_eq!(error["retryable"], false);
            assert!(
                error["message"]
                    .as_str()
                    .unwrap()
                    .contains("velo stop --environment backtest")
            );
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }
}
