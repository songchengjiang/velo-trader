// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! PR-09 acceptance. Build sibling velo, velot and velod executables first.
#[path = "../../velod/tests/support/parity_market.rs"]
mod parity_market;
mod pr09;

use parity_market::{BTC, FROM, H, TO, fixture};
use pr09::{BIND, Fault, Lab, WAIT, ok, rejected, scenario, sha};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    thread,
    time::{Duration, Instant},
};
use velo_command::{
    data_dir::{ensure_private_dir, open_private_append},
    ipc::{MAX_FRAME_BYTES, namespace_hash},
    strategy_log::{LogLevel, LogSource, StrategyLogEntry, verify_step_decision_parity},
    test_project::write_test_strategy_project,
};

const PAIR: &str = r#"
export default {
    roles:[
        {name:"signal", permission:"observe", inputs:["quote"]},
        {name:"exec", permission:"trade", inputs:["quote"]}
    ],
    params:{n:{type:"integer",default:1}},
    on_start(ctx){ctx.log("ready:"+ctx.params.n);},
    on_quote(ctx,q){}
};
"#;
const DEPLOY: &[&str] = &["strat", "deploy", "./pair"];

fn project(l: &Lab) {
    write_test_strategy_project(l.client.join("pair"), PAIR).unwrap();
}
fn deploy(l: &Lab) -> String {
    let row = l.top(DEPLOY);
    assert_eq!(row["command"], "strat.deploy", "{row}");
    let data = ok(row);
    let hash = data["bundle_sha256"].as_str().unwrap();
    assert_eq!(hash.len(), 64);
    assert!(
        hash.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert_eq!(data["artifact_id"], format!("pair@{hash}"));
    assert_eq!(data["verified"], true);
    let base = l.artifacts().join("pair");
    for (suffix, key) in [("mjs", "bundle_sha256"), ("mjs.map", "sourcemap_sha256")] {
        let path = base.join(format!("{hash}.{suffix}"));
        assert_eq!(sha(fs::read(&path).unwrap()), data[key]);
        let p = fs::symlink_metadata(path).unwrap().permissions();
        assert!(p.readonly());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(p.mode() & 0o777, 0o400);
        }
    }
    assert!(base.join(format!("{hash}.meta.json")).is_file());
    data["artifact_id"].as_str().unwrap().into()
}
fn start(l: &Lab, target: &str) -> String {
    let started = ok(l.session(&format!("strat start {target} {BIND}")));
    let id = started[0]["run_id"].as_str().unwrap().to_owned();
    running(l, &id);
    id
}
fn running(l: &Lab, id: &str) -> Value {
    let deadline = Instant::now() + WAIT;
    loop {
        let status = ok(l.session(&format!("strat status {id}")));
        assert_eq!(status[0]["run_id"], id);
        if status[0]["state"] == "running" {
            return status;
        }
        assert!(
            status[0]["state"] == "starting" && Instant::now() < deadline,
            "{status}"
        );
        thread::sleep(Duration::from_millis(25));
    }
}
fn control(l: &Lab, id: &str, op: &str, state: &str) {
    let status = ok(l.session(&format!("strat {op} {id}")));
    assert_eq!(status[0]["run_id"], id);
    assert_eq!(status[0]["state"], state, "{status}");
}
fn stop(l: &Lab, id: &str) {
    control(l, id, "stop", "stopped")
}

#[tokio::test(flavor = "current_thread")]
async fn deploy_reuse_relocate_and_control_without_project_paths() {
    scenario(|l| {
        project(l);
        l.launch("paper", false);
        for target in ["./pair", &format!("--artifact pair@{}", "0".repeat(64))] {
            let row = l.session(&format!("strat start {target} {BIND}"));
            rejected(&row, "artifact_not_deployed");
            assert!(
                row["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("strat deploy")
            );
        }
        let artifact = deploy(l);
        let hash = artifact.strip_prefix("pair@").unwrap();
        let base = l.artifacts().join("pair");
        let files = ["mjs", "mjs.map"].map(|ext| base.join(format!("{hash}.{ext}")));
        let stamps = files
            .each_ref()
            .map(|p| fs::metadata(p).unwrap().modified().unwrap());
        assert_eq!(deploy(l), artifact);
        let again = ok(l.session("strat deploy ./pair -p n=7"));
        assert_eq!(again["artifact_id"], artifact);
        assert_eq!(again["verified"], true);
        assert_eq!(
            stamps,
            files
                .each_ref()
                .map(|p| fs::metadata(p).unwrap().modified().unwrap())
        );
        let meta: Value =
            serde_json::from_slice(&fs::read(base.join(format!("{hash}.meta.json"))).unwrap())
                .unwrap();
        assert_eq!(meta["params_snapshot"]["n"], 7);
        l.fault(Fault::Clean);
        let run = start(l, "./pair");
        {
            let t = l.trace.lock().unwrap();
            assert_eq!(t.starts.len(), 1);
            let cmd = &t.starts[0]["command"]["cmd"];
            assert_eq!(cmd["artifact"], artifact);
            assert!(cmd.get("bundle").is_none());
            let wire = t.starts[0].to_string().replace('\\', "/");
            assert!(!wire.contains("./pair") && !wire.contains(".velo/"));
            assert!(!wire.contains(l.path().file_name().unwrap().to_str().unwrap()));
        }
        stop(l, &run);
        fs::rename(l.client.join("pair"), l.path().join("moved-project")).unwrap();
        let empty = l.path().join("empty");
        fs::create_dir(&empty).unwrap();
        let row = l.execute(
            l.cloud().current_dir(&empty).args(["--json", "--stdin"]),
            &format!("strat start --artifact {artifact} {BIND}\n"),
        );
        let started = ok(row);
        let id = started[0]["run_id"].as_str().unwrap();
        assert_eq!(running(l, id)[0]["params"]["n"], 7);
        control(l, id, "pause", "paused");
        let updated = ok(l.session(&format!("strat set {id} -p n=9")));
        assert_eq!(updated[0]["params"]["n"], 9);
        control(l, id, "resume", "running");
        stop(l, id);
        let positional = start(l, &artifact);
        stop(l, &positional);
        let deadline = Instant::now() + WAIT;
        loop {
            let page = ok(l.top(&[
                "audit",
                "logs",
                "--event",
                "strategy_deployed",
                "--grep",
                &artifact,
            ]));
            if page["entries"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["artifact_id"] == artifact && e["bundle_sha256"] == hash)
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "missing deployment audit: {page}"
            );
            thread::sleep(Duration::from_millis(50));
        }
    })
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn local_artifact_starts_and_rejects_drifted_disk_metadata() {
    scenario(|l| {
        project(l);
        l.launch("paper", false);
        let artifact = ok(l.execute(
            l.direct_paper().args([
                "--json",
                "--target",
                "local",
                "--no-autostart",
                "strat",
                "deploy",
                "./pair",
                "-p",
                "n=2",
            ]),
            "",
        ));
        let id = artifact["artifact_id"].as_str().unwrap();
        let start = || {
            l.execute(
                l.direct_paper()
                    .args(["--json", "--no-autostart", "--target", "local", "--stdin"]),
                &format!("strat start --artifact {id} {BIND} -p n=8\n"),
            )
        };
        let started = ok(start());
        let run = started[0]["run_id"].as_str().unwrap();
        assert_eq!(running(l, run)[0]["params"]["n"], 8);
        stop(l, run);
        let path = l.artifacts().join("pair").join(format!(
            "{}.meta.json",
            artifact["bundle_sha256"].as_str().unwrap()
        ));
        let meta: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        for fault in [Fault::Engine, Fault::Sdk, Fault::Schema] {
            let mut drifted = meta.clone();
            fault.drift(&mut drifted);
            fs::write(&path, serde_json::to_vec(&drifted).unwrap()).unwrap();
            check_lock(&start(), fault);
        }
    })
    .await
}

fn no_artifacts(l: &Lab) {
    let dir = l.artifacts();
    assert!(!dir.exists() || fs::read_dir(dir).unwrap().next().is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn tampered_deployments_never_publish_and_start_rechecks_sealed_bytes() {
    scenario(|l| {
        project(l);
        l.launch("paper", false);
        for (fault, code) in [
            (Fault::Code, "bundle_hash_mismatch"),
            (Fault::Map, "bundle_hash_mismatch"),
            (Fault::Sandbox, "ERR_SANDBOX_FORBIDDEN_GLOBAL"),
        ] {
            l.fault(fault);
            let row = l.top(DEPLOY);
            rejected(&row, code);
            assert_eq!(row["error"]["category"], "strategy_error");
            assert_eq!(l.trace.lock().unwrap().calls, ["strat.deploy"]);
            no_artifacts(l);
        }
        l.fault(Fault::Clean);
        let artifact = deploy(l);
        let path = l
            .artifacts()
            .join("pair")
            .join(format!("{}.mjs", artifact.strip_prefix("pair@").unwrap()));
        let original = fs::metadata(&path).unwrap().permissions();
        let mut writable = original.clone();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            writable.set_mode(0o600);
        }
        #[cfg(windows)]
        #[expect(
            clippy::permissions_set_readonly_false,
            reason = "only clearing the Windows file attribute on our private test fixture"
        )]
        writable.set_readonly(false);
        fs::set_permissions(&path, writable).unwrap();
        let mut code = fs::read(&path).unwrap();
        // Same length, restored permissions: only an actual digest check will catch this.
        let index = code.windows(6).position(|w| w == b"ready:").unwrap();
        code[index] = b'R';
        fs::write(&path, code).unwrap();
        fs::set_permissions(&path, original).unwrap();
        let row = l.session(&format!("strat start --artifact {artifact} {BIND}"));
        rejected(&row, "bundle_hash_mismatch");
        assert_eq!(row["error"]["category"], "strategy_error");
    })
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn reject_wrong_environment_raw_and_json_expanded_oversize_before_send() {
    scenario(|l| {
        project(l);
        l.launch("paper", false);
        let bad = l.execute(
            l.local()
                .args(["--json", "--target", "cloud", "--environment", "backtest"])
                .args(DEPLOY),
            "",
        );
        rejected(&bad, "wrong_environment");
        let mut meta = ok(l.execute(
            l.local()
                .current_dir(l.client.join("pair"))
                .args(["--json", "strat", "build"]),
            "",
        ));
        let dist = l.client.join("pair/dist");
        for (count, content) in [(MAX_FRAME_BYTES, " "), (MAX_FRAME_BYTES * 3 / 4, "\n")] {
            // Legal JSON whitespace in a sourcemap expands when embedded in a frame.
            let map = format!(
                "{}{{\"version\":3,\"sources\":[],\"names\":[],\"mappings\":\"\"}}",
                content.repeat(count)
            );
            let size = map.len() + meta["bundle_bytes"].as_u64().unwrap() as usize;
            assert_eq!(size > MAX_FRAME_BYTES, content == " ");
            assert!(serde_json::to_vec(&map).unwrap().len() > MAX_FRAME_BYTES);
            meta["sourcemap_sha256"] = json!(sha(&map));
            fs::write(dist.join("pair.velo.mjs.map"), map).unwrap();
            fs::write(dist.join("pair.velo.meta.json"), meta.to_string()).unwrap();
            let row = l.top(&["strat", "deploy", "./pair", "--prebuilt"]);
            rejected(&row, "bundle_too_large");
            assert_eq!(row["error"]["category"], "strategy_error");
        }
        assert!(l.trace.lock().unwrap().calls.is_empty());
        no_artifacts(l);
    })
    .await
}

fn check_lock(row: &Value, fault: Fault) {
    let schema = fault == Fault::Schema;
    rejected(
        row,
        if schema {
            "daemon_version_mismatch"
        } else {
            "parity_version_mismatch"
        },
    );
    assert_eq!(
        row["error"]["category"],
        if schema {
            "daemon_unavailable"
        } else {
            "strategy_error"
        }
    );
    let message = row["error"]["message"].as_str().unwrap().to_lowercase();
    assert!(
        ["upgrade", "restart", "升级", "重启"]
            .iter()
            .any(|s| message.contains(s)),
        "{row}"
    );
    let dimension = match fault {
        Fault::Engine => "engine_parity_version",
        Fault::Sdk => "sdk_sha256",
        Fault::Schema => "ipc",
        _ => unreachable!(),
    };
    assert!(message.contains(dimension), "{row}");
}

#[tokio::test(flavor = "current_thread")]
async fn reject_peer_drift_before_deploy_or_start_and_recheck_payload_on_server() {
    scenario(|l| {
        project(l);
        l.launch("paper", false);
        for fault in [Fault::Schema, Fault::Engine, Fault::Sdk] {
            l.fault(fault);
            check_lock(&l.top(DEPLOY), fault);
            check_lock(&l.session(&format!("strat start ./pair {BIND}")), fault);
            {
                let t = l.trace.lock().unwrap();
                assert!(t.infos >= 2);
                assert!(t.calls.is_empty(), "{:?}", t.calls);
            }
            no_artifacts(l);
            l.fault(Fault::Clean);
            l.trace.lock().unwrap().payload_drift = fault;
            check_lock(&l.top(DEPLOY), fault);
            check_lock(&l.session(&format!("strat start ./pair {BIND}")), fault);
            assert_eq!(
                l.trace.lock().unwrap().calls,
                ["strat.deploy", "strat.start"]
            );
            no_artifacts(l);
        }
    })
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn reject_local_velot_build_drift_before_any_remote_write() {
    scenario(|l| {
        project(l);
        l.launch("paper", false);
        let build = json!({
            "daemon_kind":"velot","version":env!("CARGO_PKG_VERSION"),
            "ipc_schema_version":velo_command::protocol::IPC_SCHEMA_VERSION,
            "engine_parity_version":velo_command::protocol::ENGINE_PARITY_VERSION,
            "sdk_version":velo_command::sdk_assets::SDK_VERSION,
            "sdk_sha256":*velo_command::sdk_assets::SDK_SHA256,
            "capabilities":[velo_command::jobs::CAPABILITY,velo_command::jobs::CAPABILITY_V2]
        });
        for fault in [Fault::Engine, Fault::Sdk] {
            let mut info = build.clone();
            fault.drift(&mut info);
            let bin = l
                .path()
                .join(if cfg!(windows) { "velot.cmd" } else { "velot" });
            #[cfg(windows)]
            fs::write(
                &bin,
                format!(
                    "@echo off\r\nif not \"%~1\"==\"--build-info\" exit /b 2\r\necho {info}\r\n"
                ),
            )
            .unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::write(
                    &bin,
                    format!(
                        "#!/bin/sh\n[ \"$1\" = --build-info ] || exit 2\nprintf '%s\\n' '{info}'\n"
                    ),
                )
                .unwrap();
                fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
            }
            for (args, input) in [
                (DEPLOY, String::new()),
                (&["--stdin"][..], format!("strat start ./pair {BIND}\n")),
            ] {
                let row = l.execute(
                    l.cloud()
                        .env("VELO_VELOT_BIN", &bin)
                        .arg("--json")
                        .args(args),
                    &input,
                );
                check_lock(&row, fault);
            }
            assert!(l.trace.lock().unwrap().calls.is_empty());
            no_artifacts(l);
        }
    })
    .await
}

const STRIDE: u64 = 1_000_000_000;
const DAY: u64 = 19723; // 2024-01-01 UTC, deliberately earlier than the daemon's active log.
fn audit_fixture(l: &Lab) -> Vec<Value> {
    let dir = l.remote.join("data/logs");
    ensure_private_dir(&dir).unwrap();
    let ns = namespace_hash(&l.ns).unwrap();
    let mut expected = Vec::new();
    for d in 0_u64..2 {
        let mut file =
            open_private_append(&dir.join(format!("audit-paper.{ns}-2024010{}.jsonl", d + 1)))
                .unwrap();
        for n in 1_u64..=160 {
            let id = d * 160 + n;
            if id == 150 {
                writeln!(file, "{{\"ts_ms\":").unwrap();
            }
            let line = n + u64::from(d == 0 && n >= 150);
            let mut record = json!({"ts_ms":(DAY+d)*86_400_000+n,
                "event":"strategy_deployed","strategy_id":format!("roll-{id:03}"),
                "artifact_id":format!("pair@{id:064x}"),"bundle_sha256":format!("{id:064x}"),"tier":"standard"});
            writeln!(file, "{record}").unwrap();
            record["seq"] = json!((DAY + d) * STRIDE + line);
            expected.push(record);
        }
        if d == 1 {
            // A valid but unterminated row must neither count as malformed nor advance the cursor.
            write!(file,"{{\"ts_ms\":1,\"event\":\"risk_breach\",\"rule\":\"roll-inflight\",\"detail\":\"pending\",\"strategy_id\":null}}").unwrap();
        }
    }
    expected
}
fn assert_pages(l: &Lab) {
    let t = l.trace.lock().unwrap();
    assert!(
        t.pages.len() >= 2 && t.pages.iter().all(|&n| n <= 256),
        "{:?}",
        t.pages
    );
    assert_eq!(t.pages.iter().sum::<usize>(), 300);
}

#[tokio::test(flavor = "current_thread")]
async fn audit_pagination_preserves_physical_line_numbers_across_midnight_and_restart() {
    scenario(|l| {
        let records = audit_fixture(l);
        l.launch("paper", false);
        l.fault(Fault::WidePage);
        let row = l.top(&["audit", "logs", "--tail", "300"]);
        assert_eq!(row["command"], "audit.logs", "{row}");
        let page = ok(row);
        assert_pages(l);
        assert_eq!(page["entries"], json!(records[20..]));
        assert_eq!(page["malformed_lines"], 1);
        assert_eq!(page["has_more"], false);
        assert_eq!(page["next_seq"], records[319]["seq"]);
        l.fault(Fault::Clean);
        let cursor = records[148]["seq"].to_string();
        let query = ["audit", "logs", "--after-seq", &cursor, "--tail", "300"];
        let continued = ok(l.top(&query));
        assert_eq!(continued["entries"], json!(records[149..]));
        assert_eq!(continued["malformed_lines"], 1);
        let since = records[160]["ts_ms"].to_string();
        let filtered = ok(l.top(&[
            "audit",
            "logs",
            "--tail",
            "300",
            "--event",
            "strategy_deployed",
            "--since",
            &since,
            "--grep",
            "roll-16",
        ]));
        assert_eq!(filtered["entries"], json!(records[160..169]));
        let none = ok(l.session("audit logs --event risk_breach --grep roll-"));
        assert_eq!(none["entries"], json!([]));
        assert_eq!(none["next_seq"], page["next_seq"]);
        l.restart();
        let again = ok(l.top(&query));
        assert_eq!(again["entries"], continued["entries"]);
        assert_eq!(again["next_seq"], continued["next_seq"]);
        let final_page = ok(l.top(&[
            "audit",
            "logs",
            "--after-seq",
            &again["next_seq"].to_string(),
        ]));
        assert_eq!(final_page["entries"], json!([]));
        assert_eq!(final_page["next_seq"], again["next_seq"]);
    })
    .await
}

fn long_feed(l: &Lab) {
    let from = H - 30000;
    let frames: Vec<_> = (0..320)
        .map(|i| {
            json!({
                "instrument_id":BTC,"ts_ms":from+10*i,"bid":"49999","ask":"50001","size":"2"
            })
        })
        .collect();
    let script = json!({
        "from_ms":from,"to_ms":from+5000,"initial_balance":"100000",
        "max_order_notional":"2000","max_market_exposure":"5000",
        "max_adverse_price_bps":"500","max_spread_bps":"200",
        "instruments":{(BTC):5,"ETH-USD-PERP.HYPERLIQUID":4},
        "frames":frames,"plan":[
            {"instrument_id":BTC,"event_ms":H-3_600_000,"hourly_rate":"0","oracle_price":"50000"},
            {"instrument_id":"ETH-USD-PERP.HYPERLIQUID","event_ms":H-3_600_000,"hourly_rate":"0","oracle_price":"3000"}
        ]
    });
    fs::write(l.remote.join("feed.json"), script.to_string()).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn strategy_cursor_follow_stop_and_persisted_pages_after_daemon_restart() {
    scenario(|l| {
        project(l);
        // Runtime summaries use one actual Paper input per row, independent of the JS log limiter.
        long_feed(l);
        l.launch("paper", true);
        let artifact = deploy(l);
        let run = start(l, &format!("--artifact {artifact} --decision-log all"));
        l.complete(320);
        l.fault(Fault::WidePage);
        let page = ok(l.top(&["strat", "logs", &run, "--tail", "300"]));
        assert_pages(l);
        assert_eq!(page["run_id"], run);
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 300);
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!(entry["run_id"], run);
            assert_eq!(entry["fields"]["frame_index"], i + 20);
            if i > 0 {
                assert!(entry["seq"].as_u64().unwrap() > entries[i - 1]["seq"].as_u64().unwrap());
            }
        }
        assert_eq!(page["next_seq"], entries.last().unwrap()["seq"]);
        l.fault(Fault::Clean);
        let cursor = entries[49]["seq"].to_string();
        let query = [
            "strat",
            "logs",
            &run,
            "--after-seq",
            &cursor,
            "--tail",
            "300",
            "--grep",
            "step_decision",
        ];
        let more = ok(l.top(&query));
        assert_eq!(more["entries"], json!(entries[50..]));
        assert_eq!(more["has_more"], false);
        let offline = l.top(&["strat", "logs", &run, "--offline"]);
        rejected(&offline, "invalid_input");
        l.fault(Fault::Clean);
        let mut follow = l.follow(&run);
        let deadline = Instant::now() + WAIT;
        while l.trace.lock().unwrap().pages.len() < 2 {
            assert!(
                follow.running() && Instant::now() < deadline,
                "follow exited or never polled"
            );
            thread::sleep(Duration::from_millis(30));
        }
        stop(l, &run);
        assert!(follow.finish());
        let text = fs::read_to_string(l.path().join("follow.txt")).unwrap();
        assert!(
            text.contains("step_decision") && text.contains("stopped"),
            "{text}"
        );
        let final_page = ok(l.top(&[
            "strat",
            "logs",
            &run,
            "--after-seq",
            &page["next_seq"].to_string(),
        ]));
        assert_eq!(
            final_page["entries"].as_array().unwrap().last().unwrap()["msg"],
            "stopped"
        );
        l.restart();
        let history = ok(l.top(&[
            "strat",
            "logs",
            &run,
            "--tail",
            "300",
            "--grep",
            "step_decision",
        ]));
        assert_eq!(history["entries"], page["entries"]);
        let wildcard = ok(l.top(&[
            "strat",
            "logs",
            "*",
            "--tail",
            "300",
            "--grep",
            "step_decision",
        ]));
        assert_eq!(wildcard["entries"], page["entries"]);
        let resumed = ok(l.top(&query));
        assert_eq!(resumed["entries"], more["entries"]);
    })
    .await
}

// The CLI test target deliberately has no Arrow dependency. These tiny uncompressed
// L2 files encode the same rows as support/l2.rs (one px/sz/n level per side).
// Check source timestamps and quotes again against every replayed frame below.
fn book(path: &Path, rows: &[(i64, &str, &str)]) {
    let bytes: &[u8] = match path.file_stem().unwrap().to_str().unwrap() {
        "ETH" => {
            assert_eq!(rows.len(), 3);
            include_bytes!("fixtures/pr09/ETH.parquet")
        }
        "BTC" => {
            assert_eq!(rows.len(), 14);
            include_bytes!("fixtures/pr09/BTC.parquet")
        }
        _ => unreachable!(),
    };
    fs::write(path, bytes).unwrap();
}

fn verify_decisions(cloud: &[StrategyLogEntry], local: &[StrategyLogEntry], frames: &[Value]) {
    assert!(cloud.len() >= 12);
    assert_eq!(cloud.len(), frames.len());
    verify_step_decision_parity(cloud, local).unwrap();
    let mut actions = 0_u64;
    let mut denials = Vec::new();
    for (i, (e, q)) in cloud.iter().zip(frames).enumerate() {
        assert_eq!(e.source, LogSource::Runtime);
        assert_eq!(e.line.level, LogLevel::Info);
        assert!(e.line.hook.is_none());
        assert_eq!(e.line.msg, "step_decision");
        let fields = &e.line.fields;
        assert!(serde_json::to_vec(fields).unwrap().len() < 512);
        assert_eq!(fields["event"], "step_decision");
        assert_eq!(fields["frame_index"], i);
        assert_eq!(fields["frame_ts_ms"], q["ts_ms"]);
        assert_eq!(
            fields["bbo"][q["instrument_id"].as_str().unwrap()],
            json!([q["bid"], q["ask"]])
        );
        let n = fields["action_count"].as_u64().unwrap();
        actions += n;
        let hash = fields["actions_sha256"].as_str().unwrap();
        assert_eq!(hash.len(), 64);
        assert!(
            hash.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert_eq!(hash == sha(b"[]"), n == 0, "frame {i}");
        if let Some(codes) = fields.get("denials") {
            denials.extend(
                codes
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap()),
            );
        }
    }
    assert_eq!(actions, 9);
    assert_eq!(
        denials,
        [
            "strategy_not_warmed",
            "risk_order_notional",
            "risk_adverse_price"
        ]
    );
    // A comparison which only checks length, or silently skips a divergent frame, must fail.
    let mut changed = cloud.to_vec();
    let wrong = sha(b"synthetic divergent action");
    changed[1]
        .line
        .fields
        .insert("actions_sha256".into(), json!(wrong));
    let error = verify_step_decision_parity(&changed, local).unwrap_err();
    for detail in [
        "frame_index",
        "frame_ts_ms",
        &wrong,
        cloud[1].line.fields["actions_sha256"].as_str().unwrap(),
    ] {
        assert!(error.contains(detail), "{error}");
    }
    assert!(verify_step_decision_parity(&cloud[1..], local).is_err());
    assert!(verify_step_decision_parity(&[], &[]).is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn cloud_runtime_decisions_equal_local_prebuilt_replay_without_trace_files() {
    scenario(|l| {
        let frames = fixture(&l.client, book);
        fs::rename(l.client.join("feed.json"), l.remote.join("feed.json")).unwrap();
        l.launch("backtest", false);
        l.launch("paper", true);
        let built = ok(l.execute(l.local().args(["--json", "strat", "build", "./pair"]), ""));
        let artifact = deploy(l);
        assert_eq!(
            artifact,
            format!("pair@{}", built["bundle_sha256"].as_str().unwrap())
        );
        let run = start(l, &format!("--artifact {artifact} --decision-log all"));
        let complete = l.complete(frames.len());
        assert_eq!(complete["funding"].as_array().unwrap().len(), 1);
        assert_eq!(complete["funding"][0]["settlement"]["event_ms"], H);
        stop(l, &run);
        let mut page = ok(l.top(&[
            "strat",
            "logs",
            &run,
            "--source",
            "runtime",
            "--grep",
            "step_decision",
            "--tail",
            "500",
        ]));
        let cloud: Vec<StrategyLogEntry> = serde_json::from_value(page["entries"].take()).unwrap();
        assert!(cloud.iter().all(|e| e.run_id == run));
        l.fault(Fault::Clean);
        let report = ok(l.execute(
            l.local().args([
                "strat",
                "bt",
                "run",
                "--json",
                "--strategy",
                "./pair",
                "--prebuilt",
                "--bind",
                "signal=ETH,exec=BTC",
                "--data-dir",
                ".",
                "--from",
                &FROM.to_string(),
                "--to",
                &TO.to_string(),
                "--balance",
                "100000",
                "--max-order-notional",
                "2000",
                "--max-market-exposure",
                "5000",
                "--submit-latency-ms",
                "0",
                "--chunk-frames",
                "1",
                "--decision-log",
                "all",
                "--export-logs",
                "local_logs.jsonl",
            ]),
            "",
        ));
        assert_eq!(report["summary"]["fill_count"], 3);
        assert_eq!(
            report["ledger"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|v| v["event"] == "Funding")
                .count(),
            1
        );
        assert_eq!(
            l.trace.lock().unwrap().infos,
            0,
            "backtest contacted remote daemon"
        );
        let local: Vec<StrategyLogEntry> = fs::read_to_string(l.client.join("local_logs.jsonl"))
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        verify_decisions(&cloud, &local, &frames);
    })
    .await
}
