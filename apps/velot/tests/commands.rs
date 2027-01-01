// SPDX-License-Identifier: LGPL-3.0-or-later
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output, Stdio},
};
use velo_command::{
    sdk_assets::{SDK_SHA256, SDK_VERSION},
    strategy_project::ProjectContext,
    test_project::write_test_strategy_project,
};

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_velot"))
}

fn success(out: Output) -> Value {
    assert!(out.status.success(), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn build_fingerprint_and_argument_contract() {
    let info = success(binary().arg("--build-info").output().unwrap());
    assert_eq!(info["daemon_kind"], "velot");
    assert_eq!(info["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(info["ipc_schema_version"], 1);
    assert_eq!(info["engine_parity_version"], 1);
    assert_eq!(info["sdk_version"], SDK_VERSION);
    assert_eq!(info["sdk_sha256"], *SDK_SHA256);
    assert_eq!(
        info["capabilities"],
        json!(["backtest_jobs_v1", "backtest_jobs_v2"])
    );
    for args in [
        &["--build-info", "serve"][..],
        &["--build-info", "--max-jobs", "1"],
        &["--max-jobs", "0"],
        &["serve", "--memory-limit-mib", "0"],
        &["serve", "--max-jobs", "0"],
        &["--memory-limit-mib", "0"],
        &["run", "--strategy"],
    ] {
        let out = binary().args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?} {out:?}");
    }
    for mode in ["run", "opt"] {
        let out = binary().args([mode, "--help"]).output().unwrap();
        assert!(out.status.success(), "{out:?}");
        let usage = String::from_utf8(out.stdout).unwrap();
        assert!(
            usage.contains(&format!("velot {mode}")) && usage.contains("--strategy"),
            "{usage}"
        );
    }
}

fn project(root: &Path) {
    write_test_strategy_project(
        root.join("demo"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  params: { bias: { type: "integer", default: 1, min: -10, max: 10 } },
  on_quote() {}
});"#,
    )
    .unwrap();
}

fn job(root: &Path, mode: &str, extra: &[&str]) -> Output {
    binary()
        .current_dir(root)
        .args([
            mode,
            "--strategy",
            "demo",
            "--parquet",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../crates/velo-backtest/tests/fixtures/opt_l2.parquet"
            ),
            "--from",
            "1704083260000",
            "--to",
            "1704083290000",
            "--funding-catalog",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../crates/velo-backtest/tests/fixtures/short-funding"
            ),
            "--json",
        ])
        .args(extra)
        .output()
        .unwrap()
}

#[test]
fn headless_jobs_are_deterministic_and_exports_publish_together() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    let run = success(job(
        root,
        "run",
        &[
            "--report-dir",
            "report",
            "--export-logs",
            "report/logs.jsonl",
        ],
    ));
    assert!(run["summary"]["frames"].as_u64().unwrap() > 0);
    for (_, _, name) in velo_command::jobs::REPORT_FILES {
        assert!(root.join("report").join(name).metadata().unwrap().len() > 0);
    }
    assert!(root.join("report/logs.jsonl").is_file());
    let again = success(job(root, "run", &["--export-json", "summary.json"]));
    assert_eq!(run["summary"], again["summary"]);
    let previous = fs::read(root.join("summary.json")).unwrap();
    let rejected = job(
        root,
        "run",
        &[
            "--export-json",
            "summary.json",
            "--export-trades",
            "summary.json",
        ],
    );
    assert_eq!(rejected.status.code(), Some(2));
    assert_eq!(fs::read(root.join("summary.json")).unwrap(), previous);
    let opt = |jobs| success(job(root, "opt", &["--param", "bias=1,2,3", "--jobs", jobs]));
    let serial = opt("1");
    let parallel = success(job(
        root,
        "opt",
        &["--param", "bias=1,2,3", "--report-dir", "optimization"],
    ));
    let saved: Value =
        serde_json::from_slice(&fs::read(root.join("optimization/summary.json")).unwrap()).unwrap();
    assert_eq!(saved, parallel);
    assert_eq!(serial["trials"], parallel["trials"]);
    let invalid = job(root, "run", &["--unknown-argument"]);
    assert_eq!(invalid.status.code(), Some(2));
    assert_eq!(serial["completed_trials"], 3);
    if std::thread::available_parallelism().is_ok_and(|n| n.get() >= 3) {
        assert_eq!(serial["trials"], opt("2")["trials"]);
    }
}

fn test_input(root: &Path, body: &str) -> Value {
    let project = ProjectContext::resolve(root, Some(&root.join("demo"))).unwrap();
    let entry = "src/strategy.test.ts";
    fs::write(
        project.root.join(entry),
        format!(
            r#"import {{test, assert}} from "@velo/strategy-sdk/testing";
test("sample", () => {{ {body} }});
"#
        ),
    )
    .unwrap();
    let built = velo_strategy_bundler::build(&velo_strategy_bundler::Project {
        test_mode: true,
        sourcemap: true,
        entry,
        ..project.compiler()
    })
    .unwrap();
    json!({"code":built.code,"sha256":built.meta["bundle_sha256"],"map":built.map,"timeout_ms":300,"filter":"","bail":false})
}

fn test_process(stream: bool, input: &str) -> Output {
    let mut child = binary()
        .arg("test")
        .args(stream.then_some("--jsonl"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn isolated_v8_requests_map_errors_and_recover_after_timeout() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path());
    let pass = test_input(dir.path(), "assert.equal(1, 1);");
    let fail = test_input(dir.path(), "assert.equal(1, 2);");
    let hang = test_input(dir.path(), "while (true) {}");
    assert_eq!(
        success(test_process(false, &pass.to_string()))[0]["passed"],
        true
    );
    let output = test_process(true, &format!("{fail}\n{hang}\n{pass}\n"));
    assert!(output.status.success(), "{output:?}");
    let rows: Vec<Value> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    for (row, reason) in rows
        .iter()
        .zip(["src/strategy.test.ts:", "execution time limit"])
    {
        assert_eq!(row["Ok"][0]["passed"], false);
        assert!(
            row["Ok"][0]["error"].as_str().unwrap().contains(reason),
            "{row}"
        );
    }
    assert_eq!(rows[2]["Ok"][0]["passed"], true);
    assert!(!test_process(true, &pass.to_string()).status.success());
}
