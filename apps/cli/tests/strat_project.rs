//! End-to-end local commands. No daemon, network, Node, or package installation.
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    time::SystemTime,
};
use tempfile::tempdir;
use velo_command::{
    sdk_assets::{SDK_PACKAGE, SDK_SHA256, SDK_SOURCE, SDK_TESTING, SDK_VERSION},
    strategy_project::{MANIFEST, ProjectContext, discover_project_root},
};

fn cli(cwd: &Path, args: &[&str]) -> Output {
    let data = cwd.join("must-not-create-daemon-state");
    let output = Command::new(env!("CARGO_BIN_EXE_velo"))
        .current_dir(cwd)
        .env("VELO_DAEMON_BIN", data.join("no-velod"))
        .env("VELO_ALIASES_FILE", cwd.join("aliases.json"))
        .env("VELO_DATA_DIR", &data)
        .env("VELO_IPC_NAMESPACE", "invalid/namespace")
        .args(args)
        .output()
        .unwrap();
    assert!(!data.exists(), "{args:?} touched daemon state");
    output
}

fn session(cwd: &Path, input: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_velo"))
        .current_dir(cwd)
        .env("VELO_DAEMON_BIN", cwd.join("no-velod"))
        .env("VELO_ALIASES_FILE", cwd.join("aliases.json"))
        .env("VELO_DATA_DIR", cwd.join("session-data"))
        .env(
            "VELO_IPC_NAMESPACE",
            format!("local-{}", std::process::id()),
        )
        .args(["--environment", "paper", "--stdin"])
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

fn reject_in_session(cwd: &Path, input: &str, reason: &str) {
    let output = session(cwd, input);
    assert!(
        !output.status.success() && String::from_utf8_lossy(&output.stderr).contains(reason),
        "{input}: {output:?}"
    );
}

#[test]
fn only_runtime_controls_and_project_list_require_a_session() {
    let dir = tempdir().unwrap();
    let cwd = dir.path();
    fs::write(cwd.join("aliases.json"),r#"{"launch":"strat start demo -s BTC","tail":"strat logs * --offline","projects":"strat list","watch":"strat status --watch"}"#).unwrap();
    let rejected = |args: &[&str], hint: &str| {
        let output = cli(cwd, args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        if args.contains(&"--json") {
            assert!(output.stderr.is_empty());
            let envelope: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(envelope["ok"], false);
            assert!(
                envelope["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains(hint)
            );
            return;
        }
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(hint),
            "{args:?}: {output:?}"
        );
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
    };
    for input in [
        "strat",
        "strat start demo -s BTC",
        "strat stop *",
        "strat pause demo",
        "strat resume demo",
        "strat set demo -p qty=1",
        "strat status",
        "strat status --watch",
        "strat list",
        "strat unknown",
        "strat start --help",
        "strat list -h",
    ] {
        let split = input.split_whitespace().collect::<Vec<_>>();
        rejected(&split, "velo start");
        rejected(&[input], "velo start");
    }
    for input in [
        "--environment paper strat start demo",
        "--json strat status",
        "--json strat list",
        "launch",
        "--environment paper launch",
        "projects",
        "--no-autostart watch",
    ] {
        rejected(&input.split_whitespace().collect::<Vec<_>>(), "velo start");
    }
    for args in [
        &["--json", "strat", "logs", "*", "--offline"][..],
        &["--json", "tail"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_velo"))
            .current_dir(cwd)
            .env("VELO_DATA_DIR", cwd)
            .env("VELO_ALIASES_FILE", cwd.join("aliases.json"))
            .env("VELO_IPC_NAMESPACE", "pr09-logs")
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let row: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(row["command"], "strat.logs");
        assert_eq!(row["data"]["entries"], json!([]));
    }
    let remote = cli(
        cwd,
        &[
            "--json",
            "--target",
            "cloud",
            "strat",
            "logs",
            "*",
            "--offline",
        ],
    );
    let row: serde_json::Value = serde_json::from_slice(&remote.stdout).unwrap();
    assert_eq!(row["error"]["code"], "invalid_input");
    for input in ["strat sdk", "strat sdk sync", "strat sdk sync --help"] {
        rejected(
            &input.split_whitespace().collect::<Vec<_>>(),
            "velo strat build",
        );
        rejected(&[input], "velo strat build");
    }
    rejected(&["strat", "bt", "unknown"], "velo strat bt run");
    rejected(&["strat", "bt"], "velo strat bt run");
    rejected(&["--json", "strat sdk sync"], "velo strat build");
    rejected(
        &["--environment", "paper", "strat start demo"],
        "velo start",
    );
}

#[test]
fn help_separates_shell_from_session_and_list_is_local() {
    let dir = tempdir().unwrap();
    let cwd = dir.path();
    for args in [
        &["--help"][..],
        &["help"],
        &["help", "strat"],
        &["strat", "-h"],
        &["strat", "--help"],
    ] {
        let output = cli(cwd, args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        let help = String::from_utf8(output.stdout).unwrap();
        for word in [
            "velo strat init",
            "velo strat test",
            "velo strat build",
            "velo strat bt run",
            "velo strat bt opt",
            "velo start",
            "--stdin",
            "strat logs",
            "strat list",
        ] {
            assert!(help.contains(word), "{args:?}: {help}");
        }
        assert!(!help.contains("sdk sync") && !help.contains("velo strat start"));
    }
    for cmd in ["init", "build", "test", "bt", "deploy", "logs"] {
        ok(cwd, &["strat", cmd, "--help"]);
        ok(cwd, &["help", "strat", cmd]);
    }
    ok(cwd, &["strat init demo"]);
    let output = session(
        cwd,
        "help\nhelp strat\nhelp strat start\nstrat logs --help\nstrat list .\n",
    );
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(text.matches("velo strat bt opt").count(), 2, "{text}");
    assert_eq!(text.matches("strat status [--watch]").count(), 2);
    assert!(
        text.contains("Usage: strat start") && text.contains("Usage: strat logs"),
        "{text}"
    );
    assert!(
        !text.contains("velo strat start")
            && text.contains("velo strat logs")
            && text.contains("velo strat deploy")
    );
    reject_in_session(cwd, "strat set", "Usage: strat set");
    assert!(text.contains("demo 0.1.0") && text.contains("dist: missing or invalid"));
}

fn ok(cwd: &Path, args: &[&str]) {
    let output = cli(cwd, args);
    assert!(output.status.success(), "{args:?}: {output:?}");
}

fn reject(cwd: &Path, args: &[&str], reason: &str) {
    let output = cli(cwd, args);
    assert!(!output.status.success(), "{args:?}: {output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(reason),
        "{args:?}: {output:?}"
    );
}

fn read_json(dir: &Path, file: &str) -> Value {
    serde_json::from_slice(&fs::read(dir.join(file)).unwrap()).unwrap()
}

fn check_sdk(root: &Path) {
    let sdk = root.join(".velo/sdk");
    let source = fs::read(sdk.join("index.ts")).unwrap();
    assert_eq!(source, SDK_SOURCE.as_bytes());
    assert_eq!(format!("{:x}", Sha256::digest(source)), *SDK_SHA256);
    assert_eq!(
        fs::read_to_string(sdk.join("testing.ts")).unwrap(),
        SDK_TESTING
    );
    assert_eq!(
        fs::read_to_string(sdk.join("package.json")).unwrap(),
        SDK_PACKAGE
    );
    assert_eq!(
        read_json(&sdk, ".sdk-meta.json"),
        json!({
            "sdk_version": SDK_VERSION, "sdk_sha256": *SDK_SHA256, "velo_version": env!("CARGO_PKG_VERSION")
        })
    );
}

#[test]
fn offline_templates_are_single_entry_projects_with_complete_type_paths() {
    let tmp = tempdir().unwrap();
    let base = tmp.path();
    ok(base, &["strat", "init", "demo-strat"]);
    let multi = base.join("multi role");
    fs::create_dir(&multi).unwrap();
    ok(
        &multi,
        &[
            "strat",
            "init",
            ".",
            "--template",
            "multi-role",
            "--name",
            "mm",
        ],
    );
    for (root, name, roles) in [
        (base.join("demo-strat"), "demo-strat", false),
        (multi, "mm", true),
    ] {
        assert_eq!(
            read_json(&root, MANIFEST),
            json!({
                "schema_version":1, "name":name, "version":"0.1.0", "entry":"src/index.ts",
                "indicators_dir":"indicators", "bundle":{"out_dir":"dist","tier":"standard","sourcemap":true},
                "sandbox":{"deterministic_clock":"deny"}
            })
        );
        let entry = fs::read_to_string(root.join("src/index.ts")).unwrap();
        assert_eq!(entry.matches("export default defineStrategy(").count(), 1);
        assert_eq!(entry.contains("roles:"), roles);
        assert!(root.join("src/signals/momentum.ts").is_file());
        assert!(root.join("src/risk/sizing.ts").is_file());
        assert!(root.join("indicators/spread-zscore.ts").is_file());
        assert!(root.join("tests/strategy.test.ts").is_file());
        assert!(!root.join("node_modules").exists());
        let package = read_json(&root, "package.json");
        assert_eq!(package["name"], name);
        assert_eq!(
            package["devDependencies"]["@velo/strategy-sdk"],
            "file:./.velo/sdk"
        );
        assert_eq!(package["scripts"]["typecheck"], "tsc --noEmit");
        let ts = read_json(&root, "tsconfig.json");
        assert_eq!(
            ts["compilerOptions"]["paths"],
            json!({
                "@velo/strategy-sdk": ["./.velo/sdk/index.ts"],
                "@velo/strategy-sdk/testing": ["./.velo/sdk/testing.ts"],
                "@velo/indicators/*": ["./indicators/*"]
            })
        );
        check_sdk(&root);
    }
    reject(base, &["init", "other"], "init");
    reject(base, &["strat", "init"], "<DIR>");
    reject(
        base,
        &["strat", "init", "other", "--name", "bad.name"],
        "--name",
    );
    assert!(!base.join("other").exists());
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, (SystemTime, Option<[u8; 32]>)> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            let hash = if meta.is_dir() {
                dirs.push(path.clone());
                None
            } else {
                Some(Sha256::digest(fs::read(&path).unwrap()).into())
            };
            files.insert(path, (meta.modified().unwrap(), hash));
        }
    }
    files
}

#[test]
fn init_refuses_both_creation_orders_without_touching_the_first_project() {
    for (parent, child) in [
        ("collection", "collection/subproject"),
        ("other", "other/.velo/sdk"),
        ("deep", "deep/src/a/b/c/strategy"),
    ] {
        for (first, second) in [(child, parent), (parent, child)] {
            let tmp = tempdir().unwrap();
            let base = tmp.path();
            ok(base, &["strat", "init", first]);
            let before = snapshot(base);
            for flags in [&["--force"][..], &[]] {
                let mut args = vec!["strat", "init", second];
                args.extend_from_slice(flags);
                reject(base, &args, "ERR_ALREADY_IN_PROJECT");
                assert_eq!(snapshot(base), before, "{first} then {args:?}");
            }
        }
    }
}

#[test]
fn init_stops_at_directory_loops_outside_template_paths() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path().join("parent/cache");
    fs::create_dir_all(&dir).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("..", dir.join("loop")).unwrap();
    #[cfg(windows)]
    assert!(
        Command::new("cmd.exe")
            .current_dir(&dir)
            .args(["/d", "/c", "mklink", "/J", "loop", ".."])
            .output()
            .unwrap()
            .status
            .success()
    );
    reject(
        tmp.path(),
        &["strat", "init", "parent", "--force"],
        "symlink or junction",
    );
    assert!(!tmp.path().join("parent/.velo").exists());
}

#[test]
fn init_fails_closed_on_unreadable_subtrees() {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    #[cfg(windows)]
    use std::os::windows::fs::OpenOptionsExt;

    let tmp = tempdir().unwrap();
    let dir = tmp.path().join("parent/locked");
    fs::create_dir_all(&dir).unwrap();
    #[cfg(windows)]
    let _lock = fs::File::options()
        .read(true)
        .share_mode(0)
        .custom_flags(0x02000000) // FILE_FLAG_BACKUP_SEMANTICS opens a directory.
        .open(&dir)
        .unwrap();
    #[cfg(unix)]
    {
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o100)).unwrap();
        if fs::read_dir(&dir).is_ok() {
            // A privileged test process can bypass directory permissions.
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
            return;
        }
    }
    reject(
        tmp.path(),
        &["strat", "init", "parent", "--force"],
        "cannot inspect",
    );
    assert!(!tmp.path().join("parent/.velo").exists());
    #[cfg(unix)]
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
}

#[cfg(unix)]
#[test]
fn init_does_not_create_missing_components_to_resolve_parent_traversal() {
    let tmp = tempdir().unwrap();
    ok(tmp.path(), &["strat", "init", "group/project"]);
    let before = snapshot(tmp.path());
    reject(
        tmp.path(),
        &["strat", "init", "missing/../group", "--force"],
        "cannot resolve ..",
    );
    assert_eq!(snapshot(tmp.path()), before);
}

#[test]
fn init_refuses_enclosing_projects_even_beyond_discovery_limit() {
    let tmp = tempdir().unwrap();
    let base = tmp.path();
    ok(base, &["strat", "init", "project"]);
    let root = base.join("project");
    for cwd in [&root, &root.join("src")] {
        reject(cwd, &["strat", "init"], "ERR_ALREADY_IN_PROJECT");
        reject(
            cwd,
            &["strat", "init", "nested", "--force"],
            "ERR_ALREADY_IN_PROJECT",
        );
        reject(
            cwd,
            &["strat", "init", "../../outside"],
            "ERR_ALREADY_IN_PROJECT",
        );
    }
    reject(
        base,
        &["strat", "init", "project/new/nested", "--force"],
        "ERR_ALREADY_IN_PROJECT",
    );
    assert!(!root.join("new").exists());
    let mut deep = root.clone();
    for _ in 0..31 {
        deep.push("d");
    }
    fs::create_dir_all(&deep).unwrap();
    assert_eq!(
        discover_project_root(&deep).unwrap(),
        Some(root.canonicalize().unwrap())
    );
    deep.push("d");
    fs::create_dir(&deep).unwrap();
    assert_eq!(discover_project_root(&deep).unwrap(), None);
    reject(&deep, &["strat", "init", "other"], "ERR_ALREADY_IN_PROJECT");
}

#[test]
fn force_only_regenerates_template_paths_and_protects_nonempty_src() {
    let tmp = tempdir().unwrap();
    let base = tmp.path();
    let root = base.join("partial");
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(root.join("src/index.ts"), "mine").unwrap();
    fs::write(root.join("package.json"), "unchanged").unwrap();
    reject(
        base,
        &["strat", "init", "partial", "--force"],
        "non-empty src",
    );
    assert_eq!(fs::read(root.join("src/index.ts")).unwrap(), b"mine");
    assert_eq!(fs::read(root.join("package.json")).unwrap(), b"unchanged");
    assert!(!root.join(MANIFEST).exists());

    let other = base.join("other");
    fs::create_dir(&other).unwrap();
    fs::create_dir_all(other.join(".velo/sdk")).unwrap();
    fs::write(other.join(".velo/sdk/.sdk-meta.json"), "{}").unwrap();
    fs::write(other.join(".velo/sdk/index.ts"), "stale").unwrap();
    fs::write(other.join("keep"), "keep").unwrap();
    fs::write(other.join("tsconfig.json"), "{}").unwrap();
    reject(base, &["strat", "init", "other"], "not empty");
    ok(base, &["strat", "init", "other", "--force"]);
    check_sdk(&other);
    assert_eq!(fs::read(other.join("keep")).unwrap(), b"keep");
    assert_eq!(
        read_json(&other, "tsconfig.json")["compilerOptions"]["strict"],
        true
    );
}

#[test]
fn build_sync_requires_a_root_and_repairs_drift_without_touching_the_wrong_project() {
    let tmp = tempdir().unwrap();
    let base = tmp.path();
    reject(base, &["strat", "build"], "ERR_NOT_IN_STRATEGY_PROJECT");
    for name in ["one", "two"] {
        ok(base, &["strat", "init", name]);
        fs::write(base.join(name).join(".velo/sdk/index.ts"), "drift").unwrap();
    }
    let one = base.join("one");
    let src = one.join("src/signals");
    let two = base.join("two");
    ok(&src, &["strat", "build", "../../../two"]);
    check_sdk(&two);
    let index = one.join(".velo/sdk/index.ts");
    assert_eq!(fs::read(&index).unwrap(), b"drift");
    ok(&src, &["strat", "build"]);
    check_sdk(&one);
    let modified = fs::metadata(&index).unwrap().modified().unwrap();
    ok(base, &["strat", "build", "one"]);
    assert_eq!(fs::metadata(&index).unwrap().modified().unwrap(), modified);
    for name in ["package.json", "testing.ts", ".sdk-meta.json"] {
        fs::write(one.join(".velo/sdk").join(name), "drift").unwrap();
    }
    ok(&one.join("tests"), &["strat", "build"]);
    check_sdk(&one);
    let sdk = one.join(".velo/sdk");
    fs::rename(&sdk, one.join("old-sdk")).unwrap();
    ok(&one, &["strat", "build"]);
    check_sdk(&one);
    for file in ["index.ts", "testing.ts", "package.json", ".sdk-meta.json"] {
        fs::remove_file(sdk.join(file)).unwrap();
        ok(&one, &["strat", "build"]);
        check_sdk(&one);
    }
    for field in ["sdk_version", "sdk_sha256", "velo_version"] {
        let mut meta = read_json(&sdk, ".sdk-meta.json");
        meta[field] = json!("outdated");
        fs::write(sdk.join(".sdk-meta.json"), meta.to_string()).unwrap();
        ok(&one, &["strat", "build"]);
        check_sdk(&one);
    }
    for bad in ["src", "src/index.ts", "unknown"] {
        reject(&one, &["strat", "build", bad], "ERR_EXPECTED_PROJECT_ROOT");
    }
    reject(
        &one,
        &["strat", "build", "demo.velo.mjs"],
        "ERR_BUNDLE_FILE_NOT_ACCEPTED",
    );
}

#[test]
fn sdk_sync_preflights_links_before_repairing_any_files() {
    let tmp = tempdir().unwrap();
    let root = tmp.path().join("demo");
    ok(tmp.path(), &["strat", "init", "demo"]);
    let sdk = root.join(".velo/sdk");
    let outside = tmp.path().join("outside");
    fs::write(&outside, "untouched").unwrap();
    fs::write(sdk.join("index.ts"), "stale").unwrap();
    fs::remove_file(sdk.join(".sdk-meta.json")).unwrap();
    fs::hard_link(&outside, sdk.join(".sdk-meta.json")).unwrap();
    reject(&root, &["strat", "build"], "hard link");
    assert_eq!(fs::read(&outside).unwrap(), b"untouched");
    assert_eq!(fs::read(sdk.join("index.ts")).unwrap(), b"stale");
    let external_dir = tmp.path().join("external-sdk");
    fs::rename(&sdk, &external_dir).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&external_dir, &sdk).unwrap();
    #[cfg(windows)]
    assert!(
        Command::new("cmd.exe")
            .current_dir(root.join(".velo"))
            .args(["/d", "/c", "mklink", "/J", "sdk", r"..\..\external-sdk"])
            .output()
            .unwrap()
            .status
            .success()
    );
    reject(&root, &["strat", "build"], "symlink");
    assert_eq!(fs::read(external_dir.join("index.ts")).unwrap(), b"stale");
    assert!(!root.join("dist").exists());
}

#[test]
fn malformed_or_escaping_manifest_cannot_authorize_sync() {
    let tmp = tempdir().unwrap();
    let root = tmp.path().join("demo");
    ok(tmp.path(), &["strat", "init", "demo"]);
    let manifest = read_json(&root, MANIFEST);
    let index = root.join(".velo/sdk/index.ts");
    fs::write(&index, "unchanged").unwrap();
    for (key, value) in [
        ("entry", json!("../demo/src/index.ts")),
        ("entry", json!("src")),
        ("entry", json!("missing.ts")),
        ("indicators_dir", json!("C:/tmp")),
        ("bundle", json!({"out_dir":"../dist"})),
        ("entry", json!(["a.ts", "b.ts"])),
    ] {
        let mut bad = manifest.clone();
        bad[key] = value;
        fs::write(root.join(MANIFEST), bad.to_string()).unwrap();
        reject(&root, &["strat", "build"], MANIFEST);
        assert_eq!(fs::read(&index).unwrap(), b"unchanged");
    }
    reject(&root, &["strat", "init"], "ERR_ALREADY_IN_PROJECT");
}

#[test]
fn refuses_symlinked_manifest_entry_sdk_and_output_parents() {
    #[cfg(unix)]
    use std::os::unix::fs::{symlink as link_dir, symlink as link_file};
    #[cfg(windows)]
    use std::os::windows::fs::{symlink_dir as link_dir, symlink_file as link_file};

    let tmp = tempdir().unwrap();
    let base = tmp.path();
    let root = base.join("demo");
    ok(base, &["strat", "init", "demo"]);
    let fake = base.join("fake");
    fs::create_dir(&fake).unwrap();
    let result = link_file(root.join(MANIFEST), fake.join(MANIFEST));
    #[cfg(windows)]
    if result
        .as_ref()
        .is_err_and(|e| e.raw_os_error() == Some(1314))
    {
        // Windows without Developer Mode or SeCreateSymbolicLinkPrivilege.
        return;
    }
    result.unwrap();
    reject(&fake, &["strat", "build"], "symlink");
    let outside = base.join("outside");
    fs::create_dir(&outside).unwrap();
    let partial = base.join("partial");
    fs::create_dir(&partial).unwrap();
    link_dir(&outside, partial.join(".velo")).unwrap();
    reject(base, &["strat", "init", "partial", "--force"], "symlink");
    assert!(!outside.join("sdk").exists());
    let sdk = root.join(".velo/sdk");
    fs::rename(&sdk, outside.join("sdk")).unwrap();
    link_dir(outside.join("sdk"), &sdk).unwrap();
    let external = outside.join("sdk/index.ts");
    fs::write(&external, "untouched").unwrap();
    reject(&root, &["strat", "build"], "symlink");
    assert_eq!(fs::read(&external).unwrap(), b"untouched");
    let entry = root.join("src/index.ts");
    fs::rename(&entry, outside.join("entry.ts")).unwrap();
    link_file(outside.join("entry.ts"), &entry).unwrap();
    assert!(
        ProjectContext::resolve(&root, None)
            .unwrap_err()
            .to_string()
            .contains("symlink")
    );
}

#[test]
fn build_and_loader_agree_on_global_chains_and_compiled_probes() {
    let dir = tempdir().unwrap();
    ok(dir.path(), &["strat", "init", "demo"]);
    let root = dir.path().join("demo");
    let entry = root.join("src/index.ts");
    for (expr, kind) in [
        ("globalThis.globalThis.Date.now()", "NONDETERMINISTIC_CLOCK"),
        ("new globalThis.globalThis.Date()", "NONDETERMINISTIC_CLOCK"),
        (
            "(globalThis['globalThis'].Date)()",
            "NONDETERMINISTIC_CLOCK",
        ),
        (
            "globalThis?.globalThis?.performance.now()",
            "NONDETERMINISTIC_CLOCK",
        ),
        (
            "globalThis.globalThis.Intl.DateTimeFormat().resolvedOptions()",
            "NONDETERMINISTIC_CLOCK",
        ),
        ("globalThis.globalThis.globalThis.eval('1')", "DYNAMIC_CODE"),
        (
            "globalThis['globalThis'].globalThis.Function('')",
            "DYNAMIC_CODE",
        ),
        (
            "(globalThis?.globalThis).globalThis.globalThis.process",
            "FORBIDDEN_GLOBAL",
        ),
    ] {
        let code = format!("export default {expr};");
        let expected = format!("ERR_SANDBOX_{kind}");
        fs::write(&entry, &code).unwrap();
        reject(&root, &["strat", "build"], &expected);
        let err = velo_strategy_bundler::audit_bundle(code.as_bytes()).unwrap_err();
        assert!(err.starts_with(&expected), "{expr}: {err}");
    }
    fs::write(
        &entry,
        r#"
        if (typeof process !== "undefined") process.exit();
        if (typeof Atomics !== "undefined") Atomics.load();
        function local(process) { return typeof process; }
        export default { on_start(ctx) { ctx.log(local(42)); } };
    "#,
    )
    .unwrap();
    ok(&root, &["strat", "build"]);
    let bytes = fs::read(root.join("dist/demo.velo.mjs")).unwrap();
    let meta = read_json(&root, "dist/demo.velo.meta.json");
    velo_strategy_bundler::verify_bundle(&bytes, meta["bundle_sha256"].as_str(), SDK_VERSION)
        .unwrap();
}

#[test]
fn local_build_discovers_overrides_and_checks_artifacts() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    ok(root, &["strat", "init", "first"]);
    ok(
        root,
        &["strat", "init", "second", "--template", "multi-role"],
    );
    let first = root.join("first");
    let second = root.join("second");
    let nested = first.join("src/signals");
    reject(root, &["strat", "build"], "ERR_NOT_IN_STRATEGY_PROJECT");
    for path in ["src", "src/index.ts", "other.ts"] {
        reject(
            &first,
            &["strat", "build", path],
            "ERR_EXPECTED_PROJECT_ROOT",
        );
    }
    for path in ["test.velo.mjs", "test.velo.meta.json", "test.velo.mjs.map"] {
        reject(
            &first,
            &["strat", "build", path],
            "ERR_BUNDLE_FILE_NOT_ACCEPTED",
        );
    }
    ok(&nested, &["strat", "build"]);
    let meta = read_json(&first, "dist/first.velo.meta.json");
    let bytes = fs::read(first.join("dist/first.velo.mjs")).unwrap();
    let map = fs::read(first.join("dist/first.velo.mjs.map")).unwrap();
    assert_eq!(
        meta["bundle_sha256"],
        format!("{:x}", Sha256::digest(&bytes))
    );
    assert_eq!(
        meta["sourcemap_sha256"],
        format!("{:x}", Sha256::digest(&map))
    );
    assert_eq!(meta["bundle_bytes"], bytes.len());
    assert_eq!(meta["module_count"], 2);
    let mut manifest = read_json(&second, MANIFEST);
    manifest["bundle"] = json!({"tier":"extended","out_dir":"artifacts","sourcemap":false});
    fs::write(second.join(MANIFEST), manifest.to_string()).unwrap();
    fs::write(second.join(".velo/sdk/.sdk-meta.json"), "{}").unwrap();
    let result = cli(&nested, &["strat", "build", second.to_str().unwrap()]);
    assert!(result.status.success(), "{result:?}");
    check_sdk(&second);
    assert!(!String::from_utf8_lossy(&result.stderr).contains("sdk sync"));
    assert!(String::from_utf8_lossy(&result.stdout).contains("extended"));
    assert!(second.join("artifacts/second.velo.mjs").is_file());
    assert!(!second.join("artifacts/second.velo.mjs.map").exists());
    let output = cli(root, &["--json", "strat", "build", "first"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["data"],
        meta
    );
    fs::write(first.join("src/index.ts"), "export default Date.now();").unwrap();
    reject(
        &nested,
        &["strat", "build"],
        "ERR_SANDBOX_NONDETERMINISTIC_CLOCK",
    );
    assert_eq!(fs::read(first.join("dist/first.velo.mjs")).unwrap(), bytes);
}

#[test]
fn retired_commands_and_explicit_non_roots_never_start_a_daemon() {
    let temp = tempdir().unwrap();
    let cwd = temp.path();
    ok(cwd, &["strat", "init", "demo"]);
    let root = cwd.join("demo");
    for args in [
        vec!["bt", "run"],
        vec!["backtest", "opt"],
        vec!["indicator", "list"],
        vec!["indicator", "register", "x"],
        vec!["--workdir", ".", "strat", "list"],
    ] {
        let out = cli(cwd, &args);
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("removed"));
    }
    for prefix in [
        &["strat", "bt", "run", "--strategy"][..],
        &["strat", "bt", "opt", "--strategy"],
    ] {
        for path in [
            "src",
            "src/index.ts",
            "old_name",
            "demo.velo.mjs",
            "demo.velo.mjs.map",
            "demo.velo.meta.json",
        ] {
            let out = cli(&root, &[prefix, &[path]].concat());
            assert_eq!(out.status.code(), Some(2), "{path}: {out:?}");
            let expected = if path.contains(".velo.") {
                "ERR_BUNDLE_FILE_NOT_ACCEPTED"
            } else {
                "ERR_EXPECTED_PROJECT_ROOT"
            };
            reject_in_session(&root, &format!("strat start {path}"), expected);
            assert!(
                String::from_utf8_lossy(&out.stderr).contains(expected),
                "{out:?}"
            );
        }
    }
    for cmd in ["pause", "resume", "stop", "start"] {
        reject_in_session(cwd, &format!("strat {cmd}"), "ERR_NOT_IN_STRATEGY_PROJECT")
    }
    reject_in_session(cwd, "strat set -p n=1", "ERR_NOT_IN_STRATEGY_PROJECT");
    for mode in ["run", "opt"] {
        reject(cwd, &["strat", "bt", mode], "ERR_NOT_IN_STRATEGY_PROJECT")
    }
    let src = root.join("src");
    reject_in_session(&src, "strat start --prebuilt -s BTC", "--prebuilt");
    ok(&src, &["strat", "build"]);
    let bundle = root.join("dist/demo.velo.mjs");
    let expected = fs::read(&bundle).unwrap();
    let project = ProjectContext::resolve(&src, None).unwrap();
    let cached = project.prepare(false).unwrap();
    assert!(cached.path.starts_with(project.root.join(".velo/cache")));
    assert_eq!(
        cached.expected_sha256,
        project.prepare(true).unwrap().expected_sha256
    );
    fs::write(
        src.join("index.ts"),
        "export default {on_start(){Date.now()}}",
    )
    .unwrap();
    assert!(project.prepare(false).is_err());
    assert_eq!(
        fs::read(project.prepare(true).unwrap().path).unwrap(),
        expected
    );
    fs::write(&bundle, "changed").unwrap();
    reject_in_session(&src, "strat start --prebuilt", "bundle_hash_mismatch");
    for args in [
        vec!["strat", "bt", "run", "--prebuilt"],
        vec!["strat", "bt", "opt", "--prebuilt"],
    ] {
        reject(&src, &args, "bundle_hash_mismatch");
        assert_eq!(fs::read(&bundle).unwrap(), b"changed");
    }
}

#[test]
fn local_tests_use_real_bootstrap_isolation_guards_and_source_maps() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("demo");
    ok(temp.path(), &["strat", "init", "demo"]);
    let tests = root.join("tests");
    fs::write(tests.join("strategy.test.ts"),r#"
import {test,assert,createTestHarness} from "@velo/strategy-sdk/testing";
import {Indicators} from "@velo/strategy-sdk";
import {momentum} from "../src/signals/momentum";
const btc="BTC-USD-PERP.HYPERLIQUID";
test("native",()=>{
  const h=createTestHarness({
    indicators:{avg:Indicators.sma({input:"bar",period:2})},
    on_bar(ctx,b){ if(b.close===12)assert.equal(ctx.indicators.avg.read().value,11); }
  },{instrument:btc});
  h.start();
  for(const close of [10,12]) h.emitBar({open:close,close,high:close,low:close,volume:1,ts_ms:close*30000});
  h.stop();
});
test("roles",()=>{
  const h=createTestHarness({
    roles:[{name:"leader",permission:"observe",inputs:["quote"]},{name:"maker",permission:"trade",inputs:["quote"]}],
    on_start(ctx){
      assert.throws(()=>ctx.trade.market({instrument:"leader",side:"BUY",amount:"1"}),/unauthorized_instrument/);
      ctx.trade.market({instrument:"maker",side:"BUY",amount:"1"});
    }
  },{roles:{leader:btc,maker:"ETH-USD-PERP.HYPERLIQUID"}});
  h.start();
  assert.equal(h.trades.length,1);
  assert.equal(h.trades[0].instrument_id,"ETH-USD-PERP.HYPERLIQUID");
});
test("params",()=>{
  const h=createTestHarness({
    params:{n:{type:"integer",default:1}},
    on_param_change(ctx,p){if(p.n===2)ctx.trade.market({side:"BUY",amount:"1"});},
    on_timer(ctx,ms){
      assert.equal(ctx.params.n,ms);
      assert.ok(Object.isFrozen(ctx.log));
      ctx.log.debug("filtered");
      ctx.log.info("timer",{ms});
    }
  },{instrument:btc});
  h.start();assert.throws(()=>h.updateParams({n:2}),/read-only/);
  h.emitTimer(1);h.updateParams({n:3});h.emitTimer(3);
  assert.equal(h.trades.length,0);
});
test("mapped failure",()=>assert.equal(momentum(1,2),5));
test("bail sentinel",()=>assert.ok(false));
"#).unwrap();
    for (file, body) in [
        ("timeout", "while(true){}"),
        ("memory", "new ArrayBuffer(32000000)"),
    ] {
        fs::write(tests.join(format!("{file}.test.ts")),format!(r#"import {{test}} from "@velo/strategy-sdk/testing";test("{file}",()=>{{{body}}});"#)).unwrap();
    }
    let run = |cwd: &Path, args: &[&str], success: bool| {
        let data = temp.path().join("unused");
        let output = Command::new(env!("CARGO_BIN_EXE_velo"))
            .current_dir(cwd)
            .env_remove("VELO_DAEMON_BIN")
            .env("VELO_DATA_DIR", &data)
            .env("VELO_IPC_NAMESPACE", "invalid/namespace")
            .args(["strat", "test", "--json"])
            .args(args)
            .output()
            .unwrap();
        assert!(!data.exists());
        assert_eq!(output.status.success(), success, "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(output.status.code(), Some(if success { 0 } else { 1 }));
        let mut envelope = serde_json::from_slice::<Value>(&output.stdout).unwrap();
        assert_eq!(envelope["ok"], success);
        if !success {
            assert_eq!(envelope["error"]["code"], "strategy_test_failed");
        }
        envelope["data"].take()
    };
    fs::write(
        tests.join("native.test.ts"),
        include_str!("fixtures/native.test.ts"),
    )
    .unwrap();
    fs::write(
        tests.join("market.test.ts"),
        include_str!("fixtures/market.test.ts"),
    )
    .unwrap();
    // Tests load the embedded SDK, even without a local type mirror.
    fs::rename(root.join(".velo/sdk"), root.join("old-sdk")).unwrap();
    let report = run(&root.join("src"), &["--timeout-ms", "300"], false);
    assert_eq!(report["passed"], 10, "{report}");
    assert_eq!(report["failed"], 4, "{report}");
    let rows = report["tests"].as_array().unwrap();
    for (name, reason) in [
        ("memory", "OOM"),
        ("timeout", "execution time limit"),
        ("mapped failure", "tests/strategy.test.ts:"),
    ] {
        let row = rows.iter().find(|r| r["name"] == name).unwrap();
        assert!(row["error"].as_str().unwrap().contains(reason), "{report}");
    }
    let report = run(
        temp.path(),
        &["demo/tests/strategy.test.ts", "--bail"],
        false,
    );
    assert_eq!(report["total"], 4);
    let report = run(&root, &["--filter", "params"], true);
    assert_eq!(report["tests"][0]["logs"], json!(["timer", "timer"]));
}
