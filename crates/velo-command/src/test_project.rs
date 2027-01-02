// SPDX-License-Identifier: MIT OR Apache-2.0
//! Shared fixture writer for CLI, daemon and backtest integration tests.
use crate::{
    command::{Command, StratCmd},
    strategy_bundle::BundleRef,
    strategy_project::{MANIFEST, ProjectContext, ProjectManifest},
};
use std::{fs, io, path::Path};

pub fn write_test_strategy_project(
    root: impl AsRef<Path>,
    source: impl AsRef<[u8]>,
) -> io::Result<()> {
    let root = root.as_ref();
    let name = root.file_name().unwrap().to_str().unwrap();
    let manifest = ProjectManifest::new(name.to_string())?;
    fs::create_dir_all(root.join("src"))?;
    fs::write(root.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
    fs::write(root.join(manifest.entry), source)
}

pub fn bundle(root: impl AsRef<Path>) -> BundleRef {
    ProjectContext::resolve(Path::new("."), Some(root.as_ref()))
        .unwrap()
        .prepare(false)
        .unwrap()
}
pub fn bind_start(command: &mut Command, parent: &Path) {
    if let Command::Strat {
        cmd:
            StratCmd::Start {
                name,
                bundle: slot,
                expected_ipc_schema_version,
                expected_engine_parity_version,
                expected_sdk_sha256,
                ..
            },
    } = command
    {
        *expected_ipc_schema_version = Some(crate::protocol::IPC_SCHEMA_VERSION);
        *expected_engine_parity_version = Some(crate::protocol::ENGINE_PARITY_VERSION);
        *expected_sdk_sha256 = Some(crate::sdk_assets::SDK_SHA256.clone());
        *slot = Some(Box::new(bundle(parent.join(name))));
    }
}

/// Check the shell contract before inspecting the engine's report.
#[track_caller]
pub fn bt_envelope(out: &std::process::Output) -> serde_json::Value {
    let line = out
        .stdout
        .strip_suffix(b"\n")
        .expect("missing final newline");
    assert!(!line.contains(&b'\n') && !line.contains(&b'\r'));
    assert!(
        out.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(line).unwrap();
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["environment"], "backtest");
    assert!(matches!(
        value["command"].as_str(),
        Some("strat.bt" | "strat.bt.run" | "strat.bt.opt")
    ));
    assert_eq!(value["ok"], out.status.success(), "{value}");
    if out.status.success() {
        assert!(value.get("error").is_none());
        assert!(value["data"].is_object());
    } else {
        let error = &value["error"];
        assert!(error["message"].is_string(), "{value}");
        match out.status.code() {
            Some(130) => {
                assert_eq!(error["code"], "canceled");
                assert_eq!(error["category"], "canceled");
                assert_eq!(error["retryable"], true);
            }
            Some(2) => {
                assert_eq!(error["category"], "invalid_input");
                assert_eq!(error["retryable"], false);
                assert!(value.get("data").is_none());
            }
            Some(1) => {
                assert_ne!(error["category"], "invalid_input");
                if value.get("data").is_some() {
                    assert_eq!(error["category"], "strategy_error");
                    assert_eq!(error["retryable"], false);
                }
            }
            status => panic!("unexpected status {status:?}: {value}"),
        }
    }
    value
}

#[track_caller]
pub fn bt_report(out: &std::process::Output) -> serde_json::Value {
    let mut value = bt_envelope(out);
    assert!(value["data"].is_object(), "{value}");
    value["data"].take()
}

#[track_caller]
pub fn bt_error(out: &std::process::Output) -> String {
    bt_envelope(out)["error"]["message"]
        .as_str()
        .unwrap()
        .to_owned()
}
