use std::{
    fs,
    process::{Command, Output},
};

#[test]
fn backtest_shorthand_takes_precedence_over_saved_aliases() {
    let temp = tempfile::tempdir().unwrap();
    let aliases = temp.path().join("aliases.json");
    let namespace = format!("alias-bt-{}", std::process::id());
    let cli = |expression: &str| -> Output {
        Command::new(env!("CARGO_BIN_EXE_velo"))
            .env("VELO_ALIASES_FILE", &aliases)
            .env("VELO_IPC_NAMESPACE", &namespace)
            .args(["--environment", "paper", expression])
            .output()
            .unwrap()
    };

    fs::write(
        &aliases,
        r#"{"bt":"query risk","peek":"query instruments"}"#,
    )
    .unwrap();

    // Interactive `--environment backtest` is removed and guides users to `velo backtest run`.
    let removed_env = Command::new(env!("CARGO_BIN_EXE_velo"))
        .env("VELO_ALIASES_FILE", &aliases)
        .env("VELO_IPC_NAMESPACE", &namespace)
        .args(["--environment", "backtest", "query risk"])
        .output()
        .unwrap();
    assert!(!removed_env.status.success());
    assert!(
        String::from_utf8(removed_env.stderr)
            .unwrap()
            .contains("velo backtest run")
    );

    let rejected = cli("alias Bt query risk");
    assert!(!rejected.status.success(), "{rejected:?}");
    assert!(
        String::from_utf8(rejected.stderr)
            .unwrap()
            .contains("is reserved")
    );

    assert!(cli("unalias bt").status.success());
    let remaining = cli("alias list");
    assert!(remaining.status.success(), "{remaining:?}");
    assert_eq!(remaining.stdout, b"peek = query instruments\n");
}

#[test]
fn backtest_and_bt_passthrough_preserve_full_exit_code() {
    let temp = tempfile::tempdir().unwrap();

    #[cfg(windows)]
    let (stub, expected_code) = {
        let stub = temp.path().join("velo-runner-stub.cmd");
        fs::write(&stub, "@echo off\r\nexit /b 301\r\n").unwrap();
        (stub, 301)
    };

    #[cfg(unix)]
    let (stub, expected_code) = {
        use std::os::unix::fs::PermissionsExt;
        let stub = temp.path().join("velo-runner-stub.sh");
        fs::write(&stub, "#!/bin/sh\nexit 42\n").unwrap();
        let mut perms = fs::metadata(&stub).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&stub, perms).unwrap();
        (stub, 42)
    };

    for alias in ["backtest", "bt"] {
        let out = Command::new(env!("CARGO_BIN_EXE_velo"))
            .env("VELO_RUNNER", &stub)
            .args([alias, "run", "--help"])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(expected_code),
            "alias `{alias} run` altered exit code: status={:?}, stderr={}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
