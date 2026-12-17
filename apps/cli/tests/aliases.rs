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
fn both_aliases_require_a_backtest_daemon_and_never_fall_back_to_runner() {
    let temp = tempfile::tempdir().unwrap();
    for alias in ["backtest", "bt"] {
        let out = Command::new(env!("CARGO_BIN_EXE_velo"))
            .env("VELO_RUNNER", env!("CARGO_BIN_EXE_velo"))
            .env("VELO_DAEMON_BIN", temp.path().join("absent"))
            .env("VELO_DATA_DIR", temp.path())
            .env(
                "VELO_IPC_NAMESPACE",
                format!("no-service-{}", std::process::id()),
            )
            .args([alias, "run", "--help"])
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(!out.stderr.is_empty());
    }
}
