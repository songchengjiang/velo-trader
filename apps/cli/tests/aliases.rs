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
            .args(["--environment", "backtest", expression])
            .output()
            .unwrap()
    };

    fs::write(
        &aliases,
        r#"{"bt":"query risk","peek":"query instruments"}"#,
    )
    .unwrap();
    let canonical = cli("backtest status");
    let shorthand = cli("bt status");
    assert_eq!(shorthand.status, canonical.status);
    assert_eq!(
        String::from_utf8(shorthand.stderr).unwrap(),
        String::from_utf8(canonical.stderr).unwrap(),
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
