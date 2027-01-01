// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use sha2::{Digest, Sha256};

fn parse(root: &Path, flags: &[(&str, &str)]) -> io::Result<JobOutput> {
    let mut args = vec!["run".into()];
    args.extend(
        flags
            .iter()
            .map(|(flag, name)| format!("--{flag}={}", root.join(name).display())),
    );
    JobOutput::parse(&args)
}

fn complete(mut output: JobOutput) -> JobOutput {
    for (kind, (sink, _)) in &mut output.streams {
        let data = if *kind == StreamKind::Report {
            String::new()
        } else {
            format!("{kind:?}")
        };
        if !data.is_empty() {
            sink.append(0, data.as_bytes()).unwrap();
        }
        sink.verify(
            sink.seq,
            sink.bytes,
            &format!("{:x}", Sha256::digest(data.as_bytes())),
        )
        .unwrap();
    }
    output
}

#[test]
fn new_export_names_follow_the_target_filesystem() {
    for (a, b) in [
        ("Ä.csv", "ä.csv"),
        ("A.csv", "a.csv"),
        ("é.csv", "e\u{301}.csv"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::write(root.join(a), "probe").unwrap();
        let aliases = root.join(b).try_exists().unwrap();
        fs::remove_file(root.join(a)).unwrap();

        let output = parse(root, &[("export-equity", a), ("export-positions", b)]);
        if aliases {
            assert!(output.is_err());
            assert_eq!(root.read_dir().unwrap().count(), 0);
        } else {
            assert!(matches!(
                complete(output.unwrap()).finish(0, None).unwrap(),
                super::super::Terminal::Report { code: 0, .. }
            ));
            assert_eq!(fs::read(root.join(a)).unwrap(), b"Equity");
            assert_eq!(fs::read(root.join(b)).unwrap(), b"Positions");
        }
    }
}

#[test]
fn existing_hard_links_conflict_across_directories() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("sub")).unwrap();
    fs::write(root.join("one"), "original").unwrap();
    fs::hard_link(root.join("one"), root.join("sub/two")).unwrap();
    assert!(parse(root, &[("export-json", "one"), ("export-logs", "sub/two")]).is_err());
    assert_eq!(fs::read(root.join("one")).unwrap(), b"original");
    assert!(same_file::is_same_file(root.join("one"), root.join("sub/two")).unwrap());
    assert_eq!(root.read_dir().unwrap().count(), 2);
}

#[test]
fn report_aliases_share_reserved_names_and_publish_together() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let dest = root.join("Report");
    fs::create_dir(&dest).unwrap();
    let aliases = root.join("report").try_exists().unwrap();
    let parent = if aliases { "report" } else { "Report" };
    let with_log = |log: &str| parse(root, &[("report-dir", "Report"), ("export-logs", log)]);
    for (_, _, name) in super::super::REPORT_FILES {
        assert!(with_log(&format!("{parent}/{name}")).is_err());
        if aliases {
            assert!(with_log(&format!("report/{}", name.to_uppercase())).is_err());
        }
        assert_eq!(dest.read_dir().unwrap().count(), 0);
        assert_eq!(root.read_dir().unwrap().count(), 1);
    }
    let log = format!("{parent}/run.jsonl");
    let output = with_log(&log).unwrap();
    assert_eq!(dest.read_dir().unwrap().count(), 0);
    assert!(matches!(
        complete(output).finish(0, None).unwrap(),
        super::super::Terminal::Report { code: 0, .. }
    ));
    assert_eq!(dest.read_dir().unwrap().count(), 6);
    assert_eq!(fs::read(dest.join("run.jsonl")).unwrap(), b"Logs");
    assert_eq!(fs::read(dest.join("equity.csv")).unwrap(), b"Equity");
    assert_eq!(root.read_dir().unwrap().count(), 1);
}

#[test]
fn new_report_name_is_reserved_even_before_it_exists() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let with_log = |log: &str| parse(root, &[("report-dir", "Report"), ("export-logs", log)]);
    assert!(with_log("Report").is_err());
    assert!(with_log("missing/log").is_err());
    assert_eq!(root.read_dir().unwrap().count(), 0);
    fs::create_dir(root.join("report")).unwrap();
    if root.join("Report").try_exists().unwrap() {
        fs::remove_dir(root.join("report")).unwrap();
        assert!(with_log("report").is_err());
        assert!(with_log("report/equity.csv").is_err());
        assert_eq!(root.read_dir().unwrap().count(), 0);
    }
    let output = with_log("report/run.jsonl").unwrap();
    assert!(matches!(
        complete(output).finish(0, None).unwrap(),
        super::super::Terminal::Report { code: 0, .. }
    ));
    assert_eq!(fs::read(root.join("report/run.jsonl")).unwrap(), b"Logs");
    assert_eq!(fs::read(root.join("Report/equity.csv")).unwrap(), b"Equity");
}

#[cfg(unix)]
#[test]
fn directory_symlink_is_the_same_report() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("Report")).unwrap();
    std::os::unix::fs::symlink("Report", root.join("link")).unwrap();
    let with_log = |log: &str| parse(root, &[("report-dir", "Report"), ("export-logs", log)]);
    assert!(with_log("link/summary.json").is_err());
    let output = with_log("link/run.jsonl").unwrap();
    assert!(matches!(
        complete(output).finish(0, None).unwrap(),
        super::super::Terminal::Report { code: 0, .. }
    ));
    assert_eq!(root.join("Report").read_dir().unwrap().count(), 6);
}

#[test]
fn replacing_an_existing_export_preserves_other_links() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("one"), "old").unwrap();
    fs::hard_link(root.join("one"), root.join("link")).unwrap();
    let output = parse(
        root,
        &[("export-equity", "one"), ("export-positions", "two")],
    )
    .unwrap();
    assert!(matches!(
        complete(output).finish(0, None).unwrap(),
        super::super::Terminal::Report { code: 0, .. }
    ));
    assert_eq!(fs::read(root.join("one")).unwrap(), b"Equity");
    assert_eq!(fs::read(root.join("two")).unwrap(), b"Positions");
    assert_eq!(fs::read(root.join("link")).unwrap(), b"old");
    assert_eq!(root.read_dir().unwrap().count(), 3);
}

#[test]
fn late_file_collision_rolls_back_new_and_replaced_exports() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("one"), "original").unwrap();
    let output = complete(
        parse(
            root,
            &[
                ("export-trades", "one"),
                ("export-equity", "two"),
                ("export-positions", "three"),
            ],
        )
        .unwrap(),
    );
    let targets = Targets::check(&output).unwrap();
    fs::write(root.join("three"), "concurrent").unwrap();
    assert_eq!(
        targets.publish(output).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read(root.join("one")).unwrap(), b"original");
    assert_eq!(fs::read(root.join("three")).unwrap(), b"concurrent");
    assert_eq!(root.read_dir().unwrap().count(), 2);
}

#[test]
fn failed_report_commit_never_leaves_a_standalone_log() {
    for log in ["Report/run.jsonl", "external.jsonl"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let dest = root.join("Report");
        fs::create_dir(&dest).unwrap();
        let output =
            complete(parse(root, &[("report-dir", "Report"), ("export-logs", log)]).unwrap());
        let targets = Targets::check(&output).unwrap();
        fs::write(dest.join("keep"), "concurrent").unwrap();
        assert!(targets.publish(output).is_err());
        assert_eq!(fs::read(dest.join("keep")).unwrap(), b"concurrent");
        assert_eq!(dest.read_dir().unwrap().count(), 1);
        assert_eq!(root.read_dir().unwrap().count(), 1);
    }
}
