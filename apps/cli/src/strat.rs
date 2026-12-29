//! Local strategy project commands. Dispatched before Tokio, aliases and daemon setup.
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;
use std::{
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;
use velo_command::{
    sdk_assets::{SDK_PACKAGE, SDK_SHA256, SDK_SOURCE, SDK_TESTING, SDK_VERSION},
    strategy_project::{
        MANIFEST, ProjectContext, ProjectManifest, ensure_no_subprojects, ensure_outside_project,
        project_path, unlinked_metadata,
    },
};

#[derive(Parser)]
#[command(bin_name = "velo strat")]
enum LocalCommand {
    /// Create one strategy project in an empty directory.
    Init {
        dir: PathBuf,
        #[arg(long, value_enum, default_value = "basic")]
        template: Template,
        /// Override the directory name as the strategy identifier.
        #[arg(long)]
        name: Option<String>,
        /// Regenerate template files. Never replace a non-empty src directory.
        #[arg(long)]
        force: bool,
    },
    /// Compile the project locally into a self-contained strategy bundle.
    Build {
        dir: Option<PathBuf>,
    },
    /// Run strategy tests offline with a fresh V8 isolate per file.
    Test {
        path: Option<PathBuf>,
        #[arg(long, default_value = "")]
        filter: String,
        #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u64).range(1..=60000))]
        timeout_ms: u64,
        #[arg(long)]
        bail: bool,
        #[arg(long)]
        json: bool,
    },
    List {
        dir: Option<PathBuf>,
    },
    /// Manage the local copy of the strategy SDK.
    #[command(subcommand)]
    Sdk(SdkCommand),
}

#[derive(Clone, Copy, ValueEnum)]
enum Template {
    Basic,
    MultiRole,
}

#[derive(Subcommand)]
enum SdkCommand {
    /// Sync the embedded SDK to the given root or the enclosing project.
    Sync { dir: Option<PathBuf> },
}

pub fn try_strat_passthrough(
    args: &[String],
    json_output: bool,
    env: velo_command::protocol::Environment,
) -> Option<io::Result<()>> {
    let (args, help) = match args {
        [help, args @ ..] if help == "help" => (args, true),
        _ => (args, false),
    };
    let [prefix, cmd, rest @ ..] = args else {
        return None;
    };
    if prefix == "strat"
        && cmd == "logs"
        && !help
        && rest.iter().any(|s| s == "--offline")
        && !rest
            .iter()
            .any(|s| matches!(s.as_str(), "-h" | "--help" | "-f" | "--follow"))
    {
        return Some(crate::strategy_logs::offline(env, args, json_output));
    }
    if prefix != "strat" || !matches!(cmd.as_str(), "init" | "sdk" | "build" | "list" | "test") {
        return None;
    }
    Some(env::current_dir().and_then(|cwd| {
        // Even a missing <dir> inside a project must report ERR_ALREADY_IN_PROJECT.
        if cmd == "init" && !help && !rest.iter().any(|s| matches!(s.as_str(), "--help" | "-h")) {
            ensure_outside_project(&cwd)?;
        }
        let args = args
            .iter()
            .map(String::as_str)
            .chain(help.then_some("--help"));
        match LocalCommand::try_parse_from(args) {
            Ok(command) => run(&cwd, command, json_output),
            Err(err) if !err.use_stderr() => err.print(),
            Err(err) => Err(io::Error::new(io::ErrorKind::InvalidInput, err.to_string())),
        }
    }))
}

fn run(cwd: &Path, command: LocalCommand, json_output: bool) -> io::Result<()> {
    let (action, root) = match command {
        LocalCommand::Init {
            dir,
            template,
            name,
            force,
        } => {
            if dir.as_os_str().is_empty() {
                return Err(io::Error::other(
                    "expected a target directory: velo strat init <dir>",
                ));
            }
            ("Initialized", init(&cwd.join(dir), template, name, force)?)
        }
        LocalCommand::Test {
            path,
            filter,
            timeout_ms,
            bail,
            json,
        } => return tests_run(cwd, path, &filter, timeout_ms, bail, json || json_output),
        LocalCommand::List { dir } => return list(cwd, dir, json_output),
        LocalCommand::Build { dir } => {
            return build(ProjectContext::resolve(cwd, dir.as_deref())?, json_output);
        }
        LocalCommand::Sdk(SdkCommand::Sync { dir }) => {
            let project = ProjectContext::resolve(cwd, dir.as_deref())?;
            write_files(&project.root, sdk_files(), true)?;
            ("Synced SDK for", project.root)
        }
    };
    if json_output {
        println!(
            "{}",
            json!({"project_root": root, "sdk_version": SDK_VERSION})
        );
    } else {
        println!("{action} {} (SDK {SDK_VERSION})", root.display());
    }
    Ok(())
}

fn build(project: ProjectContext, json_output: bool) -> io::Result<()> {
    let manifest = &project.manifest;
    let sdk = project_path(&project.root, ".velo/sdk/.sdk-meta.json")?;
    if sdk.is_file()
        && serde_json::from_slice::<serde_json::Value>(&fs::read(sdk)?)
            .ok()
            .and_then(|m| m["sdk_sha256"].as_str().map(String::from))
            .as_ref()
            != Some(&*SDK_SHA256)
    {
        eprintln!("WARN: SDK changed. Run velo strat sdk sync");
    }
    let artifact = velo_strategy_bundler::build(&project.compiler()).map_err(io::Error::other)?;
    let base = format!("{}/{}.velo", manifest.bundle.out_dir, manifest.name);
    let bundle = format!("{base}.mjs");
    let map = format!("{bundle}.map");
    let metadata = format!("{base}.meta.json");
    let mut files = vec![(bundle.as_str(), artifact.code)];
    if let Some(contents) = artifact.map {
        files.push((&map, contents))
    }
    files.push((&metadata, format!("{:#}\n", artifact.meta)));
    write_files(&project.root, files, true)?;
    for warning in artifact.warnings {
        eprintln!("WARN: {warning}")
    }
    let meta = artifact.meta;
    if json_output {
        println!("{meta}")
    } else {
        println!(
            "Built {bundle} [{}] {} bytes, {} modules\nbundle_sha256 {}",
            meta["tier"].as_str().unwrap(),
            meta["bundle_bytes"],
            meta["module_count"],
            meta["bundle_sha256"].as_str().unwrap()
        );
    }
    Ok(())
}

fn sdk_files() -> Vec<(&'static str, String)> {
    let meta = json!({
        "sdk_version": SDK_VERSION,
        "sdk_sha256": *SDK_SHA256,
        "velo_version": env!("CARGO_PKG_VERSION"),
    });
    vec![
        (".velo/sdk/index.ts", SDK_SOURCE.into()),
        (".velo/sdk/testing.ts", SDK_TESTING.into()),
        (".velo/sdk/package.json", SDK_PACKAGE.into()),
        (".velo/sdk/.sdk-meta.json", format!("{meta:#}\n")),
    ]
}

fn init(
    target: &Path,
    template: Template,
    name: Option<String>,
    force: bool,
) -> io::Result<PathBuf> {
    // A caller outside a project may still point into it. Check the nearest existing
    // parent before creating even the first missing directory.
    let mut parent = target;
    while !parent.try_exists()? {
        unlinked_metadata(parent)?; // reject dangling symlinks, too
        // Creating a missing component before ".." could resolve back into an
        // existing subtree that we have not checked.
        if parent.ends_with("..") {
            return Err(io::Error::other(
                "cannot resolve .. below a missing directory",
            ));
        }
        parent = parent
            .parent()
            .ok_or_else(|| io::Error::other("missing parent directory"))?;
    }
    // Never follow a link as the target. For ancestors check both sides of a
    // link (e.g. macOS /tmp -> /private/tmp) for enclosing projects.
    unlinked_metadata(target)?;
    for ancestor in parent.ancestors() {
        if ancestor.is_symlink()
            && let Some(dir) = ancestor.parent()
        {
            ensure_outside_project(dir)?;
        }
    }
    ensure_outside_project(parent)?;
    if parent == target {
        ensure_no_subprojects(target)?;
    }
    let name = name
        .or_else(|| target.file_name()?.to_str().map(str::to_owned))
        .ok_or_else(|| io::Error::other("specify a strategy name with --name"))?;
    let manifest = ProjectManifest::new(name)?;
    fs::create_dir_all(target)?;
    let root = target.canonicalize()?;
    ensure_outside_project(&root)?;
    if !force && fs::read_dir(&root)?.next().is_some() {
        return Err(io::Error::other(
            "directory is not empty (use --force to regenerate templates)",
        ));
    }
    let src = project_path(&root, "src")?;
    if src.try_exists()? && fs::read_dir(src)?.next().is_some() {
        return Err(io::Error::other("refusing to overwrite non-empty src/"));
    }
    let package = json!({
        "name": manifest.name,
        "private": true,
        "type": "module",
        "scripts": {
            "build": "velo strat build",
            "test": "velo strat test",
            "typecheck": "tsc --noEmit"
        },
        "devDependencies": { "@velo/strategy-sdk": "file:./.velo/sdk" }
    });
    let entry = match template {
        Template::Basic => include_str!("strat/basic.ts"),
        Template::MultiRole => include_str!("strat/multi-role.ts"),
    };
    let mut files = sdk_files();
    files.extend([
        ("package.json", format!("{package:#}\n")),
        ("tsconfig.json", include_str!("strat/tsconfig.json").into()),
        (".gitignore", "node_modules/\ndist/\n.velo/cache/\n".into()),
        (
            "tests/strategy.test.ts",
            include_str!("strat/strategy.test.ts").into(),
        ),
        (
            "src/signals/momentum.ts",
            include_str!("strat/momentum.ts").into(),
        ),
        ("src/risk/sizing.ts", include_str!("strat/sizing.ts").into()),
        (
            "indicators/spread-zscore.ts",
            include_str!("strat/spread-zscore.ts").into(),
        ),
        (manifest.entry.as_str(), entry.into()),
        (MANIFEST, serde_json::to_string_pretty(&manifest)? + "\n"),
    ]);
    write_files(&root, files, force)?;
    Ok(root)
}

/// Preflight the complete write set before touching existing files. Persisting a
/// sibling temporary file also avoids truncating the target of a hard link.
fn write_files(root: &Path, files: Vec<(&str, String)>, replace: bool) -> io::Result<()> {
    let mut pending = Vec::new();
    for (relative, contents) in files {
        let path = project_path(root, relative)?;
        if let Some(meta) = unlinked_metadata(&path)? {
            if !replace || !meta.is_file() {
                return Err(io::Error::other(format!(
                    "cannot replace {}",
                    path.display()
                )));
            }
            if meta.len() == contents.len() as u64 && fs::read(&path)? == contents.as_bytes() {
                continue;
            }
        }
        pending.push((path, contents));
    }
    for (path, contents) in pending {
        let parent = path.parent().expect("project-relative file");
        fs::create_dir_all(parent)?;
        let mut temp = NamedTempFile::new_in(parent)?;
        temp.write_all(contents.as_bytes())?;
        temp.as_file().sync_all()?;
        if replace {
            temp.persist(path)?;
        } else {
            temp.persist_noclobber(path)?;
        }
    }
    Ok(())
}

pub fn reject_retired(args: &[String]) -> io::Result<()> {
    let msg = match args.first().map(String::as_str) {
        Some("bt" | "backtest") => "use velo strat bt run/opt --strategy <project-dir>",
        Some("indicator") => {
            "global indicator commands were removed. Put custom indicators in the strategy project's indicators/ directory"
        }
        _ => return Ok(()),
    };
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("'velo {}' was removed. {msg}", args[0]),
    ))
}

pub fn resolve(command: &mut velo_command::command::Command) -> io::Result<bool> {
    use velo_command::command::{Command, StratCmd::*};
    let Command::Strat { cmd } = command else {
        return Ok(false);
    };
    let cwd = env::current_dir()?;
    match cmd {
        Start {
            name,
            prebuilt,
            bundle,
            ..
        } => {
            let p = ProjectContext::resolve(&cwd, (!name.is_empty()).then(|| Path::new(name)))?;
            let prepared = p.prepare(*prebuilt)?;
            if prepared.extended {
                eprintln!("strategy {} [extended]", prepared.name)
            }
            *name = prepared.name.clone();
            *bundle = Some(Box::new(prepared));
        }
        Logs { target, .. }
        | Pause { target }
        | Resume { target }
        | Stop { target }
        | Set { target, .. }
            if target.is_empty() =>
        {
            *target = ProjectContext::resolve(&cwd, None)?.manifest.name;
            return Ok(true);
        }
        Status {
            target, all: false, ..
        } if target.is_none()
            && velo_command::strategy_project::discover_project_root(&cwd)?.is_some() =>
        {
            *target = Some(ProjectContext::resolve(&cwd, None)?.manifest.name);
            return Ok(true);
        }
        _ => (),
    }
    Ok(false)
}

fn list(cwd: &Path, dir: Option<PathBuf>, json_output: bool) -> io::Result<()> {
    let mut projects = vec![];
    if dir.is_none() && velo_command::strategy_project::discover_project_root(cwd)?.is_some() {
        projects.push(ProjectContext::resolve(cwd, None)?)
    } else {
        for entry in fs::read_dir(dir.as_deref().unwrap_or(cwd))? {
            let entry = entry?;
            if entry.file_type()?.is_dir() && entry.path().join(MANIFEST).is_file() {
                projects.push(ProjectContext::resolve(cwd, Some(&entry.path()))?)
            }
        }
    }
    projects.sort_by(|a, b| a.root.cmp(&b.root));
    let mut rows = Vec::new();
    for p in projects {
        let m = &p.manifest;
        let dist = if p.prepare(true).is_ok() {
            "verified"
        } else {
            "missing or invalid"
        };
        rows.push(json!({"root":p.root,"name":m.name,"version":m.version,"entry":m.entry,"tier":m.bundle.tier,"dist":dist}));
        if !json_output {
            println!(
                "{} {} {} {:?} dist: {dist}",
                m.name, m.version, m.entry, m.bundle.tier
            )
        }
    }
    if json_output {
        println!("{}", json!(rows))
    } else if rows.is_empty() {
        println!("No strategy projects found.")
    }
    Ok(())
}
fn collect_tests(dir: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(meta) = unlinked_metadata(&path)? else {
            continue;
        };
        if meta.is_dir() {
            collect_tests(&path, files)?
        } else if meta.is_file() && path.to_string_lossy().ends_with(".test.ts") {
            files.push(path)
        }
    }
    Ok(())
}

// Send one file at a time. An isolate fault is a normal reply. If V8 aborts
// the process, only the outstanding file fails and the next file starts fresh.
fn run_test_file(
    runner: &mut Option<std::process::Child>,
    binary: &Path,
    input: serde_json::Value,
) -> io::Result<Vec<serde_json::Value>> {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    let mut request = input.to_string();
    request.push('\n');
    if request.len() > 32 << 20 {
        return Err(io::Error::other("strategy test input exceeds 32 MiB"));
    }
    let child = match runner {
        Some(child) => child,
        None => runner.insert(
            Command::new(binary)
                .args(["--run-strategy-tests", "--jsonl"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        ),
    };
    let reply = (|| -> io::Result<Result<_, String>> {
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(request.as_bytes())?;
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap()).read_line(&mut line)?;
        Ok(serde_json::from_str(&line)?)
    })();
    match reply {
        Ok(result) => result.map_err(io::Error::other),
        Err(err) => {
            let status = runner.take().unwrap().wait()?;
            Err(io::Error::other(format!("test runner {status}: {err}")))
        }
    }
}

fn tests_run(
    cwd: &Path,
    path: Option<PathBuf>,
    filter: &str,
    timeout_ms: u64,
    bail: bool,
    json_output: bool,
) -> io::Result<()> {
    let mut files = Vec::new();
    let project = if let Some(path) = &path
        && path.to_string_lossy().ends_with(".test.ts")
    {
        unlinked_metadata(path)?;
        let file = path.canonicalize()?;
        let p = ProjectContext::resolve(
            file.parent()
                .ok_or_else(|| io::Error::other("missing parent"))?,
            None,
        )?;
        files.push(file);
        p
    } else {
        let p = ProjectContext::resolve(cwd, path.as_deref())?;
        collect_tests(&project_path(&p.root, "tests")?, &mut files)?;
        p
    };
    let mut report = Vec::new();
    let binary = crate::daemon::resolve_velod_binary()?;
    let relative = |p: &Path| {
        p.strip_prefix(&project.root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/")
    };
    files.sort_by_key(|p| relative(p));
    let mut runner = None;
    for path in files {
        let entry = relative(&path);
        let mut run = || -> io::Result<Vec<serde_json::Value>> {
            let built = velo_strategy_bundler::build(&velo_strategy_bundler::Project {
                test_mode: true,
                sourcemap: true,
                entry: &entry,
                ..project.compiler()
            })
            .map_err(io::Error::other)?;
            let input = json!({
                "code": built.code, "sha256": built.meta["bundle_sha256"], "map": built.map,
                "filter": filter, "timeout_ms": timeout_ms, "bail": bail
            });
            run_test_file(&mut runner, &binary, input)
        };
        let results = run().unwrap_or_else(|err| {
            vec![json!({
                "name": "load", "passed": false, "duration_ms": 0,
                "error": err.to_string(), "logs": []
            })]
        });
        for mut row in results {
            row["file"] = json!(entry);
            if !json_output {
                let label = if row["passed"] == true {
                    "PASS"
                } else {
                    "FAIL"
                };
                println!(
                    "{label} {entry} {} ({} ms)",
                    row["name"], row["duration_ms"]
                );
                if let Some(err) = row["error"].as_str() {
                    eprintln!("{err}")
                }
                if let Some(lines) = row["logs"].as_array() {
                    for line in lines {
                        println!("  {line}")
                    }
                }
            }
            report.push(row);
        }
        if bail && report.iter().any(|r| r["passed"] != true) {
            break;
        }
    }
    if let Some(mut child) = runner {
        let status = child.wait()?; // closes stdin, including on --bail
        if !status.success() {
            return Err(io::Error::other(format!("test runner {status}")));
        }
    }
    let passed = report.iter().filter(|r| r["passed"] == true).count();
    let failed = report.len() - passed;
    if json_output {
        println!(
            "{}",
            json!({"total":report.len(),"passed":passed,"failed":failed,"tests":report})
        )
    } else {
        println!("{passed} passed, {failed} failed")
    }
    if failed != 0 || report.is_empty() {
        return Err(io::Error::other(if failed == 0 {
            "no matching tests"
        } else {
            "strategy tests failed"
        }));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_respects_even_an_invalid_manifest_in_either_direction_beyond_32_levels() {
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("parent");
        let deep = parent.join("d/".repeat(40));
        fs::create_dir_all(&deep).unwrap();
        fs::write(deep.join(MANIFEST), "incomplete").unwrap();
        let child = deep.join("d/".repeat(40));
        fs::create_dir_all(&child).unwrap();
        for target in [&parent, &child] {
            for force in [false, true] {
                let err = init(target, Template::Basic, None, force).unwrap_err();
                assert!(err.to_string().contains("ERR_ALREADY_IN_PROJECT"), "{err}");
                assert!(!target.join(MANIFEST).exists());
            }
        }
    }
}
