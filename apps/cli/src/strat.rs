//! Local strategy project commands. Top-level development commands and session project resolution.
use crate::response::{CliResult, Failure, Output};
use clap::{Parser, ValueEnum};
use serde_json::json;
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, Command as ProcessCommand, ExitCode, Stdio},
};
use tempfile::NamedTempFile;
use velo_command::{
    command::{Command, StratCmd},
    sdk_assets::{SDK_PACKAGE, SDK_SHA256, SDK_SOURCE, SDK_TESTING, SDK_VERSION},
    strategy_project::{
        MANIFEST, ProjectContext, ProjectManifest, discover_project_root, ensure_no_subprojects,
        ensure_outside_project, project_path, unlinked_metadata,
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
    /// Refresh the local SDK as needed and compile a self-contained bundle.
    Build { dir: Option<PathBuf> },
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
}

#[derive(Parser)]
#[command(
    bin_name = "strat list",
    about = "Show the enclosing project or scan the immediate children of a directory."
)]
struct ListArgs {
    dir: Option<PathBuf>,
}

// Use the shared runtime grammar with the actual session invocation name,
// including in nested help and clap diagnostics.
#[derive(Parser)]
#[command(name = "strat")]
struct SessionArgs {
    #[command(subcommand)]
    cmd: StratCmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum Template {
    Basic,
    MultiRole,
}

pub const HELP: &str = "\
Strategy development and backtests (shell):
  velo strat init <dir>           Create a strategy project
  velo strat test [dir|file]      Run local strategy tests
  velo strat build [dir]          Build and refresh the embedded SDK as needed
  velo strat bt run [OPTIONS]     Run a historical backtest
  velo strat bt opt [OPTIONS]     Optimize strategy parameters

Strategy shell and session:
  velo strat deploy [project]     Build and deploy a verified artifact
  velo strat logs [target] [-f]   Read or follow logs

Strategy session only (run velo start or pipe commands to velo --stdin):
  strat start [project]           Start a strategy
  strat pause [target]            Pause a running strategy
  strat resume [target]           Resume a paused strategy
  strat stop [target]             Stop a strategy
  strat set [target] -p KEY=VALUE Update parameters
  strat status [--watch]          Inspect running strategies
  strat list [dir]                Show local strategy projects";

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn sdk_removed() -> io::Error {
    invalid(
        "The SDK sync command was removed. Run velo strat build to automatically sync .velo/sdk as needed.",
    )
}

pub fn invocation(tokens: &[String]) -> Option<(&[String], bool)> {
    let (args, help) = match tokens {
        [first, args @ ..] if first == "help" => (args, true),
        _ => (tokens, false),
    };
    args.first()
        .is_some_and(|s| s == "strat")
        .then_some((args, help))
}

/// Every top-level strat invocation ends here, before trading daemon setup.
pub fn top_level(
    args: &[String],
    help: bool,
    out: &mut Output,
    invocation: &mut crate::Invocation,
) -> CliResult<ExitCode> {
    if help
        && out.json
        && !matches!(
            args.get(1).map(String::as_str),
            Some("init" | "build" | "test")
        )
    {
        out.help(HELP)?;
        return Ok(ExitCode::SUCCESS);
    }
    let command = args.get(1).map(String::as_str);
    match command {
        None if help => out.help(HELP)?,
        Some("-h" | "--help") if args.len() == 2 => out.help(HELP)?,
        Some("init" | "test" | "build") => invocation.cancellable(local(args, help, out))?,
        Some("bt") => {
            let mut job = args[2..].to_vec();
            if help {
                job.push("--help".into());
            }
            match job.first().map(String::as_str) {
                Some("run" | "opt") => {
                    return invocation
                        .run(async |interrupt| crate::backtest::run(job, out, interrupt).await);
                }
                Some("-h" | "--help") => println!(
                    "velo strat bt <run|opt> [--strategy <project-dir>] [--prebuilt] [--manifest <file>] [OPTIONS]"
                ),
                _ => {
                    return Err(Failure::usage(
                        "invalid_command",
                        "Expected velo strat bt run or velo strat bt opt. See velo help strat.",
                    ));
                }
            }
        }
        Some("sdk") => return Err(Failure::usage("retired_command", sdk_removed())),
        Some(
            cmd @ ("start" | "stop" | "pause" | "resume" | "set" | "status" | "logs" | "list"),
        ) => {
            if out.json
                && matches!(
                    SessionArgs::try_parse_from(args).map(|s| s.cmd),
                    Ok(StratCmd::Logs { follow: true, .. } | StratCmd::Status { watch: true, .. })
                )
            {
                return Err(Failure::usage(
                    "interactive_only",
                    "Run velo start to follow logs or watch status in a text session.",
                ));
            }
            return Err(Failure::usage(
                "session_only_command",
                format!(
                    "Run velo start to open a session, then enter 'strat {cmd} ...' (or pipe commands to velo --stdin)."
                ),
            ));
        }
        _ => {
            return Err(Failure::usage(
                "invalid_command",
                "Expected velo strat init, test, build, bt run or bt opt. See velo help strat. For session commands run velo start, then enter 'strat ...'.",
            ));
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub async fn session_command(
    args: &[String],
    help: bool,
    out: &mut Output,
) -> CliResult<Option<Command>> {
    match args.get(1).map(String::as_str) {
        None if help => out.help(HELP)?,
        Some("-h" | "--help") if args.len() == 2 => out.help(HELP)?,
        Some("list") => {
            if let Some(opts) = parse::<ListArgs>(&args[1..], help, out)? {
                let cwd = env::current_dir()?;
                let dir = opts.dir.map(|d| cwd.join(d));
                if let Some(path) = &dir
                    && !unlinked_metadata(path)
                        .map_err(|e| Failure::usage("invalid_input", e))?
                        .is_some_and(|m| m.is_dir())
                {
                    return Err(Failure::usage(
                        "invalid_input",
                        format!("Expected a directory: {}", path.display()),
                    ));
                }
                list(&cwd, dir, out).map_err(Failure::strategy)?;
            }
        }
        Some("sdk") => return Err(Failure::usage("retired_command", sdk_removed())),
        Some("init" | "test" | "build") => local(args, help, out).await?,
        _ => {
            return Ok(
                parse::<SessionArgs>(args, help, out)?.map(|opts| Command::Strat { cmd: opts.cmd })
            );
        }
    }
    Ok(None)
}

fn parse<T: Parser>(args: &[String], help: bool, out: &Output) -> io::Result<Option<T>> {
    let args = args
        .iter()
        .map(String::as_str)
        .chain(help.then_some("--help"));
    match T::try_parse_from(args) {
        Ok(command) => Ok(Some(command)),
        Err(err) if !err.use_stderr() => {
            out.help(err)?;
            Ok(None)
        }
        Err(err) => Err(invalid(err.to_string())),
    }
}

async fn local(args: &[String], help: bool, out: &mut Output) -> CliResult {
    let cwd = env::current_dir()?;
    // Even a missing <dir> inside a project must report ERR_ALREADY_IN_PROJECT.
    if args[1] == "init" && !help && !args.iter().any(|s| matches!(s.as_str(), "--help" | "-h")) {
        ensure_outside_project(&cwd).map_err(Failure::strategy)?;
    }
    let Some(command) = parse(args, help, out)? else {
        return Ok(());
    };
    let root = match command {
        LocalCommand::Init {
            dir,
            template,
            name,
            force,
        } => {
            if dir.as_os_str().is_empty() {
                return Err(Failure::usage(
                    "invalid_input",
                    "expected a target directory: velo strat init <dir>",
                ));
            }
            let root = init(&cwd.join(dir), template, name, force);
            // Finish the file writes before observing a pending interrupt.
            tokio::task::yield_now().await;
            root.map_err(Failure::strategy)?
        }
        LocalCommand::Test {
            path,
            filter,
            timeout_ms,
            bail,
            ..
        } => return tests_run(&cwd, path, &filter, timeout_ms, bail, out).await,
        LocalCommand::Build { dir } => {
            let project =
                ProjectContext::resolve(&cwd, dir.as_deref()).map_err(Failure::strategy)?;
            return build(project, out).await.map_err(Failure::strategy);
        }
    };
    if out.json {
        out.success(json!({"project_root": root, "sdk_version": SDK_VERSION}))?;
    } else {
        println!("Initialized {} (SDK {SDK_VERSION})", root.display());
    }
    Ok(())
}

async fn build(project: ProjectContext, out: &mut Output) -> io::Result<()> {
    // Compare all embedded bytes, including the SDK_SHA256 metadata. This also
    // repairs individual missing files when the metadata is still current.
    write_files(&project.root, sdk_files(), true)?;
    let (project, artifact) = tokio::task::spawn_blocking(move || {
        let artifact = velo_strategy_bundler::build(&project.compiler());
        (project, artifact)
    })
    .await?;
    let artifact = artifact.map_err(io::Error::other)?;
    let manifest = &project.manifest;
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
    tokio::task::yield_now().await;
    let meta = artifact.meta;
    if out.json {
        out.warnings = artifact.warnings;
        out.success(meta)?;
    } else {
        for warning in artifact.warnings {
            eprintln!("WARN: {warning}")
        }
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
            #[cfg(unix)]
            let links = std::os::unix::fs::MetadataExt::nlink(&meta);
            #[cfg(windows)]
            let links = winapi_util::file::information(&fs::File::open(&path)?)?.number_of_links();
            if links != 1 {
                return Err(io::Error::other(format!(
                    "refusing hard link: {}",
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

pub fn resolve(command: &mut Command, out: &mut Output, remote: bool) -> io::Result<bool> {
    use StratCmd::*;
    let Command::Strat { cmd } = command else {
        return Ok(false);
    };
    let cwd = env::current_dir()?;
    match cmd {
        Deploy {
            name,
            prebuilt,
            params,
            payload,
        } => {
            let p = ProjectContext::resolve(&cwd, (!name.is_empty()).then(|| Path::new(name)))?;
            let prepared = if out.json {
                p.prepare_with_warnings(*prebuilt, |w| out.warnings.push(w))?
            } else {
                p.prepare(*prebuilt)?
            };
            *name = prepared.name.clone();
            *payload = Some(Box::new(
                velo_command::strategy_bundle::DeployStrategyPayload::from_project(
                    &p,
                    &prepared,
                    velo_command::command::params_to_json_map(params),
                )
                .map_err(io::Error::other)?,
            ));
            params.clear();
        }
        Start {
            name,
            prebuilt,
            bundle,
            artifact,
            expected_ipc_schema_version,
            expected_engine_parity_version,
            expected_sdk_sha256,
            ..
        } => {
            *expected_ipc_schema_version = Some(velo_command::protocol::IPC_SCHEMA_VERSION);
            *expected_engine_parity_version = Some(velo_command::protocol::ENGINE_PARITY_VERSION);
            *expected_sdk_sha256 = Some(SDK_SHA256.clone());
            if artifact.is_some() && !name.is_empty() {
                return Err(invalid("Specify either PROJECT or --artifact"));
            }
            if artifact.is_none() && name.contains('@') {
                *artifact = Some(std::mem::take(name));
            }
            if let Some(id) = artifact {
                *name = velo_command::strategy_bundle::parse_artifact_id(id)
                    .map_err(invalid)?
                    .0
                    .into();
                *bundle = None;
                return Ok(false);
            }
            let p = ProjectContext::resolve(&cwd, (!name.is_empty()).then(|| Path::new(name)))?;
            let prepared = if out.json {
                p.prepare_with_warnings(*prebuilt, |warning| out.warnings.push(warning))?
            } else {
                p.prepare(*prebuilt)?
            };
            if prepared.extended {
                let warning = format!("strategy {} [extended]", prepared.name);
                if out.json {
                    out.warnings.push(warning);
                } else {
                    eprintln!("{warning}");
                }
            }
            *name = prepared.name.clone();
            if remote {
                *artifact = Some(format!("{name}@{}", prepared.expected_sha256));
                *bundle = None;
            } else {
                *bundle = Some(Box::new(prepared));
            }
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
        } if target.is_none() && discover_project_root(&cwd)?.is_some() => {
            *target = Some(ProjectContext::resolve(&cwd, None)?.manifest.name);
            return Ok(true);
        }
        _ => (),
    }
    Ok(false)
}

fn list(cwd: &Path, dir: Option<PathBuf>, out: &Output) -> io::Result<()> {
    let mut projects = vec![];
    if dir.is_none() && discover_project_root(cwd)?.is_some() {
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
        if !out.json {
            println!(
                "{} {} {} {:?} dist: {dist}",
                m.name, m.version, m.entry, m.bundle.tier
            )
        }
    }
    if out.json {
        out.success(rows)?;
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

// The async task owns the process, even while a blocking worker owns both
// pipes. Dropping the losing select branch reaps the runner before reporting.
struct Runner {
    child: Child,
}

impl Runner {
    fn start(binary: &Path, quiet: bool) -> io::Result<Self> {
        let mut command = ProcessCommand::new(binary);
        crate::daemon::isolate_velot(&mut command);
        // Only velo handles terminal interrupts. Keep the console and stderr.
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            use windows_sys::Win32::System::Threading::CREATE_NEW_PROCESS_GROUP;
            command.creation_flags(CREATE_NEW_PROCESS_GROUP);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let child = command
            .args(["test", "--jsonl"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(if quiet {
                Stdio::null()
            } else {
                Stdio::inherit()
            })
            .spawn()?;
        Ok(Self { child })
    }

    async fn finish(mut self) -> io::Result<std::process::ExitStatus> {
        drop(self.child.stdin.take());
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

impl Drop for Runner {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

// Send one file at a time. An isolate fault is a normal reply. If V8 aborts
// the process, only the outstanding file fails and the next file starts fresh.
async fn run_test_file(
    runner: &mut Option<Runner>,
    binary: &Path,
    input: serde_json::Value,
    quiet: bool,
) -> io::Result<Vec<serde_json::Value>> {
    let mut request = input.to_string();
    request.push('\n');
    if request.len() > 32 << 20 {
        return Err(io::Error::other("strategy test input exceeds 32 MiB"));
    }
    let active = match runner {
        Some(active) => active,
        None => runner.insert(Runner::start(binary, quiet)?),
    };
    let mut stdin = active.child.stdin.take().expect("piped runner stdin");
    let stdout = active.child.stdout.take().expect("piped runner stdout");
    let reply = tokio::task::spawn_blocking(move || -> io::Result<_> {
        stdin.write_all(request.as_bytes())?;
        let mut line = String::new();
        let mut reader = BufReader::new(stdout);
        reader.read_line(&mut line)?;
        let result: Result<_, String> = serde_json::from_str(&line)?;
        Ok((stdin, reader.into_inner(), result))
    })
    .await
    .map_err(io::Error::other)
    .flatten();
    match reply {
        Ok((stdin, stdout, result)) => {
            active.child.stdin = Some(stdin);
            active.child.stdout = Some(stdout);
            result.map_err(io::Error::other)
        }
        Err(err) => {
            let status = runner.take().expect("active runner").finish().await?;
            Err(io::Error::other(format!("test runner {status}: {err}")))
        }
    }
}

async fn tests_run(
    cwd: &Path,
    path: Option<PathBuf>,
    filter: &str,
    timeout_ms: u64,
    bail: bool,
    out: &Output,
) -> CliResult {
    let mut files = Vec::new();
    let project = if let Some(path) = &path
        && path.to_string_lossy().ends_with(".test.ts")
    {
        let path = cwd.join(path);
        if !unlinked_metadata(&path)
            .map_err(|e| Failure::usage("invalid_input", e))?
            .is_some_and(|m| m.is_file())
        {
            return Err(Failure::usage(
                "invalid_input",
                format!("Expected a test file: {}", path.display()),
            ));
        }
        let file = path
            .canonicalize()
            .map_err(|e| Failure::usage("invalid_input", e))?;
        let parent = file
            .parent()
            .ok_or_else(|| Failure::usage("invalid_input", "missing parent"))?;
        let root = discover_project_root(parent)
            .map_err(Failure::strategy)?
            .ok_or_else(|| {
                Failure::usage(
                    "invalid_input",
                    format!(
                        "Test file is not inside a strategy project: {}",
                        file.display()
                    ),
                )
            })?;
        let p = ProjectContext::resolve(&root, Some(&root)).map_err(Failure::strategy)?;
        // Canonicalization hides links in the supplied path. Check those parents
        // only inside the selected project, never system aliases above its root.
        for dir in path.ancestors().skip(1) {
            let resolved = dir
                .canonicalize()
                .map_err(|e| Failure::usage("invalid_input", e))?;
            if resolved == p.root || !resolved.starts_with(&p.root) {
                break;
            }
            unlinked_metadata(dir).map_err(|e| Failure::usage("invalid_input", e))?;
        }
        files.push(file);
        p
    } else {
        let p = ProjectContext::resolve(cwd, path.as_deref()).map_err(Failure::strategy)?;
        let tests = p.root.join("tests");
        if let Some(meta) =
            unlinked_metadata(&tests).map_err(|e| Failure::usage("invalid_strategy_project", e))?
        {
            if !meta.is_dir() {
                return Err(Failure::usage(
                    "invalid_strategy_project",
                    "Expected tests/ to be a directory",
                ));
            }
            collect_tests(&tests, &mut files)?;
        }
        p
    };
    let mut entries = files
        .into_iter()
        .map(|path| {
            let entry = path
                .strip_prefix(&project.root)
                .map(|p| p.to_string_lossy().replace('\\', "/"))
                .map_err(|_| Failure::usage("invalid_input", "Test file outside project root"))?;
            project_path(&project.root, &entry).map_err(|e| Failure::usage("invalid_input", e))?;
            Ok(entry)
        })
        .collect::<CliResult<Vec<_>>>()?;
    entries.sort();
    let mut report = Vec::new();
    let mut runner = None;
    for entry in entries {
        // Also yield between files if the previous bundle failed before I/O.
        tokio::task::yield_now().await;
        let binary = crate::daemon::resolve_velot_binary()?;
        let run = async {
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
            run_test_file(&mut runner, &binary, input, out.json).await
        };
        let results = run.await.unwrap_or_else(|err| {
            vec![json!({
                "name": "load", "passed": false, "duration_ms": 0,
                "error": err.to_string(), "logs": []
            })]
        });
        for mut row in results {
            row["file"] = json!(entry);
            if !out.json {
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
    let status = match runner {
        Some(runner) => Some(runner.finish().await?),
        None => None,
    };
    let passed = report.iter().filter(|r| r["passed"] == true).count();
    let failed = report.len() - passed;
    if !out.json {
        println!("{passed} passed, {failed} failed");
    }
    let data = json!({"total":report.len(),"passed":passed,"failed":failed,"tests":report});
    if let Some(status) = status.filter(|s| !s.success()) {
        return Err(
            Failure::new("strategy_test_failed", format!("test runner {status}")).partial(data),
        );
    }
    if report.is_empty() {
        return Err(Failure::new("no_matching_tests", "no matching tests").partial(data));
    }
    if failed != 0 {
        return Err(Failure::new("strategy_test_failed", "strategy tests failed").partial(data));
    }
    if out.json {
        out.success(data)?;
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
