//! Offline checks against the shipped Markdown. Never execute a command taken from a guide.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    process::Command as Process,
};

use clap::{CommandFactory, Parser};
use velo_command::{
    command::{Command, split_repl_args},
    jobs::REPORT_FILES,
    json_envelope::{
        CLI_JSON_SCHEMA_VERSION, CliEnvelope, ErrorCategory, canonical_command_name,
        classify_command_error,
    },
    protocol::Environment,
    sdk_assets::{SDK_SOURCE, SDK_TESTING},
};

#[allow(dead_code)]
#[path = "../src/response.rs"]
mod response;

#[allow(dead_code)]
#[path = "../src/transport.rs"]
mod transport;

// daemon.rs belongs to the binary. Keep its IPC tests local to this function so the
// documentation suite doesn't register them again or require a running/built velod.
fn parse_control(
    env: Option<Environment>,
    instrument: bool,
    args: &[String],
) -> Result<bool, String> {
    #[allow(dead_code, unnameable_test_items)]
    #[path = "../src/daemon.rs"]
    mod daemon;
    match daemon::parse_control_command(env, instrument, args) {
        Ok(cmd) => Ok(cmd.is_some()),
        Err(daemon::ControlParseOutcome::DisplayedHelp) => Ok(true),
        Err(daemon::ControlParseOutcome::Error(err)) => Err(err.to_string()),
    }
}

// Binary-only hooks referenced by the daemon's display and IPC tests. Parsing
// must never dispatch a command or write a status.
mod output {
    pub fn write_daemon_status(
        _: &mut impl std::io::Write,
        _: &velo_command::protocol::DaemonInfo,
    ) -> std::io::Result<()> {
        unreachable!("parse only")
    }
}
fn command_timeout(_: Environment, _: &Command) -> std::time::Duration {
    unreachable!("parse only")
}
fn is_idempotent(_: &Command) -> bool {
    unreachable!("parse only")
}

const SKILL: &str = "skills/velo-quant";
const DESIGN: &str = "doc/design/cli-json-and-agent-skill.md";
const CONTRACT: &str = include_str!("../../../skills/velo-quant/references/cli-json-contract.md");
const OPS: &str =
    include_str!("../../../skills/velo-quant/references/paper-testnet-mainnet-ops.md");
const STRATEGY: &str =
    include_str!("../../../skills/velo-quant/references/strategy-and-backtest.md");

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn skill_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let file = entry.unwrap();
        if file.file_type().unwrap().is_dir() {
            files.extend(skill_files(&file.path()));
        } else {
            files.push(file.path());
        }
    }
    files
}

fn public_documents() -> impl Iterator<Item = PathBuf> {
    skill_files(&root().join(SKILL))
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "md"))
        .chain([root().join("README.md")])
}

#[test]
fn public_guides_exclude_internal_paths_and_names() {
    for file in public_documents() {
        let text = read(&file).to_ascii_lowercase().replace('\\', "/");
        for forbidden in ["doc/", "nautilus"] {
            assert!(
                !text.contains(forbidden),
                "{} contains {forbidden}",
                file.display()
            );
        }
    }
}

fn documents() -> Vec<PathBuf> {
    public_documents()
        .chain(["doc/design/README.md", DESIGN].map(|name| root().join(name)))
        .collect()
}

// The guides use inline links and reference definitions, including two README heading links.
fn check_link(file: &Path, dest: &str) {
    let dest = dest
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .trim_matches(['<', '>']);
    if dest.contains("://") || dest.starts_with("mailto:") {
        return;
    }
    let (path, fragment) = dest.split_once('#').unwrap_or((dest, ""));
    let target = if path.is_empty() {
        file.to_owned()
    } else {
        file.parent().unwrap().join(path.replace("%20", " "))
    };
    let resolved = target
        .canonicalize()
        .unwrap_or_else(|err| panic!("{} -> {dest}: {err}", file.display()));
    let repo = root();
    assert!(resolved.starts_with(&repo), "{} -> {dest}", file.display());
    let internal = repo.join("doc");
    if !file.starts_with(&internal) {
        assert!(
            !resolved.starts_with(&internal),
            "{} -> {dest}",
            file.display()
        );
    }
    if !fragment.is_empty() {
        assert!(
            read(&target).lines().any(|s| {
                s.starts_with('#')
                    && s.trim_start_matches('#')
                        .trim()
                        .to_lowercase()
                        .replace(' ', "-")
                        == fragment
            }),
            "missing anchor in {dest}"
        );
    }
}

#[test]
fn skill_is_discoverable_and_local_links_resolve() {
    let docs = documents();
    let skill = read(&root().join(SKILL).join("SKILL.md"));
    let lines = skill.lines().count();
    assert!(lines <= 280, "SKILL.md: {lines} lines");
    let mut header = skill.lines();
    assert_eq!(header.next(), Some("---"));
    assert_eq!(header.next(), Some("name: velo-quant"));
    assert!(
        header
            .next()
            .unwrap()
            .strip_prefix("description: ")
            .is_some_and(|s| !s.trim().is_empty())
    );
    assert_eq!(header.next(), Some("---"));
    for file in docs
        .iter()
        .filter(|file| file.parent().unwrap().ends_with("references"))
    {
        let name = file.file_name().unwrap().to_str().unwrap();
        assert!(
            skill.contains(&format!("](references/{name})")),
            "unlinked guide {name}"
        );
    }
    for file in docs {
        for line in read(&file).lines() {
            for link in line.split("](").skip(1) {
                check_link(&file, link.split_once(')').unwrap().0);
            }
            if line.trim_start().starts_with('[')
                && let Some((_, dest)) = line.split_once("]:")
            {
                check_link(&file, dest);
            }
        }
    }
}

fn code(line: &str) -> impl Iterator<Item = &str> {
    line.split('`').skip(1).step_by(2)
}

fn table_rows(doc: &str) -> impl Iterator<Item = &str> {
    doc.lines().filter(|line| line.starts_with("| "))
}

fn examples<'a>(doc: &'a str, lang: &str) -> impl Iterator<Item = &'a str> {
    let start = format!("```{lang}");
    let mut active = false;
    doc.lines().filter(move |line| {
        if line.starts_with("```") {
            active = *line == start;
            return false;
        }
        active && !line.trim().is_empty()
    })
}

#[derive(Parser)]
struct Session {
    #[command(subcommand)]
    command: Command,
}

type Grammar = BTreeMap<String, BTreeSet<String>>;

fn collect_session(cmd: &clap::Command, path: &str, grammar: &mut Grammar) {
    if cmd.has_subcommands() {
        for sub in cmd.get_subcommands().filter(|c| c.get_name() != "help") {
            collect_session(sub, format!("{path} {}", sub.get_name()).trim(), grammar);
        }
        return;
    }
    let flags = grammar.entry(path.into()).or_default();
    for arg in cmd.get_arguments() {
        if let Some(long) = arg.get_long() {
            flags.insert(format!("--{long}"));
        }
        if let Some(short) = arg.get_short() {
            flags.insert(format!("-{short}"));
        }
    }
}

fn session_grammar() -> Grammar {
    let mut grammar = Grammar::new();
    collect_session(&Session::command(), "", &mut grammar);
    grammar
}

fn canonical_names() -> BTreeSet<String> {
    let mut missing = session_grammar();
    let mut canonical = BTreeSet::new();
    for line in examples(OPS, "text") {
        let parsed = Command::parse_repl(line).unwrap_or_else(|err| panic!("{line}: {err:?}"));
        let name = canonical_command_name(&parsed);
        canonical.insert(name.to_owned());
        let leaf = match line.split_whitespace().next().unwrap() {
            short @ ("buy" | "sell") => short.to_string(),
            _ => name.replace('.', " "),
        };
        missing.remove(&leaf);
    }
    assert!(missing.is_empty(), "missing session examples: {missing:?}");
    for route in shell_grammar().keys().filter(|s| !s.is_empty()) {
        if route.starts_with("data ") || route.starts_with("strat ") {
            let cmd = format!("velo {route} ");
            assert!(
                examples(STRATEGY, "sh").any(|line| line.starts_with(&cmd)),
                "missing {route} example"
            );
        }
        let mut out = response::Output::new(true, None);
        out.identify(&split_repl_args(route).unwrap());
        canonical.insert(out.command);
    }
    assert_eq!(canonical.len(), 63);
    canonical
}

#[test]
fn every_session_leaf_has_a_parseable_example_and_canonical_name() {
    let names = table_rows(CONTRACT)
        .filter(|line| !line.starts_with("| `") && !line.contains("`command`"))
        .flat_map(code)
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    assert_eq!(names, canonical_names());
}

// Query only built-in help and fixed, side-effect-free probes, with no access to a daemon.
fn cli(args: &str, status: i32) -> String {
    let tmp = tempfile::tempdir().unwrap();
    let out = Process::new(env!("CARGO_BIN_EXE_velo"))
        .args(args.split_ascii_whitespace())
        .current_dir(tmp.path())
        .env(
            "VELO_IPC_NAMESPACE",
            format!("skill-{}", std::process::id()),
        )
        .env("VELO_CI_LOOPBACK_ONLY", "1")
        .env("VELO_ALIASES_FILE", tmp.path().join("aliases.json"))
        .env("VELO_DATA_DIR", tmp.path().join("data"))
        .env("VELO_DAEMON_BIN", tmp.path().join("missing"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(status), "{args}: {out:?}");
    assert!(out.stderr.is_empty(), "{args}: {out:?}");
    String::from_utf8(out.stdout).unwrap()
}

fn flags(line: &str) -> impl Iterator<Item = &str> {
    line.split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
        .filter(|s| {
            s.starts_with('-')
                && s.trim_start_matches('-')
                    .starts_with(|c: char| c.is_ascii_alphabetic())
        })
}

// The engine owns run/opt help. Do not link it or start velod to inspect its clap fields.
fn job_flags(source: &str, args: &str) -> BTreeSet<String> {
    let fields = source
        .split_once(&format!("struct {args} {{"))
        .unwrap()
        .1
        .split_once('}')
        .unwrap()
        .0;
    fields
        .split("#[arg(")
        .skip(1)
        .map(|field| {
            let (attr, decl) = field.split_once(")]").unwrap();
            let attr = attr.trim().strip_prefix("long").unwrap().trim();
            let name = if attr.starts_with('=') {
                attr.split('"').nth(1).unwrap().to_string()
            } else {
                decl.split(':')
                    .next()
                    .unwrap()
                    .split_whitespace()
                    .last()
                    .unwrap()
                    .replace('_', "-")
            };
            format!("--{name}")
        })
        .collect()
}

const OPT_SOURCE: &str = include_str!("../../../crates/velo-backtest/src/optimization/mod.rs");

fn shell_grammar() -> &'static Grammar {
    static SHELL: std::sync::OnceLock<Grammar> = std::sync::OnceLock::new();
    SHELL.get_or_init(load_shell_grammar)
}

fn load_shell_grammar() -> Grammar {
    let mut shell = Grammar::new();
    let help = cli("--help", 0);
    let data = cli("data --help", 0);
    let commands = data
        .split_once("Commands:")
        .unwrap()
        .1
        .split_once("Options:")
        .unwrap()
        .0;
    let verbs = commands
        .lines()
        .filter_map(|s| s.split_whitespace().next())
        .filter(|s| *s != "help");
    assert_eq!(
        verbs.collect::<BTreeSet<_>>(),
        BTreeSet::from(["ls", "pull"])
    );
    let strat = cli("strat --help", 0);
    let entries = [
        "strat init",
        "strat build",
        "strat test",
        "strat bt run",
        "strat bt opt",
        "strat deploy",
        "strat logs",
    ];
    let advertised: BTreeSet<_> = strat
        .lines()
        .map(str::trim)
        .filter_map(|l| l.strip_prefix("velo "))
        .map(|l| l.split(['<', '[']).next().unwrap().trim())
        .collect();
    assert_eq!(advertised, BTreeSet::from(entries));
    for route in [
        "",
        "start",
        "stop",
        "status",
        "data ls",
        "data pull",
        "auth check-agent",
        "auth login",
        "auth status",
        "auth logout",
        "profile ls",
        "profile use",
        "profile show",
        "strat init",
        "strat build",
        "strat test",
        "strat deploy",
        "strat logs",
        "audit logs",
    ] {
        let output = if route.is_empty() {
            help.clone()
        } else {
            cli(&format!("{route} --help"), 0)
        };
        assert!(
            output.contains(format!("Usage: velo {route}").trim_end()),
            "{route}: {output}"
        );
        let opts = output
            .split_once("Options:")
            .unwrap()
            .1
            .lines()
            .skip(1)
            .take_while(|l| !l.trim().is_empty())
            .flat_map(flags);
        shell.insert(route.into(), opts.map(str::to_owned).collect());
    }
    for cmd in ["start", "stop", "status", "data", "auth", "profile", "help"] {
        assert!(
            help.lines()
                .any(|l| l.split_whitespace().next() == Some(cmd)),
            "{cmd}"
        );
    }
    for local in ["help", "alias", "unalias"] {
        shell.entry(local.into()).or_default();
    }
    let run = include_str!("../../../crates/velo-backtest/src/backtest_cli.rs");
    for (name, source, args) in [("run", run, "RunArgs"), ("opt", OPT_SOURCE, "OptArgs")] {
        let mut options = job_flags(source, args);
        options.extend(job_flags(run, "MarketArgs"));
        options.extend(job_flags(run, "SimArgs"));
        options.insert("--prebuilt".into());
        shell.insert(format!("strat bt {name}"), options);
    }
    shell
}

fn velo_binary(word: &str) -> bool {
    matches!(word.rsplit(['/', '\\']).next(), Some("velo" | "velo.exe"))
}

fn is_env_assignment(token: &str) -> bool {
    let Some((name, _)) = token.split_once('=') else {
        return false;
    };
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

// A shell may set variables both before and after the env utility.
fn env_prefix<'a>(words: impl Iterator<Item = &'a str>) -> usize {
    let mut seen_env = false;
    words
        .take_while(|&word| {
            if word == "env" && !seen_env {
                seen_env = true;
                return true;
            }
            is_env_assignment(word)
        })
        .count()
}

// Match split_repl_args' quoting rules while retaining the original slices.
fn outside_quotes() -> impl FnMut(char) -> bool + Clone {
    let mut quote = None;
    let mut escaped = false;
    move |ch| {
        if escaped {
            escaped = false;
        } else if let Some(end) = quote {
            if ch == end {
                quote = None;
            } else if end == '"' && ch == '\\' {
                escaped = true;
            }
        } else if matches!(ch, '"' | '\'') {
            quote = Some(ch);
        } else {
            return true;
        }
        false
    }
}

fn command_words(line: &str) -> impl Iterator<Item = &str> + Clone {
    let mut outside = outside_quotes();
    let words = line
        .split(move |ch: char| outside(ch) && ch.is_whitespace())
        .filter(|s| !s.is_empty());
    let prefix = env_prefix(words.clone());
    words.skip(prefix).flat_map(str::split_whitespace)
}

fn is_session_verb(word: &str, session: &Grammar) -> bool {
    session
        .keys()
        .any(|k| k.split_whitespace().next() == Some(word))
}

fn is_known_or_retired_verb(word: &str, session: &Grammar) -> bool {
    matches!(
        word,
        "start"
            | "stop"
            | "status"
            | "data"
            | "auth"
            | "profile"
            | "strat"
            | "help"
            | "alias"
            | "unalias"
            | "bt"
            | "backtest"
            | "mcp"
            | "replay"
            | "reload"
            | "handover"
            | "indicator"
    ) || is_session_verb(word, session)
}

// Only infer a command outside Markdown code when the line looks like a CLI call.
fn bare_cli_line(line: &str, session: &Grammar) -> bool {
    if !line.is_ascii()
        || line.contains('`')
        || line.contains("](")
        || line.trim_end().ends_with(['.', ',', ';', ':', '?', '!'])
    {
        return false;
    }
    let mut words = command_words(line);
    let Some(head) = words.next().filter(|word| velo_binary(word)) else {
        return false;
    };
    if head.contains(['/', '\\']) || head.ends_with(".exe") {
        return true;
    }
    let Some(next) = words.next() else {
        return false;
    };
    next.starts_with("--")
        || matches!(next, "-h" | "-V")
        || next.starts_with(['"', '\''])
        || is_known_or_retired_verb(next, session)
        || (next.starts_with('-')
            && next.len() >= 2
            && words.any(|w| is_known_or_retired_verb(w, session)))
}

fn snippets<'a>(doc: &'a str, session: &Grammar) -> Vec<&'a str> {
    let mut result = Vec::new();
    let mut fenced = false;
    let mut mermaid = false;
    for line in doc.lines().map(str::trim) {
        if let Some(lang) = line.strip_prefix("```") {
            fenced = !fenced;
            mermaid = fenced && lang.trim() == "mermaid";
        } else if mermaid {
            continue;
        } else if fenced || bare_cli_line(line, session) {
            result.push(line);
        } else {
            result.extend(code(line));
        }
    }
    assert!(!fenced, "unclosed code fence");
    result
}

// Split shell operators, preserving quoted expressions and choices like <ls|pull>.
fn split_shell_segments(snippet: &str) -> Vec<&str> {
    let mut segments = Vec::new();
    let mut chars = snippet.char_indices().peekable();
    let mut start = 0;
    let mut outside = outside_quotes();
    while let Some((i, ch)) = chars.next() {
        if !outside(ch) {
            continue;
        }
        match ch {
            '<' if snippet[i..].contains('>') => {
                chars.find(|&(_, c)| c == '>');
            }
            '|' | ';' | '&' => {
                let double = ch != ';' && chars.next_if(|&(_, c)| c == ch).is_some();
                if ch == '&' && !double {
                    continue;
                }
                segments.push(snippet[start..i].trim());
                start = i + 1 + usize::from(double);
            }
            _ => {}
        }
    }
    segments.push(snippet[start..].trim());
    segments
}

// Mirror Options' trailing command boundary. The binary removes --json both
// from argv and from the one-argument REPL form, never past a literal "--".
#[derive(Default, Parser)]
#[command(version)]
struct Globals {
    #[arg(long, value_parser = ["local", "cloud"])]
    target: Option<String>,
    #[arg(long)]
    profile: Option<String>,
    #[arg(long)]
    environment: Option<Environment>,
    #[arg(long)]
    instrument: Option<String>,
    #[arg(long)]
    no_autostart: bool,
    #[arg(long, conflicts_with = "command")]
    stdin: bool,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    command: Vec<String>,
}

fn strip_json(args: &mut Vec<String>) -> Result<(), String> {
    let mut literal = false;
    for arg in args.iter().take_while(|a| *a != "--") {
        if matches!(
            arg.split('=').next(),
            Some("--execute" | "--connect" | "--workdir")
        ) {
            return Err(format!("retired option {arg}"));
        }
    }
    args.retain(|arg| {
        literal |= arg == "--";
        literal || arg != "--json"
    });
    Ok(())
}

fn valid_metric(value: &str) -> bool {
    OPT_SOURCE
        .split_once("pub enum OptMetric {")
        .unwrap()
        .1
        .split_once('}')
        .unwrap()
        .0
        .lines()
        .any(|line| line.trim() == format!("#[value(name = \"{value}\")]"))
}

fn normalize_args(parts: &mut [String]) {
    for arg in parts {
        // Square brackets in syntax references denote optional arguments.
        if let Some(optional) = arg.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            *arg = optional.to_owned();
        }
        let value = arg
            .split_once('=')
            .filter(|(key, _)| key.starts_with("--"))
            .map_or(arg.as_str(), |(_, value)| value);
        let sample = match value {
            "$ENV" | "<ENV>" | "<env>" => "testnet",
            "$SYM" | "<SYM>" | "<sym>" | "<SYMBOL>" | "<symbol>" => "BTC",
            "<SEQ>" | "<seq>" => "0",
            "<N>" | "<n>" => "50",
            "$FROM" | "<FROM>" | "<from>" | "<ms>" | "<MS>" => "1704083260000",
            "$TO" | "<TO>" | "<to>" => "1704083290000",
            "<run-id>" | "<RUN_ID>" | "<id>" | "<ID>" => "demo-1",
            "<path>" | "<PATH>" | "<dir>" | "<DIR>" | "<project-dir>" => "./demo",
            "$URL" | "<URL>" | "<url>" => "https://data.velod.ai/v1",
            _ => continue,
        };
        arg.replace_range(arg.len() - value.len().., sample);
    }
}

fn has_placeholder(parts: &[String]) -> bool {
    parts.iter().any(|p| p.contains('<') && p.contains('>'))
}

fn check_local(parts: &[String], shell: &Grammar) -> Result<(), String> {
    let depth = match parts[0].as_str() {
        "strat" if parts.get(1).is_some_and(|s| s == "bt") => 3,
        "strat" | "data" | "auth" | "profile" => 2,
        _ => 1,
    };
    let Some((path, rest)) = parts.split_at_checked(depth) else {
        return Err(format!("incomplete command: {parts:?}"));
    };
    if has_placeholder(path) {
        return Ok(());
    }
    let route = path.join(" ");
    let opts = shell
        .get(&route)
        .ok_or_else(|| format!("unknown shell route {route}"))?;
    let mut args = rest.iter().map(String::as_str);
    while let Some(arg) = args.next() {
        if arg == "--" {
            break;
        }
        let (key, value) = arg
            .split_once('=')
            .map_or((arg, None), |(k, v)| (k, Some(v)));
        if key.starts_with('-') && !matches!(key, "-h" | "--help") && !opts.contains(key) {
            return Err(format!("{route}: unexpected {key}"));
        }
        if key == "--metric"
            && !value
                .or_else(|| args.next())
                .is_some_and(|v| (v.starts_with('<') && v.ends_with('>')) || valid_metric(v))
        {
            return Err("invalid optimization metric".into());
        }
    }
    Ok(())
}

fn check_invocation(example: &str, shell: &Grammar, session: &Grammar) -> Result<(), String> {
    let Some(head) = example.split_whitespace().next() else {
        return Ok(());
    };
    let session_verb = |word: &str| is_session_verb(word, session);
    let prefixed = head == "env" || is_env_assignment(head) || head.starts_with(['"', '\'']);
    if !velo_binary(head) && !session_verb(head) && !prefixed {
        return Ok(());
    }
    let mut parts = split_repl_args(example)?;
    let prefix = env_prefix(parts.iter().map(String::as_str));
    let Some(first) = parts.get(prefix) else {
        return Ok(());
    };
    let top = velo_binary(first);
    if !top && !session_verb(first) {
        return Ok(());
    }
    if !top && prefix != 0 {
        return Err("shell assignments are not valid in a session".into());
    }
    parts.drain(..prefix);
    normalize_args(&mut parts);
    strip_json(&mut parts)?;
    let mut globals = Globals::default();
    if top {
        let separators = parts.iter().filter(|s| *s == "--").count();
        globals = match Globals::try_parse_from(parts) {
            Ok(g) => g,
            Err(err) if !err.use_stderr() => return Ok(()),
            Err(err) => return Err(err.to_string()),
        };
        parts = std::mem::take(&mut globals.command);
        if parts.iter().filter(|s| *s == "--").count() < separators {
            parts.insert(0, "--".into());
        } else if let [line] = parts.as_slice()
            && line.contains(char::is_whitespace)
        {
            parts = split_repl_args(line)?;
            normalize_args(&mut parts);
            strip_json(&mut parts)?;
        }
    }
    let Some(first) = parts.first().map(String::as_str) else {
        return Ok(());
    };
    let sub = parts.get(1).map(String::as_str);
    const SESSION_ONLY: &[&str] = &[
        "start", "stop", "pause", "resume", "set", "status", "list", "sdk",
    ];
    if top
        && (matches!(first, "bt" | "backtest" | "mcp")
            || (first == "strat" && sub.is_some_and(|s| SESSION_ONLY.contains(&s))))
    {
        return Err(format!("not a top-level command: {example}"));
    }
    // Inline references can name a command family or describe syntax, not a call.
    if parts.len() == 1 && (!top || matches!(first, "data" | "strat" | "auth" | "profile")) {
        return Ok(());
    }
    // Local options and concrete metrics are checkable even with template values.
    if top
        && matches!(first, "data" | "strat" | "auth" | "profile")
        && !(first == "strat" && matches!(sub, Some("logs" | "deploy")))
    {
        return check_local(&parts, shell);
    }
    if has_placeholder(&parts) {
        return Ok(());
    }
    if top {
        if first == "start" && globals.no_autostart {
            return Err("--no-autostart conflicts with start".into());
        }
        if parse_control(globals.environment, globals.instrument.is_some(), &parts)? {
            return Ok(());
        }
        if matches!(first, "help" | "alias" | "unalias") {
            return check_local(&parts, shell);
        }
    }
    // strat.rs handles an optional project directory before Command::parse_tokens.
    if first == "strat" && sub == Some("list") && parts.len() == 3 && !parts[2].starts_with('-') {
        parts.pop();
    } else if first == "strat" && matches!(sub, Some("init" | "build" | "test")) {
        return check_local(&parts, shell);
    }
    Command::parse_tokens(&parts)
        .map(|_| ())
        .map_err(|e| e.message)
}

fn check_examples(
    doc: &str,
    shell: &Grammar,
    session: &Grammar,
    documented: &mut BTreeSet<String>,
) -> Result<(), String> {
    let joined = doc.replace("\\\r\n", " ").replace("\\\n", " ");
    for snippet in snippets(&joined, session) {
        for segment in split_shell_segments(snippet) {
            let words = command_words(segment);
            let Some(head) = words.clone().next() else {
                continue;
            };
            let binary = head
                .rsplit(['/', '\\'])
                .next()
                .unwrap()
                .trim_end_matches(".exe");
            if matches!(
                binary,
                "cargo" | "velo-collector" | "velo-cli" | "velo-backtest"
            ) {
                continue;
            }
            for word in words.take_while(|word| *word != "--") {
                if !word.trim_start_matches(['"', '\'', '[']).starts_with('-') {
                    continue;
                }
                for flag in flags(word) {
                    if !shell
                        .values()
                        .chain(session.values())
                        .any(|opts| opts.contains(flag))
                    {
                        return Err(format!("{segment}: unknown option {flag}"));
                    }
                    documented.insert(flag.to_owned());
                }
            }
            let command = segment
                .strip_prefix("echo ")
                .map_or(segment, |s| s.trim_matches(['"', '\'']));
            check_invocation(command, shell, session).map_err(|err| format!("{segment}: {err}"))?;
        }
    }
    Ok(())
}

#[test]
fn documented_routes_and_flags_match_cli_and_session_grammars() {
    let shell = shell_grammar();
    let session = session_grammar();
    let mut documented = BTreeSet::new();
    for path in documents() {
        let doc = read(&path);
        let current = if path.ends_with(DESIGN) {
            let (current, future) = doc.split_once("\n## 未来演进预留").unwrap();
            assert!(future.trim().starts_with("本阶段不实施") && !future.contains("\n## "));
            current
        } else {
            &doc
        };
        for item in [
            "VELO_CLI_EXECUTION_POLICY",
            "VELO_CALLER_TAG",
            "Request.caller",
            "AuditRecord.caller",
        ] {
            assert!(!current.contains(item), "{}: {item}", path.display());
        }
        for line in current.lines().filter(|s| !s.trim_start().starts_with('|')) {
            assert!(valid_control_note(line), "{}: {line}", path.display());
        }
        let mut flags = BTreeSet::new();
        check_examples(current, shell, &session, &mut flags)
            .unwrap_or_else(|err| panic!("{}: {err}", path.display()));
        if path.starts_with(root().join(SKILL)) {
            documented.extend(flags);
        }
    }
    for route in ["", "data ls", "data pull"] {
        assert!(
            shell[route].is_subset(&documented),
            "{route}: {:?}",
            shell[route].difference(&documented)
        );
    }
    for (_, flag, file) in REPORT_FILES {
        assert!(STRATEGY.contains(&format!("`{flag}`")) && STRATEGY.contains(&format!("`{file}`")));
    }
}

const CONTROL_ERROR: &str = "strategy_control_unavailable";

fn valid_control_note(line: &str) -> bool {
    if !code(line).any(|token| token == CONTROL_ERROR) {
        return true;
    }
    let mut category = false;
    let mut retry = false;
    for token in code(line) {
        match token {
            "strategy_error" => category = true,
            "retryable: false" => retry = true,
            _ if token.starts_with("retryable")
                || serde_json::from_value::<ErrorCategory>(token.into()).is_ok() =>
            {
                return false;
            }
            _ => {}
        }
    }
    category && retry
}

fn valid_exit_label(status: u8, label: &str) -> bool {
    let required: &[&str] = match status {
        0 => &["成功"],
        1 => &["业务", "运行", "部分失败"],
        2 => &["参数", "语法", "入口拒绝"],
        130 => &["Ctrl-C", "取消"],
        _ => return false,
    };
    required.iter().all(|word| label.contains(word))
}

fn parse_example(line: &str, names: &BTreeSet<String>) -> Result<CliEnvelope, String> {
    let envelope: CliEnvelope = serde_json::from_str(line).map_err(|e| e.to_string())?;
    if !names.contains(&envelope.command) {
        return Err(format!("unknown JSON command: {}", envelope.command));
    }
    Ok(envelope)
}

#[test]
fn json_examples_categories_retry_rules_and_exit_codes() {
    let names = canonical_names();
    let mut saw_quote = false;
    let mut saw_mismatch = false;
    for line in examples(CONTRACT, "json") {
        let envelope = parse_example(line, &names).unwrap();
        assert_eq!(envelope.schema_version, CLI_JSON_SCHEMA_VERSION);
        assert_eq!(envelope.ok, envelope.error.is_none());
        if let Some(error) = envelope.error {
            if error.code == "daemon_version_mismatch" {
                assert_eq!(
                    (error.category, error.retryable),
                    (ErrorCategory::DaemonUnavailable, false)
                );
                saw_mismatch = true;
            }
            assert_eq!(
                classify_command_error(&error.code),
                (error.category, error.retryable)
            );
        } else {
            let data = envelope.data.unwrap();
            if envelope.command == "query.quote" {
                let result: velo_command::protocol::CommandResult =
                    serde_json::from_value(data.clone()).unwrap();
                let quote = result.quote.unwrap();
                assert_eq!(serde_json::to_value(&quote).unwrap(), data["quote"]);
                assert_eq!(quote.instrument_id, "BTC-USD-PERP.HYPERLIQUID");
                saw_quote = true;
            }
        }
    }
    assert!(saw_mismatch && saw_quote);
    let mut categories = BTreeSet::new();
    let mut exits = Vec::new();
    for row in table_rows(CONTRACT).filter(|l| l.starts_with("| `")) {
        let mut fields = code(row);
        let key = fields.next().unwrap();
        if let Ok(status) = key.parse::<u8>() {
            assert!(
                valid_exit_label(status, row.split('|').nth(2).unwrap()),
                "{row}"
            );
            exits.push(status);
            continue;
        }
        let category: ErrorCategory = serde_json::from_value(serde_json::json!(key)).unwrap();
        assert!(categories.insert(key), "{key}");
        let retry = fields.next().unwrap().parse::<bool>().unwrap();
        // Require a documentation decision when the public enum grows.
        use ErrorCategory::*;
        let expected_retry = match category {
            DaemonUnavailable | Canceled => true,
            InvalidInput | PolicyDenied | RiskDenied | StrategyError | ExecutionIncomplete
            | InternalError => false,
        };
        assert_eq!(retry, expected_retry, "{key}");
        if category == ErrorCategory::StrategyError {
            assert!(
                code(row).skip(2).any(|field| field == CONTROL_ERROR),
                "{row}"
            );
        }
        let mut count = 0;
        for pattern in fields {
            let sample = pattern.replace('*', "example");
            assert_eq!(
                classify_command_error(&sample),
                (category, retry),
                "{pattern}"
            );
            count += 1;
        }
        assert!(count > 0, "{key}");
    }
    assert_eq!(categories.len(), 8);
    assert_eq!(
        classify_command_error(CONTROL_ERROR),
        (ErrorCategory::StrategyError, false)
    );
    assert!(
        CONTRACT
            .lines()
            .any(|s| !s.trim_start().starts_with('|') && code(s).any(|v| v == CONTROL_ERROR))
    );
    assert_eq!(
        exits,
        [
            0,
            response::Failure::new("internal_error", "").status,
            response::Failure::usage("invalid_input", "").status,
            response::Failure::new("canceled", "").status
        ]
    );
    assert_eq!(exits, [0, 1, 2, 130]);
    for (args, status, command) in [
        ("--json status", 0, "status"),
        ("--no-autostart query balance --json", 1, "query.balance"),
        ("--json strat status", 2, "strat.status"),
        ("--json strat bt run --report-dir", 2, "strat.bt.run"),
        (
            "--json strat bt opt --prebuilt --prebuilt",
            2,
            "strat.bt.opt",
        ),
    ] {
        let envelope: CliEnvelope = serde_json::from_str(&cli(args, status)).unwrap();
        assert_eq!(envelope.command, command);
        assert_eq!(envelope.ok, status == 0);
    }
}

#[test]
fn json_regressions() {
    let names = BTreeSet::from(["query.balance".to_owned()]);
    let sample = r#"{"schema_version":1,"ok":true,"command":"query.balance","data":{}}"#;
    assert!(parse_example(sample, &names).is_ok());
    assert!(parse_example(&sample.replace("query.balance", "query.bad"), &names).is_err());
    let note = "`strategy_control_unavailable` 归 `strategy_error`，`retryable: false`";
    assert!(valid_control_note(note));
    assert!(!valid_control_note(
        &note.replace("strategy_error", "daemon_unavailable")
    ));
    assert!(!valid_control_note(&note.replace("false", "true")));
    assert!(!valid_control_note(&format!("{note} `daemon_unavailable`")));
    assert!(!valid_control_note(&format!("{note} `retryable: true`")));
    assert!(!valid_exit_label(2, "运行、语法、顶层入口拒绝"));
}

#[test]
fn sdk_symbols_are_exports_of_the_documented_module() {
    let mut exports = BTreeSet::new();
    for (module, source, required) in [
        (
            "@velo/strategy-sdk",
            SDK_SOURCE,
            "defineStrategy StrategyContext StrategyModule Indicators VeloIndicator",
        ),
        (
            "@velo/strategy-sdk/testing",
            SDK_TESTING,
            "describe test assert createTestHarness",
        ),
    ] {
        let row = table_rows(STRATEGY)
            .find(|line| code(line).next() == Some(module))
            .unwrap();
        let documented = code(row).skip(1).collect::<BTreeSet<_>>();
        let exported = source
            .lines()
            .filter_map(|line| line.strip_prefix("export "))
            .filter_map(|decl| decl.split_whitespace().nth(1))
            .map(|name| name.split(['<', '(']).next().unwrap())
            .collect::<BTreeSet<_>>();
        for symbol in required.split_whitespace() {
            assert!(documented.contains(symbol), "{module}: missing {symbol}");
        }
        for symbol in documented {
            assert!(
                exported.contains(symbol),
                "{module} does not export {symbol}"
            );
        }
        exports.extend(exported);
    }
    for token in STRATEGY.lines().flat_map(code) {
        let (name, call) = token
            .split_once('(')
            .map_or((token, false), |(name, _)| (name.trim(), true));
        // Standalone camelCase references also name SDK exports. Member calls
        // and file paths are not top-level identifiers.
        if name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            && (call || (!name.contains('_') && name.chars().any(|c| c.is_ascii_uppercase())))
        {
            assert!(exports.contains(name), "unknown SDK export {name}");
        }
    }
    for name in STRATEGY.split("Indicators.").skip(1) {
        let name = name
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .next()
            .unwrap();
        if !name.is_empty() {
            assert!(
                SDK_SOURCE.contains(&format!("{name}: nativeIndicator(")),
                "{name}"
            );
        }
    }
}

fn valid_preflight(doc: &str) -> bool {
    let Some((_, section)) = doc.split_once("## 实盘变更必须先核验") else {
        return false;
    };
    let section = section.split("\n## ").next().unwrap();
    if section.lines().filter(|line| *line == "```sh").count() != 1 {
        return false;
    }
    let expected = [
        "status",
        "query status",
        "risk status",
        "query positions",
        "query orders",
    ];
    examples(section, "sh")
        .map(|s| split_repl_args(s).ok())
        .eq(expected.map(|command| {
            split_repl_args(&format!(
                "velo --environment $ENV --no-autostart --json {command}"
            ))
            .ok()
        }))
}

#[test]
fn live_preflight_is_complete_and_ordered() {
    assert!(valid_preflight(OPS));
    assert!(!valid_preflight(
        &OPS.replace("query positions", "query orders")
    ));
    assert!(!valid_preflight(&OPS.replace(
        "--no-autostart --json risk status",
        "--json risk status"
    )));
}

#[test]
fn paper_market_examples_require_online_data() {
    let (_, paper) = OPS.split_once("### 离线 Paper").unwrap();
    let (offline, online) = paper.split_once("### 在线 Paper").unwrap();
    let online = online.split_once("### Testnet").unwrap().0;
    for (section, mode) in [(offline, "--offline"), (online, "--mainnet-data")] {
        assert!(examples(section, "sh").any(|s| s.starts_with("velo start ") && s.contains(mode)));
    }
    for query in ["query instruments", "query instrument BTC"] {
        assert!(
            examples(offline, "sh").any(|s| s.ends_with(query)),
            "{query}"
        );
    }
    for query in ["query quote", "query book"] {
        assert!(
            !examples(offline, "sh").any(|s| s.contains(query)),
            "{query}"
        );
        assert!(examples(online, "sh").any(|s| s.contains(query)), "{query}");
    }
}

#[test]
fn command_regressions() {
    let session = session_grammar();
    let shell = shell_grammar();
    for example in [
        "./target/debug/velo --json strat start ./demo",
        "velo --json bt run",
        "velo --json mcp",
        r#"target\debug\velo.exe --environment=paper --instrument BTC "--json strat status""#,
        "velo start --environment paper --offline --mainnet-data --detach --json",
        "velo start --environment testnet --dms-timeout-secs 14",
        "velo --no-autostart start",
        "velo status --wrong",
        "velo query orders --workdir=tmp",
        "velo --connect=paper status",
        "velo start --execute=true",
        "velo --stdin query orders",
        "limit buy 1 50000 --dms-timeout-secs 15",
    ] {
        assert!(
            check_invocation(example, shell, &session).is_err(),
            "{example}"
        );
    }
    for example in [
        "velo --environment=paper --no-autostart --json status",
        "target/debug/velo --instrument=BTC 'query quote --json'",
        "velo.exe start --environment paper --offline --detach --json",
        "velo-collector --json mcp",
        "strat start ./demo",
        "limit buy 1 50000 -s BTC",
    ] {
        check_invocation(example, shell, &session).unwrap_or_else(|e| panic!("{example}: {e}"));
    }
    let check = |s: &str| check_examples(s, shell, &session, &mut BTreeSet::new());
    for example in [
        "velo 是命令行客户端，velod 是后台服务。",
        "velo 的测试样例以 -test 作为文件名后缀。",
        "-test 是文件名后缀。",
        "使用 velo 时，-test 是文件名后缀。",
        "velo is the command-line client and velod is the daemon.",
        "velo uses -test as a file suffix.",
        "velo uses -test as a suffix",
        "velo 支持 `status` 与 `--json`。",
        "velo status is described [here](README.md)",
        "velo status displays the daemon state.",
        "./target/debug/velo --json status --environment paper",
        "```sh\nVELO_IPC_NAMESPACE=demo ./target/debug/velo --environment paper --no-autostart --json status\n```",
        "```mermaid\nvelo --> velod\n```",
        "`ENV=testnet`",
        "`FOO=-bar env A_1=2 velo --environment=<env> status`",
        "`FOO='text -bar | x' env A_1=2 velo --environment=paper status`",
        "`env FOO=demo cargo build --locked`",
        "`strat logs --after-seq <SEQ> --tail <N>`",
        "`strat logs <run-id> --offline`",
        "`strat pause <run-id>`",
        "`velo data <ls|pull> --json`",
        "`velo strat bt opt --strategy=<path> --metric=sharpe`",
        "`velo strat bt opt --strategy <custom> --metric <metric>`",
    ] {
        let result = check(example);
        assert!(result.is_ok(), "{example}: {result:?}");
    }
    for example in [
        "velo --json strat start demo",
        "velo status --wrong",
        "velo strat logs --tail bad",
        "velo --json bt run",
        "velo --json mcp",
        "velo mcp",
        "velo -x status",
        "velo 支持 `--connection-timeout` 选项。",
        "velo 支持 `--wrong`。",
        "VELO_IPC_NAMESPACE=demo velo --json mcp",
        "env VELO_IPC_NAMESPACE=demo velo status --wrong",
        "env FOO='text && x' velo --json mcp",
        "```sh\nVELO_IPC_NAMESPACE=demo ./target/debug/velo --json strat start ./demo\n```",
        "```sh\nVELO_IPC_NAMESPACE=demo velo --json mcp\n```",
        "```sh\nVELO_IPC_NAMESPACE=demo velo --json bt run\n```",
        "```sh\nexport VELO_IPC_NAMESPACE=demo && ./target/debug/velo --json mcp\n```",
        "`env velo --json mcp`",
        "`env A=1 B=2 velo --json strat stop demo`",
        "`A=1 limit buy 1 50000`",
        "`env A=1 strat start demo`",
        "`velo status || velo mcp`",
        "`velo status; velo --json bt run`",
        "`velo --environment <env> start --offline --mainnet-data`",
        "`velo --environment=<ENV> start --offline --mainnet-data`",
        "`velo strat bt opt --strategy <path> --metric rubbish`",
        "`velo strat bt opt --strategy=<project-dir> --metric=rubbish`",
        "`velo strat bt opt --strategy <custom> --metric rubbish`",
        "`velo data ls --symbol <custom> --offline`",
        "`strat logs <run-id> --after-seq <SEQ> --tail bad`",
    ] {
        assert!(check(example).is_err(), "{example}");
    }
    assert_eq!(
        split_shell_segments(
            r#"echo 'a|b' && echo "c;d||e" | velo data <ls|pull>; velo status || echo ok"#
        ),
        [
            "echo 'a|b'",
            r#"echo "c;d||e""#,
            "velo data <ls|pull>",
            "velo status",
            "echo ok"
        ]
    );
    assert!(is_env_assignment("_A1=-bar"));
    for token in ["=x", "9A=x", "A-B=x", "--environment=paper"] {
        assert!(!is_env_assignment(token), "{token}");
    }
    assert!(check("-test 是文件名后缀").is_ok());
    assert!(check("`audit-<env>-YYYYMMDD.jsonl`").is_ok());
    assert!(check("`--connection-timeout`").is_err());
    assert!(check("```sh\n echo ok | ./target/debug/velo \\\n  mcp\n```").is_err());
    assert!(valid_metric("sharpe") && !valid_metric("rubbish"));
    let mut tokens = split_repl_args("query order --json -- --json --connect").unwrap();
    strip_json(&mut tokens).unwrap();
    assert_eq!(tokens, ["query", "order", "--", "--json", "--connect"]);
}
