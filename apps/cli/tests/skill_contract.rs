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
    sdk_assets::{SDK_SOURCE, SDK_TESTING},
};

// The exit policy lives in the binary, not the wire crate.
#[allow(dead_code)]
#[path = "../src/response.rs"]
mod response;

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

fn guides() -> Vec<PathBuf> {
    skill_files(&root().join(SKILL))
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "md"))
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
    assert!(
        target.canonicalize().is_ok_and(|p| p.starts_with(root())),
        "{} -> {dest}",
        file.display()
    );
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
    let mut docs = guides();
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
    docs.extend(["README.md", "doc/design/README.md", DESIGN].map(|name| root().join(name)));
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

#[test]
fn every_session_leaf_has_a_parseable_example_and_canonical_name() {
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
    let names = table_rows(CONTRACT)
        .filter(|line| !line.starts_with("| `") && !line.contains("`command`"))
        .flat_map(code)
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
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
    assert_eq!(names, canonical);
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

fn shell_grammar() -> Grammar {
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
        "strat init",
        "strat build",
        "strat test",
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
    for cmd in ["start", "stop", "status", "data", "help"] {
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
    let opt = include_str!("../../../crates/velo-backtest/src/optimization/mod.rs");
    for (name, source, args) in [("run", run, "RunArgs"), ("opt", opt, "OptArgs")] {
        let mut options = job_flags(source, args);
        options.extend(job_flags(run, "MarketArgs"));
        options.extend(job_flags(run, "SimArgs"));
        options.insert("--prebuilt".into());
        shell.insert(format!("strat bt {name}"), options);
    }
    shell
}

fn check_invocation(example: &str, shell: &Grammar, session: &Grammar) {
    let mut parts = split_repl_args(example).unwrap();
    let top = parts.first().is_some_and(|s| s == "velo");
    if top {
        parts.remove(0);
        parts.retain(|s| s != "--json");
        while let Some(flag) = parts.first().filter(|s| s.starts_with('-')) {
            let key = flag.split('=').next().unwrap();
            assert!(shell[""].contains(key), "{example}: {key}");
            let value = matches!(key, "--environment" | "--instrument") && !flag.contains('=');
            parts.drain(..1 + usize::from(value));
        }
        if parts.len() == 1 && parts[0].contains(' ') {
            parts = split_repl_args(&parts[0]).unwrap();
            parts.retain(|s| s != "--json");
        }
    }
    let Some(first) = parts.first() else { return };
    let depth = match first.as_str() {
        "strat" if parts.get(1).is_some_and(|s| s == "bt") => 3,
        "query" | "risk" | "strat" | "twap" | "data" => 2,
        _ => 1,
    };
    let route = parts[..depth].join(" ");
    // Let the real parser resolve aliases such as query balances and query recovery.
    if !top && !session.contains_key(&route) && !shell.contains_key(&route) {
        Command::parse_tokens(&parts).unwrap_or_else(|err| panic!("{example}: {err:?}"));
        return;
    }
    let opts = if top && (first == "strat" || shell.contains_key(&route)) {
        shell.get(&route)
    } else {
        session.get(&route).or_else(|| shell.get(&route))
    }
    .unwrap_or_else(|| panic!("unknown command: {example}"));
    for arg in &parts[depth..] {
        if let Some(flag) = flags(arg).next() {
            assert!(opts.contains(flag) || flag == "--json", "{example}: {flag}");
        }
    }
}

#[test]
fn documented_routes_and_flags_match_cli_and_session_grammars() {
    let shell = shell_grammar();
    let session = session_grammar();
    let mut documented = BTreeSet::new();
    for path in guides() {
        let doc = read(&path);
        for flag in flags(&doc) {
            assert!(
                shell
                    .values()
                    .chain(session.values())
                    .any(|opts| opts.contains(flag)),
                "{}: {flag}",
                path.display()
            );
            documented.insert(flag.to_string());
        }
        for snippet in examples(&doc, "sh").chain(doc.lines().flat_map(code)) {
            if snippet.starts_with("velo ")
                || ["query ", "strat ", "risk ", "twap "]
                    .iter()
                    .any(|s| snippet.starts_with(s))
            {
                check_invocation(snippet, &shell, &session);
            }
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

#[test]
fn json_examples_categories_retry_rules_and_exit_codes() {
    for line in examples(CONTRACT, "json") {
        let envelope: CliEnvelope = serde_json::from_str(line).unwrap();
        assert_eq!(envelope.schema_version, CLI_JSON_SCHEMA_VERSION);
        assert_eq!(envelope.ok, envelope.error.is_none());
        if let Some(error) = envelope.error {
            assert_eq!(
                classify_command_error(&error.code),
                (error.category, error.retryable)
            );
        } else {
            assert!(envelope.data.is_some());
        }
    }
    let mut categories = BTreeSet::new();
    let mut exits = Vec::new();
    for row in table_rows(CONTRACT).filter(|l| l.starts_with("| `")) {
        let mut fields = code(row);
        let key = fields.next().unwrap();
        if let Ok(status) = key.parse::<u8>() {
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
        classify_command_error("strategy_control_unavailable"),
        (ErrorCategory::StrategyError, false)
    );
    assert!(CONTRACT.contains("`strategy_control_unavailable`"));
    use response::Failure;
    assert_eq!(
        exits,
        [
            0,
            Failure::new("internal_error", "").status,
            Failure::usage("invalid_input", "").status,
            Failure::new("canceled", "").status
        ]
    );
    assert_eq!(exits, [0, 1, 2, 130]);
    for (args, status, command) in [
        ("--json status", 0, "status"),
        ("--no-autostart query balance --json", 1, "query.balance"),
        ("--json strat logs", 2, "strat.logs"),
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
fn sdk_symbols_are_exports_of_the_documented_module() {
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

#[test]
fn retired_and_unimplemented_invocations_are_absent() {
    for path in skill_files(&root().join(SKILL))
        .into_iter()
        .chain(["README.md", "doc/design/README.md", DESIGN].map(|s| root().join(s)))
    {
        let doc = read(&path);
        let normalized = doc.split_whitespace().collect::<Vec<_>>().join(" ");
        for cmd in [
            "start", "stop", "pause", "resume", "set", "status", "logs", "list", "sdk",
        ] {
            assert!(
                !normalized.contains(&format!("velo strat {cmd}")),
                "{}: {cmd}",
                path.display()
            );
        }
        for retired in [
            "velo bt",
            "velo backtest",
            "--execute",
            "--connect",
            "--workdir",
        ] {
            assert!(
                !normalized.contains(retired),
                "{}: {retired}",
                path.display()
            );
        }
        let current = if path.ends_with(DESIGN) {
            let (current, future) = doc.split_once("## 未来演进预留").unwrap();
            assert!(future.trim().starts_with("本阶段不实施") && !future.contains("\n## "));
            current
        } else {
            &doc
        };
        let current = current.split_whitespace().collect::<Vec<_>>().join(" ");
        for item in [
            "velo mcp",
            "VELO_CLI_EXECUTION_POLICY",
            "VELO_CALLER_TAG",
            "Request.caller",
            "AuditRecord.caller",
        ] {
            assert!(!current.contains(item), "{}: {item}", path.display());
        }
    }
}
