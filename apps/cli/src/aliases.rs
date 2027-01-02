use std::{
    collections::BTreeMap,
    env,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

use tempfile::NamedTempFile;
use velo_command::command::Command;

type Aliases = BTreeMap<String, String>;

const BACKTEST_SHORTHAND: &str = "bt";
const RESERVED_NAMES: &[&str] = &[
    "alias",
    "auth",
    "profile",
    "data",
    "unalias",
    "help",
    "exit",
    "quit",
    "list",
    "indicator",
    "start",
    "stop",
    "status",
    "backtest",
    "use",
    "limit",
    "market",
    "twap",
    "buy",
    "sell",
    "cancel",
    "cancel-all",
    "amend",
    "close",
    "leverage",
    "query",
    "strat",
    "audit",
    "risk",
    "halt",
    "resume",
    "nuke",
];

pub fn execute_local(expression: &str, out: &crate::response::Output) -> io::Result<bool> {
    let (verb, args) = split_head(expression);
    if !matches!(verb, "alias" | "unalias") {
        return Ok(false);
    }
    let store = AliasStore::user()?;
    if out.json {
        out.success(store.execute(verb, args, &mut io::sink())?)?;
    } else {
        store.execute(verb, args, &mut io::stdout().lock())?;
    }
    Ok(true)
}

pub fn expand(expression: &str) -> io::Result<Option<String>> {
    let (name, args) = split_head(expression);
    if !valid_name(name) || reserved_name(name) || name.eq_ignore_ascii_case(BACKTEST_SHORTHAND) {
        return Ok(None);
    }
    AliasStore::user()?.expand(name, args)
}

struct AliasStore {
    path: PathBuf,
}

impl AliasStore {
    fn user() -> io::Result<Self> {
        if let Some(path) = env::var_os("VELO_ALIASES_FILE").filter(|path| !path.is_empty()) {
            return Ok(Self { path: path.into() });
        }
        Ok(Self {
            path: config_directory()?.join("aliases.json"),
        })
    }

    fn execute(
        &self,
        verb: &str,
        args: &str,
        output: &mut impl Write,
    ) -> io::Result<serde_json::Value> {
        let (name, rest) = split_head(args);
        let result = match verb {
            "alias"
                if name.is_empty() || (name.eq_ignore_ascii_case("list") && rest.is_empty()) =>
            {
                let aliases = self.read()?;
                if aliases.is_empty() {
                    writeln!(output, "No aliases configured.")?;
                }
                for (name, command) in &aliases {
                    writeln!(output, "{name} = {command}")?;
                }
                serde_json::json!({"aliases": aliases})
            }
            "alias" => {
                if rest.is_empty() {
                    return Err(invalid("Usage: alias <name> <command>"));
                }
                let name = checked_name(name)?;
                if name == BACKTEST_SHORTHAND {
                    return Err(invalid(format!("Alias name '{name}' is reserved")));
                }
                let command = unquote(rest);
                validate_command(command)?;
                self.update(|aliases| {
                    aliases.insert(name.clone(), command.to_owned());
                    Ok(())
                })?;
                writeln!(output, "velo: ok | alias {name} = {command}")?;
                serde_json::json!({"name":name,"command":command})
            }
            _ => {
                if name.is_empty() || !rest.is_empty() {
                    return Err(invalid("Usage: unalias <name>"));
                }
                let name = checked_name(name)?;
                self.update(|aliases| {
                    aliases
                        .remove(&name)
                        .map(|_| ())
                        .ok_or_else(|| invalid(format!("Unknown alias '{name}'")))
                })?;
                writeln!(output, "velo: ok | unalias {name}")?;
                serde_json::json!({"name": name})
            }
        };
        output.flush()?;
        Ok(result)
    }

    fn expand(&self, name: &str, args: &str) -> io::Result<Option<String>> {
        let Some(command) = self.read()?.remove(&name.to_ascii_lowercase()) else {
            return Ok(None);
        };
        if !args.is_empty() {
            return Err(invalid(format!("Enter alias '{name}' without arguments")));
        }
        Ok(Some(command))
    }

    fn read(&self) -> io::Result<Aliases> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Aliases::new()),
            Err(error) => return Err(path_error("read", &self.path, error)),
        };
        let aliases: Aliases = serde_json::from_slice(&bytes)
            .map_err(|error| path_error("parse", &self.path, error.into()))?;
        for (name, command) in &aliases {
            let valid = checked_name(name).is_ok_and(|normalized| normalized == *name);
            if !valid || validate_command(command).is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Invalid alias entry in {}", self.path.display()),
                ));
            }
        }
        Ok(aliases)
    }

    fn update(&self, edit: impl FnOnce(&mut Aliases) -> io::Result<()>) -> io::Result<()> {
        let directory = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(directory).map_err(|error| path_error("create", directory, error))?;

        let mut lock_path = self.path.as_os_str().to_owned();
        lock_path.push(".lock");
        let lock_path = PathBuf::from(lock_path);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|error| path_error("open", &lock_path, error))?;
        lock.lock()
            .map_err(|error| path_error("lock", &lock_path, error))?;

        let mut aliases = self.read()?;
        edit(&mut aliases)?;
        let mut temporary = NamedTempFile::new_in(directory)
            .map_err(|error| path_error("create a temporary file in", directory, error))?;
        serde_json::to_writer_pretty(temporary.as_file_mut(), &aliases)
            .map_err(|error| path_error("write", &self.path, error.into()))?;
        writeln!(temporary).map_err(|error| path_error("write", &self.path, error))?;
        temporary
            .as_file()
            .sync_all()
            .map_err(|error| path_error("sync", &self.path, error))?;
        temporary
            .persist(&self.path)
            .map_err(|error| path_error("save", &self.path, error.error))?;
        Ok(())
    }
}

#[cfg(windows)]
fn config_directory() -> io::Result<PathBuf> {
    let roaming = env_path("APPDATA")
        .or_else(|| env_path("USERPROFILE").map(|home| home.join("AppData").join("Roaming")));
    Ok(roaming.ok_or_else(missing_config)?.join("Velo"))
}

#[cfg(not(windows))]
fn config_directory() -> io::Result<PathBuf> {
    if let Some(directory) = env_path("XDG_CONFIG_HOME").filter(|path| path.is_absolute()) {
        return Ok(directory.join("velo"));
    }
    let home = env_path("HOME").ok_or_else(missing_config)?;
    #[cfg(target_os = "macos")]
    return Ok(home
        .join("Library")
        .join("Application Support")
        .join("Velo"));
    #[cfg(not(target_os = "macos"))]
    Ok(home.join(".config").join("velo"))
}

fn env_path(name: &str) -> Option<PathBuf> {
    env::var_os(name)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

fn missing_config() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        "Could not find the user configuration directory. Set VELO_ALIASES_FILE to an aliases file path.",
    )
}

fn split_head(input: &str) -> (&str, &str) {
    let input = input.trim();
    input
        .split_once(char::is_whitespace)
        .map_or((input, ""), |(head, rest)| (head, rest.trim_start()))
}

fn unquote(input: &str) -> &str {
    for quote in ['"', '\''] {
        if let Some(quoted) = input
            .strip_prefix(quote)
            .and_then(|rest| rest.strip_suffix(quote))
        {
            return quoted.trim();
        }
    }
    input
}

fn valid_name(name: &str) -> bool {
    let mut chars = name.bytes();
    chars
        .next()
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        && chars.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn reserved_name(name: &str) -> bool {
    RESERVED_NAMES
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

fn checked_name(name: &str) -> io::Result<String> {
    if !valid_name(name) {
        return Err(invalid(
            "Alias names use ASCII letters, digits, underscores or hyphens and cannot start with a hyphen",
        ));
    }
    if reserved_name(name) {
        return Err(invalid(format!("Alias name '{name}' is reserved")));
    }
    Ok(name.to_ascii_lowercase())
}

fn validate_command(command: &str) -> io::Result<()> {
    if command.contains(['\r', '\n', '\0']) {
        return Err(invalid(
            "An alias must contain one command on a single line",
        ));
    }
    Command::parse_repl(command)
        .map(|_| ())
        .map_err(|error| invalid(format!("Invalid alias command: {}", error.message)))
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn path_error(operation: &str, path: &Path, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!(
            "Could not {operation} alias storage at {}: {error}",
            path.display()
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aliases_persist_across_independent_stores() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config").join("aliases.json");
        let writer = AliasStore { path: path.clone() };
        writer
            .execute("alias", r#"Etc20 "buy 20% --symbol etc""#, &mut Vec::new())
            .unwrap();
        let reader = AliasStore { path };
        assert_eq!(
            reader.expand("ETC20", "").unwrap().as_deref(),
            Some("buy 20% --symbol etc")
        );
        assert!(reader.expand("etc20", "--symbol BTC").is_err());

        let mut listed = Vec::new();
        reader.execute("alias", "list", &mut listed).unwrap();
        assert_eq!(
            String::from_utf8(listed).unwrap().trim(),
            "etc20 = buy 20% --symbol etc"
        );
        reader
            .execute("alias", "etc20 buy 25% --symbol etc", &mut Vec::new())
            .unwrap();
        assert_eq!(
            writer.expand("etc20", "").unwrap().as_deref(),
            Some("buy 25% --symbol etc")
        );
        reader.execute("unalias", "ETC20", &mut Vec::new()).unwrap();
        assert_eq!(writer.expand("etc20", "").unwrap(), None);
    }

    #[test]
    fn concurrent_edits_keep_each_cli_update() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("aliases.json");
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for command in ["etc20 buy 20% --symbol etc", "btc10 buy 10% --symbol BTC"] {
                let (barrier, path) = (&barrier, &path);
                scope.spawn(move || {
                    let store = AliasStore { path: path.clone() };
                    barrier.wait();
                    store.execute("alias", command, &mut Vec::new()).unwrap();
                });
            }
        });
        let aliases = AliasStore { path }.read().unwrap();
        assert_eq!(aliases.len(), 2);
        assert_eq!(aliases["etc20"], "buy 20% --symbol etc");
        assert_eq!(aliases["btc10"], "buy 10% --symbol BTC");
    }

    #[test]
    fn invalid_definitions_and_corrupt_files_are_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("aliases.json");
        let store = AliasStore { path: path.clone() };
        for definition in [
            "buy buy 20% --symbol etc",
            "twap query orders",
            "quick buy",
            "quick another-alias",
        ] {
            assert!(store.execute("alias", definition, &mut Vec::new()).is_err());
        }
        assert!(!path.exists());
        let bad_json = r#"{"quick":"buy"}"#;
        fs::write(&path, bad_json).unwrap();
        assert!(store.expand("quick", "").is_err());
        assert!(
            store
                .execute("alias", "safe buy 20% --symbol etc", &mut Vec::new())
                .is_err()
        );
        assert_eq!(fs::read_to_string(path).unwrap(), bad_json);

        assert_eq!(expand("buy 20% --symbol etc").unwrap(), None);
        assert_eq!(expand("use --clear").unwrap(), None);
    }
}
