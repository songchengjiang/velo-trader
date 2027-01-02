//! One output boundary for shell invocations and individual session lines.
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    fmt::Display,
    io::{self, Write},
    process::ExitCode,
};
use velo_command::{
    json_envelope::{CLI_JSON_SCHEMA_VERSION, CliEnvelope, CliError},
    protocol::{CommandError, Environment},
};

pub type CliResult<T = ()> = Result<T, Failure>;

pub struct Failure {
    pub status: u8,
    error: Box<CliError>,
    data: Option<Value>,
}

pub fn is_version_mismatch(error: &io::Error) -> bool {
    error
        .get_ref()
        .and_then(|e| e.downcast_ref::<CommandError>())
        .is_some_and(|e| e.code == "daemon_version_mismatch")
}

impl Failure {
    pub fn new(code: &str, message: impl Display) -> Self {
        CommandError::new(code, message.to_string()).into()
    }

    pub fn usage(code: &str, message: impl Display) -> Self {
        Self {
            status: 2,
            ..Self::new(code, message)
        }
    }

    pub fn partial(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    pub fn daemon(err: io::Error) -> Self {
        if err
            .get_ref()
            .is_some_and(|inner| inner.is::<CommandError>())
        {
            return Self::ipc(err);
        }
        Self::new("daemon_unavailable", err)
    }

    pub fn ipc(err: io::Error) -> Self {
        let err = match err.downcast::<CommandError>() {
            Ok(command) => return command.into(),
            Err(err) => err,
        };
        let code = match err.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => "daemon_not_running",
            io::ErrorKind::TimedOut => "ipc_timeout",
            _ => "ipc_error",
        };
        Self::new(code, err)
    }

    pub fn strategy(err: io::Error) -> Self {
        if err
            .get_ref()
            .is_some_and(|inner| inner.is::<CommandError>())
        {
            return Self::ipc(err);
        }
        let message = err.to_string();
        if message.contains("ERR_BUNDLE_TOO_LARGE")
            || message.contains("exceeds 4194304 bytes")
            || message.contains("exceeds 8388608 bytes")
        {
            return Self::new(
                "bundle_too_large",
                format!("{message}. Deployment limit 4 MiB. Disable sourcemap or reduce modules."),
            );
        }
        if message.contains("bundle_hash_mismatch") {
            return Self::new("bundle_hash_mismatch", message);
        }
        if message.contains("incompatible bundle schema or SDK") {
            return Self::new(
                "parity_version_mismatch",
                format!("{message}. Upgrade and run velo strat build and velo strat deploy."),
            );
        }
        let code = message
            .split(':')
            .next()
            .filter(|s| {
                s.starts_with("ERR_") && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            })
            .unwrap_or("strategy_error");
        Self::new(code, &message)
    }
}

impl From<CommandError> for Failure {
    fn from(source: CommandError) -> Self {
        Self {
            status: if source.code == "canceled" { 130 } else { 1 },
            error: Box::new(source.into()),
            data: None,
        }
    }
}

impl From<io::Error> for Failure {
    fn from(err: io::Error) -> Self {
        match err.kind() {
            io::ErrorKind::InvalidInput => Self::usage("invalid_input", err),
            _ => Self::new("internal_error", err),
        }
    }
}

pub struct Output {
    pub json: bool,
    pub command: String,
    pub environment: Option<Environment>,
    pub warnings: Vec<String>,
}

impl Output {
    pub fn new(json: bool, environment: Option<Environment>) -> Self {
        Self {
            json,
            command: "velo".into(),
            environment,
            warnings: Vec::new(),
        }
    }

    // For local commands and failures before a typed command is available.
    pub fn identify(&mut self, tokens: &[String]) {
        let Some(head) = tokens.first() else { return };
        let count = match head.as_str() {
            "strat" if tokens.get(1).is_some_and(|t| t == "bt") => {
                self.environment = Some(Environment::Backtest);
                match tokens.get(2).map(String::as_str) {
                    Some("run" | "opt") => 3,
                    _ => 2,
                }
            }
            "audit" | "strat" | "data" | "auth" | "profile" | "query" | "risk" | "twap" => 2,
            _ => 1,
        };
        let name = tokens
            .iter()
            .take(count)
            .take_while(|s| !s.starts_with('-'))
            .cloned()
            .collect::<Vec<_>>()
            .join(".");
        if !name.is_empty() {
            self.command = name;
        }
    }

    fn write<T: Serialize>(&self, data: Option<T>, error: Option<CliError>) -> io::Result<()> {
        let envelope = CliEnvelope {
            schema_version: CLI_JSON_SCHEMA_VERSION,
            command: self.command.clone(),
            environment: self.environment,
            ok: error.is_none(),
            data,
            error,
            warnings: self.warnings.clone(),
        };
        // Serialize before touching stdout, so serialization errors cannot split a line.
        let mut bytes = serde_json::to_vec(&envelope)?;
        bytes.push(b'\n');
        let mut stdout = io::stdout().lock();
        stdout.write_all(&bytes)?;
        stdout.flush()
    }

    /// Only the small envelope metadata is serialized here. The validated
    /// report is already JSON and may exceed both the IPC and memory budgets.
    pub fn write_report(
        &self,
        mut writer: impl Write,
        mut report: impl io::Read,
        error: Option<CliError>,
    ) -> io::Result<()> {
        let mut header = serde_json::to_vec(&CliEnvelope::<()> {
            schema_version: CLI_JSON_SCHEMA_VERSION,
            ok: error.is_none(),
            command: self.command.clone(),
            environment: self.environment,
            data: None,
            error: None,
            warnings: Vec::new(),
        })?;
        header.pop(); // Replace the closing brace with the streamed data field.
        header.extend_from_slice(br#","data":"#);
        writer.write_all(&header)?;
        io::copy(&mut report, &mut writer)?;
        if let Some(error) = error {
            writer.write_all(br#","error":"#)?;
            serde_json::to_writer(&mut writer, &error)?;
        }
        if !self.warnings.is_empty() {
            writer.write_all(br#","warnings":"#)?;
            serde_json::to_writer(&mut writer, &self.warnings)?;
        }
        writer.write_all(b"}\n")?;
        writer.flush()
    }

    pub fn success(&self, data: impl Serialize) -> io::Result<()> {
        self.write(Some(data), None)
    }

    pub fn help(&self, text: impl Display) -> io::Result<()> {
        if self.json {
            self.success(json!({"text": text.to_string()}))
        } else {
            writeln!(io::stdout().lock(), "{text}")
        }
    }

    pub fn report(&self, failure: Failure) -> ExitCode {
        if self.json {
            if self.write(failure.data, Some(*failure.error)).is_err() {
                return ExitCode::FAILURE;
            }
        } else {
            eprintln!("velo: {}", failure.error.message);
        }
        ExitCode::from(failure.status)
    }
}
