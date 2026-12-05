mod output;

use std::{
    error::Error,
    io::{self, BufRead, IsTerminal, Write},
    process::ExitCode,
    time::Duration,
};

use clap::Parser;
use tokio::time::timeout;
use velo_command::{
    dsl::{COMMAND_HELP, COMMAND_HELP_NOTES, CommandHelp, compile, help_for_expression},
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{Environment, Reply, Request},
};

const PAPER_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const TESTNET_COMMAND_TIMEOUT: Duration = Duration::from_secs(15);
const INCOMPLETE_INPUT: &str = "incomplete_input";

#[derive(Parser)]
#[command(
    name = "velo",
    version,
    about = "Enter commands for the local velod service",
    after_help = "Type help at the velo> prompt or run velo help to list DSL commands."
)]
struct Options {
    /// Select the environment used by velod.
    #[arg(long, default_value_t)]
    environment: Environment,

    /// Send one command. Omit it to enter commands interactively.
    #[arg(trailing_var_arg = true, value_name = "COMMAND")]
    command: Vec<String>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Options::parse()).await {
        Ok(status) => status,
        Err(error) => {
            eprintln!("velo: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(options: Options) -> Result<ExitCode, Box<dyn Error>> {
    if options.command.is_empty() {
        Ok(run_session(options.environment).await?)
    } else {
        execute(options.environment, &options.command.join(" ")).await?;
        Ok(ExitCode::SUCCESS)
    }
}

async fn run_session(environment: Environment) -> io::Result<ExitCode> {
    let stdin = io::stdin();
    let interactive = stdin.is_terminal();
    let show_prompt = interactive && io::stdout().is_terminal();
    let mut input = stdin.lock();
    let mut line = String::new();
    let mut failed = false;
    loop {
        if show_prompt {
            let mut stdout = io::stdout().lock();
            write!(stdout, "velo> ")?;
            stdout.flush()?;
        }
        line.clear();
        if input.read_line(&mut line)? == 0 {
            break;
        }
        match line.trim() {
            "" => continue,
            "exit" | "quit" => break,
            expression => {
                if let Err(error) = execute(environment, expression).await {
                    eprintln!("velo: {error}");
                    failed = true;
                }
            }
        }
    }
    Ok(if failed && !interactive {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

async fn execute(environment: Environment, expression: &str) -> Result<(), Box<dyn Error>> {
    let mut words = expression.split_whitespace();
    if words.next() == Some("help") {
        let topic = words.next();
        if words.next().is_some() {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "Usage: help [command]").into(),
            );
        }
        return Ok(show_help(topic)?);
    }
    let command_timeout = match environment {
        Environment::Paper => PAPER_COMMAND_TIMEOUT,
        Environment::Testnet => TESTNET_COMMAND_TIMEOUT,
    };
    let reply = match send_command(environment, expression, command_timeout).await {
        Ok(reply) => reply,
        Err(transport_error) => {
            if help_for_expression(expression).is_some()
                && let Err(error) = compile(expression)
                && error.code == INCOMPLETE_INPUT
            {
                Reply::CommandError {
                    error: error.into(),
                }
            } else {
                return Err(transport_error);
            }
        }
    };
    let (simulated, result) = match reply {
        Reply::CommandResult { simulated, result } => (simulated, result),
        Reply::CommandError { error } => {
            if error.code == INCOMPLETE_INPUT
                && let Some(item) = help_for_expression(expression)
            {
                let mut stdout = io::stdout().lock();
                write_command_help(&mut stdout, item)?;
                stdout.flush()?;
            }
            return Err(error.into());
        }
    };
    let status = match (simulated, environment) {
        (true, _) => "ok (simulated)",
        (false, Environment::Testnet) => "ok (testnet)",
        (false, Environment::Paper) => "ok",
    };
    let command = expression.replace(['\r', '\n'], " ");
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "velo: {status} | {command}")?;
    output::write_result(&mut stdout, &result)?;
    stdout.flush()?;
    Ok(())
}

fn show_help(topic: Option<&str>) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    match topic {
        None => {
            writeln!(stdout, "DSL commands")?;
            for item in COMMAND_HELP {
                writeln!(stdout, "  {}", item.syntax)?;
                if let Some(example) = item.examples.first() {
                    writeln!(stdout, "    Example  {example}")?;
                }
            }
            writeln!(stdout, "\nSession commands")?;
            writeln!(stdout, "  help [command]  Show usage and examples")?;
            writeln!(stdout, "  exit or quit    Close the CLI")?;
            writeln!(stdout, "\nSyntax notes")?;
            for note in COMMAND_HELP_NOTES {
                writeln!(stdout, "  {note}")?;
            }
        }
        Some("help") => writeln!(stdout, "help [command]  Show usage and examples")?,
        Some("exit" | "quit") => writeln!(stdout, "exit or quit  Close the CLI")?,
        Some(name) => {
            let item = COMMAND_HELP
                .iter()
                .find(|item| item.name == name)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("Unknown command {name:?}. Type help to list commands"),
                    )
                })?;
            write_command_help(&mut stdout, item)?;
        }
    }
    stdout.flush()
}

fn write_command_help(stdout: &mut impl Write, item: &CommandHelp) -> io::Result<()> {
    writeln!(stdout, "{}", item.description)?;
    writeln!(stdout, "  {}", item.syntax)?;
    writeln!(stdout, "Examples")?;
    for example in item.examples {
        writeln!(stdout, "  {example}")?;
    }
    Ok(())
}

async fn send_command(
    environment: Environment,
    expression: &str,
    command_timeout: Duration,
) -> Result<Reply, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(environment)?;
    let request = Request {
        expression: expression.to_owned(),
    };

    timeout(command_timeout, async {
        let mut stream = connect(&endpoint).await.map_err(|error| {
            io::Error::new(error.kind(), format!("could not connect to velod: {error}"))
        })?;
        write_frame(&mut stream, &request).await?;
        read_frame(&mut stream).await?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the connection without a reply",
            )
            .into()
        })
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "velod did not reply within {} seconds",
                command_timeout.as_secs()
            ),
        )
    })?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_and_explicit_routes_and_forwards_dsl() {
        let defaults = Options::try_parse_from(["velo"]).unwrap();
        assert_eq!(defaults.environment, Environment::Paper);
        assert!(defaults.command.is_empty());

        let one_shot = Options::try_parse_from(["velo", "limit buy 500$ at 50000"]).unwrap();
        assert_eq!(one_shot.command.join(" "), "limit buy 500$ at 50000");

        let options =
            Options::try_parse_from(["velo", "--environment", "testnet", "nuke", "--all"]).unwrap();
        assert_eq!(options.environment, Environment::Testnet);
        assert_eq!(options.command.join(" "), "nuke --all");
        assert!(Options::try_parse_from(["velo", "--environment", "unknown", "query"]).is_err());
        assert!(Options::try_parse_from(["velo", "--data-dir", "velo data"]).is_err());
    }
}
