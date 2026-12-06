mod output;

use std::{
    error::Error,
    io::{self, BufRead, IsTerminal, Write},
    process::ExitCode,
    time::Duration,
};

use clap::Parser;
use nautilus_model::enums::OrderStatus;
use tokio::time::timeout;
use velo_command::{
    dsl::{Action, COMMAND_HELP, COMMAND_HELP_NOTES, CommandHelp, compile, help_for_expression},
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{
        AttachedProtectionState, Environment, ExchangeResult, Reply, Request, ScaleOrderOutcome,
    },
};

const PAPER_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const TESTNET_COMMAND_TIMEOUT: Duration = Duration::from_secs(20);
const TESTNET_PROTECTION_TIMEOUT: Duration = Duration::from_secs(32);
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

    /// Select an instrument for this session or command.
    #[arg(long, value_name = "SYMBOL")]
    instrument: Option<String>,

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
    let mut instrument = options.instrument;
    if options.command.is_empty() {
        if let Some(requested) = instrument.as_deref() {
            let expression = "query instrument";
            let reply = send_command(
                options.environment,
                expression,
                Some(requested),
                command_timeout(options.environment, expression),
            )
            .await?;
            let result = match reply {
                Reply::CommandResult { result, .. } => result,
                Reply::CommandError { error } => return Err(error.into()),
            };
            instrument = Some(confirmed_instrument(result.exchange.as_ref())?.to_owned());
        }
        Ok(run_session(options.environment, instrument).await?)
    } else {
        execute(
            options.environment,
            &mut instrument,
            &options.command.join(" "),
        )
        .await?;
        Ok(ExitCode::SUCCESS)
    }
}

async fn run_session(
    environment: Environment,
    mut instrument: Option<String>,
) -> io::Result<ExitCode> {
    let stdin = io::stdin();
    let interactive = stdin.is_terminal();
    let show_prompt = interactive && io::stdout().is_terminal();
    let mut input = stdin.lock();
    let mut line = String::new();
    let mut failed = false;
    loop {
        if show_prompt {
            let mut stdout = io::stdout().lock();
            if let Some(symbol) = &instrument {
                write!(stdout, "velo[{symbol}]> ")?;
            } else {
                write!(stdout, "velo> ")?;
            }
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
                if let Err(error) = execute(environment, &mut instrument, expression).await {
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

async fn execute(
    environment: Environment,
    instrument: &mut Option<String>,
    expression: &str,
) -> Result<(), Box<dyn Error>> {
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
    let reply = match send_command(
        environment,
        expression,
        instrument.as_deref(),
        command_timeout(environment, expression),
    )
    .await
    {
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
    let next_instrument = if matches!(&result.command.action, Action::Use { .. }) {
        Some(confirmed_instrument(result.exchange.as_ref())?)
    } else {
        None
    };
    let incomplete = incomplete_exchange(result.exchange.as_ref());
    let status = match (incomplete, simulated, environment) {
        (Some(_), _, Environment::Testnet) => "incomplete (testnet)",
        (Some(_), _, Environment::Paper) => "incomplete",
        (None, true, _) => "ok (simulated)",
        (None, false, Environment::Testnet) => "ok (testnet)",
        (None, false, Environment::Paper) => "ok",
    };
    let command = expression.replace(['\r', '\n'], " ");
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "velo: {status} | {command}")?;
    output::write_result(&mut stdout, &result)?;
    stdout.flush()?;
    if let Some(message) = incomplete {
        return Err(io::Error::other(message).into());
    }
    if let Some(symbol) = next_instrument {
        *instrument = Some(symbol.to_owned());
    }
    Ok(())
}

fn confirmed_instrument(exchange: Option<&ExchangeResult>) -> io::Result<&str> {
    match exchange {
        Some(ExchangeResult::Instrument(info))
            if !info.symbol.is_empty()
                && !info
                    .symbol
                    .chars()
                    .any(|ch| ch.is_control() || ch.is_whitespace()) =>
        {
            Ok(&info.symbol)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "velod did not confirm an instrument",
        )),
    }
}

fn command_timeout(environment: Environment, expression: &str) -> Duration {
    let mut words = expression.split_whitespace();
    match (environment, words.next()) {
        (Environment::Paper, _) => PAPER_COMMAND_TIMEOUT,
        (Environment::Testnet, Some("protect")) => TESTNET_PROTECTION_TIMEOUT,
        (Environment::Testnet, Some("buy" | "sell" | "market" | "limit"))
            if words.any(|word| {
                matches!(word, "sl" | "tp") || word.starts_with("sl(") || word.starts_with("tp(")
            }) =>
        {
            TESTNET_PROTECTION_TIMEOUT
        }
        (Environment::Testnet, _) => TESTNET_COMMAND_TIMEOUT,
    }
}

fn incomplete_exchange(exchange: Option<&ExchangeResult>) -> Option<&'static str> {
    match exchange {
        Some(ExchangeResult::Scale(result))
            if result
                .orders
                .iter()
                .any(|order| matches!(order.outcome, ScaleOrderOutcome::Unknown(_))) =>
        {
            Some(
                "Some scale orders are unconfirmed. Run 'query order <CLOID>' for each unknown order.",
            )
        }
        Some(ExchangeResult::Scale(result))
            if result
                .orders
                .iter()
                .any(|order| matches!(order.outcome, ScaleOrderOutcome::Rejected(_))) =>
        {
            Some("Some scale orders were rejected")
        }
        Some(ExchangeResult::CancelBatch(batch))
            if batch.rejected > 0 || batch.unknown > 0 || batch.not_sent > 0 =>
        {
            Some("Some cancellations did not complete")
        }
        Some(ExchangeResult::Protection(legs))
            if legs.len() != 2
                || legs.iter().any(|leg| {
                    leg.error.is_some()
                        || leg.order.as_ref().is_none_or(|order| {
                            matches!(
                                order.order_status,
                                OrderStatus::Denied | OrderStatus::Rejected
                            )
                        })
                }) =>
        {
            Some("Some protection orders did not complete")
        }
        Some(ExchangeResult::ProtectedEntry(result))
            if result.entry_error.is_some()
                || result.entry.as_ref().is_none_or(|order| {
                    matches!(
                        order.order_status,
                        OrderStatus::Denied | OrderStatus::Rejected
                    )
                })
                || result.legs.iter().any(|leg| {
                    matches!(
                        leg.state,
                        AttachedProtectionState::Rejected | AttachedProtectionState::Unknown
                    )
                }) =>
        {
            Some("The entry or its protection could not be confirmed")
        }
        _ => None,
    }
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
    instrument: Option<&str>,
    command_timeout: Duration,
) -> Result<Reply, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(environment)?;
    let request = Request {
        expression: expression.to_owned(),
        instrument: instrument.map(str::to_owned),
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
        assert!(defaults.instrument.is_none());
        assert!(defaults.command.is_empty());

        let one_shot = Options::try_parse_from(["velo", "limit buy 500$ at 50000"]).unwrap();
        assert_eq!(one_shot.command.join(" "), "limit buy 500$ at 50000");

        let options =
            Options::try_parse_from(["velo", "--environment", "testnet", "nuke", "--all"]).unwrap();
        assert_eq!(options.environment, Environment::Testnet);
        assert_eq!(options.command.join(" "), "nuke --all");
        let scoped =
            Options::try_parse_from(["velo", "--instrument", "ETH", "query", "quote"]).unwrap();
        assert_eq!(scoped.instrument.as_deref(), Some("ETH"));
        assert_eq!(scoped.command.join(" "), "query quote");
        assert!(Options::try_parse_from(["velo", "--environment", "unknown", "query"]).is_err());
        assert!(Options::try_parse_from(["velo", "--data-dir", "velo data"]).is_err());
    }

    #[test]
    fn confirmed_selection_requires_a_usable_venue_symbol() {
        use nautilus_model::{
            identifiers::InstrumentId,
            types::{Price, Quantity},
        };
        use velo_command::protocol::{InstrumentInfo, MarketProduct};

        let info = InstrumentInfo {
            symbol: "ETH".into(),
            instrument: InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
            product: MarketProduct::Perpetual,
            price_increment: Price::from("0.1"),
            size_increment: Quantity::from("0.001"),
        };
        let invalid = ExchangeResult::Instrument(InstrumentInfo {
            symbol: "ETH\n".into(),
            ..info.clone()
        });
        assert_eq!(
            confirmed_instrument(Some(&ExchangeResult::Instrument(info))).unwrap(),
            "ETH"
        );
        assert!(confirmed_instrument(Some(&invalid)).is_err());
        assert!(confirmed_instrument(None).is_err());
    }

    #[test]
    fn only_testnet_protection_commands_get_the_longer_timeout() {
        assert_eq!(
            command_timeout(Environment::Testnet, "buy 500$ tp 4%"),
            TESTNET_PROTECTION_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Testnet, "limit buy 500$ at 50000 sl 2%"),
            TESTNET_PROTECTION_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Testnet, "buy 500$ sl 49000"),
            TESTNET_PROTECTION_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Testnet, "limit buy 500$ at 50000 tp 53000"),
            TESTNET_PROTECTION_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Testnet, "sell 0.010"),
            TESTNET_COMMAND_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Testnet, "protect sl 5% tp 10%"),
            TESTNET_PROTECTION_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Testnet, "protect stop 49000 take 53000"),
            TESTNET_PROTECTION_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Paper, "protect sl 5% tp 10%"),
            PAPER_COMMAND_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Paper, "buy 500$ sl 49000"),
            PAPER_COMMAND_TIMEOUT
        );
    }
}
