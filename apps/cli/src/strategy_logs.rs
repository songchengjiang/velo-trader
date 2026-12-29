//! A short IPC request per page. Offline reads never open an IPC endpoint.
use crate::{
    SessionInput, command_timeout,
    daemon::SessionClient,
    strategy_watch::{Interrupt, quit_from_line_input},
    terminal_command_error,
};
use std::{
    io::{self, Write},
    time::Duration,
};
use velo_command::{
    command::{Command, StratCmd},
    protocol::{Environment, ExchangeResult, Reply, Request},
    strategy::StrategyState,
    strategy_log::StrategyLogPage,
};
use velo_storage::strategy_log::{directory, offline as read};

pub fn print(out: &mut impl Write, page: &StrategyLogPage, json: bool) -> io::Result<()> {
    for r in &page.entries {
        if json {
            serde_json::to_writer(&mut *out, r)?;
            writeln!(out)?;
        } else {
            let line = &r.line;
            let prefix = if page.run_id.is_none() {
                format!("[{}|{}] ", r.strategy, r.run_id)
            } else {
                String::new()
            };
            write!(
                out,
                "{prefix}{} {:?} {:?} {}{}",
                r.ts_ms,
                r.source,
                line.level,
                line.hook
                    .as_ref()
                    .map_or_else(String::new, |h| format!("{h} ")),
                line.msg.replace(char::is_control, " ")
            )?;
            if !line.fields.is_empty() {
                write!(out, " {}", serde_json::to_string(&line.fields)?)?;
            }
            writeln!(out)?;
        }
    }
    out.flush()
}

pub fn offline(env: Environment, args: &[String], json_output: bool) -> io::Result<()> {
    let mut command = Command::parse_tokens(args)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))?;
    let mut scoped = crate::strat::resolve(&mut command)?;
    let Command::Strat { mut cmd } = command else {
        unreachable!()
    };
    let StratCmd::Logs { json, .. } = cmd else {
        unreachable!()
    };
    let dir = directory(env)?;
    loop {
        let page = read(&dir, &cmd, scoped)?;
        scoped = false;
        print(&mut io::stdout().lock(), &page, json || json_output)?;
        if !page.has_more {
            return Ok(());
        }
        advance(&mut cmd, &page);
    }
}

fn advance(cmd: &mut StratCmd, page: &StrategyLogPage) {
    if let StratCmd::Logs {
        target, after_seq, ..
    } = cmd
    {
        if let Some(id) = &page.run_id {
            target.clone_from(id)
        }
        *after_seq = Some(page.next_seq);
    }
}

pub async fn run(
    env: Environment,
    command: Command,
    mut scoped: bool,
    json_output: bool,
    interrupt: &mut Interrupt,
    input: Option<&mut SessionInput>,
) -> io::Result<()> {
    let timeout = command_timeout(env, &command);
    let Command::Strat { mut cmd } = command else {
        unreachable!()
    };
    let StratCmd::Logs {
        follow,
        offline,
        json,
        ..
    } = cmd
    else {
        unreachable!()
    };
    let poll = async {
        loop {
            let page = if !offline {
                // Release the connection permit before printing or sleeping.
                let mut client = SessionClient::for_environment(env)?;
                let req = Request {
                    command: Command::Strat { cmd: cmd.clone() },
                    instrument: None,
                    project_scoped: scoped,
                };
                match client
                    .send_command(&req, timeout, true)
                    .await
                    .map_err(|e| {
                        io::Error::other(format!(
                            "velod unavailable: {e}; try velo strat logs --offline"
                        ))
                    })? {
                    Reply::CommandResult { result, .. } => match result.exchange {
                        Some(ExchangeResult::StrategyLogs(page)) => page,
                        _ => return Err(io::Error::other("velod did not return strategy logs")),
                    },
                    Reply::CommandError { error } => {
                        return Err(terminal_command_error(env, error));
                    }
                    _ => return Err(io::Error::other("unexpected velod reply")),
                }
            } else {
                let query = cmd.clone();
                tokio::task::spawn_blocking(move || read(&directory(env)?, &query, scoped))
                    .await??
            };
            print(&mut io::stdout().lock(), &page, json || json_output)?;
            advance(&mut cmd, &page);
            scoped = false;
            if page.has_more {
                continue;
            }
            if !follow
                || matches!(
                    page.run_state,
                    Some(StrategyState::Stopped | StrategyState::Faulted)
                )
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(if page.entries.is_empty() {
                500
            } else {
                200
            }))
            .await;
        }
    };
    tokio::select! {
        biased;
        _=interrupt.recv()=>Ok(()),
        r=quit_from_line_input(input), if follow=>r,
        r=poll=>r,
    }
}
