//! Online pages share the current session and its pinned target. Offline reads never open an IPC endpoint.
use crate::{
    SessionInput, command_timeout,
    daemon::SessionClient,
    response::{CliResult, Failure, Output},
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
use velo_storage::strategy_log::{directory, offline as read, page};

pub fn print(out: &mut impl Write, page: &StrategyLogPage) -> io::Result<()> {
    for r in &page.entries {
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
    out.flush()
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

async fn fetch(
    client: Option<&mut SessionClient>,
    env: Environment,
    cmd: &StratCmd,
    scoped: bool,
    json: bool,
) -> CliResult<StrategyLogPage> {
    if matches!(cmd, StratCmd::Logs { offline: true, .. }) {
        let query = cmd.clone();
        return tokio::task::spawn_blocking(move || {
            let dir = directory(env)?;
            if json
                && matches!(&query, StratCmd::Logs { target, .. } if target == "*")
                && !dir.try_exists()?
            {
                return page(&query, Vec::new());
            }
            read(&dir, &query, scoped)
        })
        .await
        .map_err(|e| Failure::new("internal_error", e))?
        .map_err(Failure::strategy);
    }
    let client = client.expect("online log session");
    let req = Request {
        command: Command::Strat { cmd: cmd.clone() },
        instrument: None,
        project_scoped: scoped,
    };
    match client
        .send_command(&req, command_timeout(env, &req.command), true)
        .await
        .map_err(|e| {
            if json || client.is_remote() {
                Failure::ipc(e)
            } else {
                Failure::new(
                    "ipc_error",
                    format!("velod unavailable: {e}; try strat logs --offline in this session"),
                )
            }
        })? {
        Reply::CommandResult { result, .. } => match result.exchange {
            Some(ExchangeResult::StrategyLogs(page)) => Ok(page),
            _ => Err(Failure::new(
                "ipc_error",
                "velod did not return strategy logs",
            )),
        },
        Reply::CommandError { error } if json => Err(error.into()),
        Reply::CommandError { error } => Err(terminal_command_error(env, error).into()),
        _ => Err(Failure::new("ipc_error", "unexpected velod reply")),
    }
}

async fn aggregate(
    mut client: Option<&mut SessionClient>,
    env: Environment,
    mut cmd: StratCmd,
    mut scoped: bool,
    out: &Output,
) -> CliResult {
    let mut entries = Vec::new();
    loop {
        let StratCmd::Logs {
            tail,
            limit,
            after_seq,
            ..
        } = &mut cmd
        else {
            unreachable!()
        };
        let remaining = *tail as usize - entries.len();
        // The storage reader applies tail only to the initial query. On continuation,
        // bound the page too so next_seq never acknowledges unseen matches.
        *limit = remaining.clamp(1, 256) as u32;
        let previous = *after_seq;
        let mut page = fetch(client.as_deref_mut(), env, &cmd, scoped, true).await?;
        if page.entries.len() > remaining {
            page.entries.truncate(remaining);
            page.next_seq = page
                .entries
                .last()
                .map(|r| r.seq)
                .or(previous)
                .unwrap_or_default();
            page.has_more = true;
        }
        let complete = !page.has_more || page.entries.len() == remaining;
        entries.append(&mut page.entries);
        if complete {
            out.success(serde_json::json!({
                "run_id": page.run_id, "run_state": page.run_state,
                "entries": entries, "next_seq": page.next_seq,
                "has_more": page.has_more, "truncated": page.has_more || page.dropped_total > 0,
            }))?;
            return Ok(());
        }
        if page.next_seq <= previous.unwrap_or_default() {
            return Err(Failure::new(
                "ipc_error",
                "strategy log cursor did not advance",
            ));
        }
        advance(&mut cmd, &page);
        scoped = false;
    }
}

pub async fn run(
    mut client: Option<&mut SessionClient>,
    env: Environment,
    mut cmd: StratCmd,
    mut scoped: bool,
    out: &Output,
    terminal: Option<(&mut SessionInput, &mut Interrupt)>,
) -> CliResult {
    if out.json {
        return aggregate(client, env, cmd, scoped, out).await;
    }
    let follow = matches!(cmd, StratCmd::Logs { follow: true, .. });
    let poll = async {
        loop {
            let page = fetch(client.as_deref_mut(), env, &cmd, scoped, false).await?;
            print(&mut io::stdout().lock(), &page)?;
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
    let Some((input, interrupt)) = terminal else {
        return poll.await;
    };
    tokio::select! {
        biased;
        _ = interrupt.recv() => Ok(()),
        result = quit_from_line_input(input) => result.map_err(Into::into),
        result = poll => result,
    }
}
