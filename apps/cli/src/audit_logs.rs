// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Read exclusively through the same authenticated session as trading commands.
use crate::{
    command_timeout,
    daemon::SessionClient,
    response::{CliResult, Failure, Output},
};
use std::io::{self, Write};
use velo_command::{
    audit_log::AuditLogPage,
    command::{AuditCmd, Command},
    protocol::{Environment, ExchangeResult, Reply, Request},
};

pub fn print(out: &mut impl Write, page: &AuditLogPage) -> io::Result<()> {
    for row in &page.entries {
        writeln!(
            out,
            "{} {} {} {}",
            row.seq,
            row.ts_ms,
            row.event,
            serde_json::to_string(&row.fields)?
        )?;
    }
    out.flush()
}

pub async fn run(
    client: &mut SessionClient,
    env: Environment,
    mut cmd: AuditCmd,
    out: &Output,
) -> CliResult {
    let AuditCmd::Logs { tail, .. } = cmd;
    let mut remaining = tail as usize;
    let mut entries = Vec::new();
    let mut malformed = 0;
    loop {
        let AuditCmd::Logs {
            limit, after_seq, ..
        } = &mut cmd;
        *limit = remaining.clamp(1, 256) as u32;
        let previous = *after_seq;
        let req = Request {
            command: Command::Audit { cmd: cmd.clone() },
            instrument: None,
            project_scoped: false,
        };
        let mut page = match client
            .send_command(&req, command_timeout(env, &req.command), true)
            .await
            .map_err(Failure::ipc)?
        {
            Reply::CommandResult { result, .. } => match result.exchange {
                Some(ExchangeResult::AuditLogs(p)) => p,
                _ => return Err(Failure::new("ipc_error", "Expected audit logs")),
            },
            Reply::CommandError { error } => return Err(error.into()),
            _ => return Err(Failure::new("ipc_error", "Unexpected audit reply")),
        };
        if page.entries.len() > remaining {
            page.entries.truncate(remaining);
            page.next_seq = page
                .entries
                .last()
                .map(|e| e.seq)
                .or(previous)
                .unwrap_or_default();
            page.has_more = true;
        }
        malformed += page.malformed_lines;
        remaining -= page.entries.len();
        if out.json {
            entries.append(&mut page.entries)
        } else {
            print(&mut io::stdout().lock(), &page)?
        }
        if !page.has_more || remaining == 0 {
            if out.json {
                page.entries = entries;
                page.malformed_lines = malformed;
                page.truncated = page.has_more || page.dropped_total > 0;
                out.success(serde_json::json!(page))?;
            }
            return Ok(());
        }
        if page.next_seq <= previous.unwrap_or_default() {
            return Err(Failure::new("ipc_error", "Audit cursor did not advance"));
        }
        let AuditCmd::Logs { after_seq, .. } = &mut cmd;
        *after_seq = Some(page.next_seq);
    }
}
