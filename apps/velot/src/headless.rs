// SPDX-License-Identifier: LGPL-3.0-or-later
use std::{
    io::{self, BufWriter, Read, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use velo_backtest::{JobDiagnostics, WorkerBudget};
use velo_command::{
    job_exports::{JobOutput, Terminal},
    jobs::StreamKind,
};

pub fn run(mode: &str, mut args: Vec<String>, memory: Option<usize>) -> io::Result<u8> {
    let help = args
        .iter()
        .take_while(|s| *s != "--")
        .any(|s| matches!(s.as_str(), "--help" | "-h"));
    if help {
        args = vec!["--help".into()];
    }
    args.insert(0, mode.to_owned());
    let mut output = match JobOutput::parse(&args) {
        Ok(output) => output,
        Err(error) => {
            eprintln!("velot: {error}");
            return Ok(2);
        }
    };
    let stop = Arc::new(AtomicBool::new(false));
    let cancel = stop.clone();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let cwd = std::env::current_dir()?;
    let mut report = BufWriter::new(output.local_writer(StreamKind::Report)?);
    let mut trades = BufWriter::new(output.local_writer(StreamKind::Trades)?);
    let (result, mut diagnostics) = runtime.block_on(async {
        let mut worker = tokio::task::spawn_blocking(move || {
            let workers = WorkerBudget::for_host_with_memory_limit_mib(1, memory);
            let mut diagnostics = JobDiagnostics::default();
            let result = velo_backtest::execute(
                args,
                &cwd,
                stop,
                &mut report,
                &mut trades,
                &workers,
                &mut diagnostics,
            );
            report.flush()?;
            trades.flush()?;
            Ok::<_, io::Error>((result, diagnostics))
        });
        tokio::select! {
            biased;
            signal = crate::service::shutdown_signal() => {
                cancel.store(true, Ordering::Release);
                // Wait for engine shutdown and release the staging file handles.
                let _ = worker.await;
                signal?;
                Ok((Ok(130), JobDiagnostics::default()))
            }
            done = &mut worker => done.map_err(io::Error::other)?,
        }
    })?;
    let code = match result {
        Ok(130) => return Ok(130),
        Ok(code) => code,
        Err(error) => {
            eprintln!("velot: {error}");
            return Ok(error.exit_code());
        }
    };
    if let Some(logs) = diagnostics.logs {
        diagnostics.exports.push((StreamKind::Logs, logs));
    }
    match output.finish_local(code, diagnostics.error, diagnostics.exports)? {
        Terminal::Report {
            mut file,
            code,
            error,
            ..
        } => {
            let mut stdout = io::stdout().lock();
            if help {
                let mut usage = String::new();
                file.read_to_string(&mut usage)?;
                stdout.write_all(usage.replace("velo strat bt", "velot").as_bytes())?;
            } else {
                io::copy(&mut file, &mut stdout)?;
            }
            stdout.flush()?;
            if let Some(error) = error {
                eprintln!("velot: {error}");
            }
            Ok(code)
        }
        Terminal::Failed { code, message, .. } => {
            eprintln!("velot: {message}");
            Ok(code)
        }
        Terminal::Canceled(_) => Ok(130),
    }
}
