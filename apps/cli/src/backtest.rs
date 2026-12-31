//! Pure IPC client for the isolated historical service.
mod exports;

use crate::response::{CliResult, Failure, Output};
use exports::{ReportDir, Targets};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::{Instant, interval_at, sleep_until, timeout, timeout_at},
};
use velo_command::{
    ipc::{Endpoint, connect, read_frame, write_frame},
    jobs::*,
    protocol::{CommandError, Environment, IpcRequest},
    strategy_bundle::{BundleRef, prepare_job_with_warnings},
};

pub async fn run(
    mut args: Vec<String>,
    out: &mut Output,
    interrupts: &mut crate::strategy_watch::Interrupt,
) -> CliResult<ExitCode> {
    let end = args.iter().position(|s| s == "--").unwrap_or(args.len());
    let help = args[..end]
        .iter()
        .any(|s| matches!(s.as_str(), "-h" | "--help"));
    if help {
        // Request the real engine grammar without resolving projects or exports.
        args.truncate(1);
        args.push("--help".into());
    } else if out.json {
        args.insert(end, "--json".into());
    }
    let cwd = std::env::current_dir()?;
    let output = JobOutput::parse(&args).map_err(|e| Failure::usage("invalid_input", e))?;
    let bundles = prepare_job_with_warnings(&mut args, &cwd, |warning| {
        if out.json {
            out.warnings.push(warning);
        } else {
            eprintln!("WARN: {warning}");
        }
    })
    .map_err(|e| {
        if !out.json || e.kind() == io::ErrorKind::InvalidInput {
            Failure::usage("invalid_input", e)
        } else {
            Failure::strategy(e)
        }
    })?;
    if out.json {
        for bundle in bundles.iter().filter(|b| b.extended) {
            out.warnings
                .push(format!("strategy {} [extended]", bundle.name));
        }
    }

    // Invocation owns the subscription until the last stdout flush, including
    // the entire drain after the first signal on Windows.
    let stop = async {
        interrupts
            .recv()
            .await
            .ok_or_else(|| io::Error::other("Ctrl-C listener closed"))
    };
    let result = submit(args, bundles, output, stop, out).await;
    match result {
        Err(_) if help => {
            println!(
                "velo strat bt {} [OPTIONS]",
                if out.command.ends_with(".opt") {
                    "opt"
                } else {
                    "run"
                }
            );
            Ok(ExitCode::SUCCESS)
        }
        Err(e) => Err(Failure::ipc(e)),
        Ok(terminal) => terminal.emit(out),
    }
}

#[derive(Debug)]
enum Terminal {
    Canceled(Option<serde_json::Value>),
    Failed {
        code: u8,
        message: String,
        accepted: bool,
    },
    Report {
        file: NamedTempFile,
        bytes: u64,
        code: u8,
        error: Option<String>,
    },
}

fn has_frame_summary(partial: &serde_json::Value) -> bool {
    partial
        .get("summary")
        .and_then(|summary| summary.get("frames"))
        .and_then(serde_json::Value::as_u64)
        .is_some()
}

impl Terminal {
    fn emit(self, out: &Output) -> CliResult<ExitCode> {
        match self {
            Self::Canceled(partial) => {
                if !out.json {
                    if let Some(summary) = partial {
                        println!("{summary}");
                    }
                    return Ok(ExitCode::from(130));
                }
                let mut failure = Failure::new("canceled", "Backtest canceled");
                if let Some(summary) = partial {
                    failure = failure.partial(summary);
                }
                Err(failure)
            }
            Self::Failed {
                code,
                message,
                accepted,
            } => {
                if !out.json {
                    eprintln!("velo: {message}");
                    return Ok(ExitCode::from(code));
                }
                if code == 2 {
                    return Err(Failure::usage("invalid_input", message));
                }
                if !accepted {
                    return Err(Failure::new("daemon_unavailable", message));
                }
                Err(Failure::new("internal_error", message))
            }
            Self::Report {
                mut file,
                bytes,
                code,
                error,
            } => {
                let mut stdout = io::stdout().lock();
                if !out.json {
                    if let Some(message) = error {
                        eprintln!("velo: {message}");
                    }
                    io::copy(&mut file, &mut stdout)?;
                    stdout.flush()?;
                    return Ok(ExitCode::from(code));
                }
                let error = (code != 0).then(|| {
                    let message = error.unwrap_or_else(|| match out.command.as_str() {
                        "strat.bt.opt" => "Optimization or holdout failed".into(),
                        _ => "Backtest strategy failed".into(),
                    });
                    CommandError::new("strategy_error", message).into()
                });
                // Never append a second envelope after a broken stdout write.
                let failed = out
                    .write_report(&mut stdout, file.take(bytes), error)
                    .is_err();
                Ok(ExitCode::from(u8::from(failed || code != 0)))
            }
        }
    }
}

async fn send<W: AsyncWrite + Unpin, T: serde::Serialize>(
    w: &mut W,
    msg: &T,
    deadline: Instant,
) -> io::Result<()> {
    timeout_at(deadline, write_frame(w, msg))
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
        .map_err(crate::daemon::frame_to_io)
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Invalid backtest service response or incomplete output",
    )
}
async fn submit(
    args: Vec<String>,
    bundles: Vec<BundleRef>,
    output: JobOutput,
    stop: impl Future<Output = io::Result<()>>,
    out: &mut Output,
) -> io::Result<Terminal> {
    tokio::pin!(stop);
    let ipc_start = std::env::var_os("VELO_BENCH_IPC").map(|_| Instant::now());
    let info = tokio::select! {
        biased;
        signal = &mut stop => {
            signal?;
            return Ok(Terminal::Canceled(None));
        }
        r = crate::daemon::ensure_daemon_running(Environment::Backtest) => r?,
    };
    if info.environment != Environment::Backtest
        || info.execute_enabled
        || !info.capabilities.iter().any(|c| c == CAPABILITY)
    {
        return Err(io::Error::other(
            "Incompatible daemon, expected backtest_jobs_v1 on the backtest endpoint",
        ));
    }
    let server_instance_id = info
        .server_instance_id
        .filter(|s| !s.is_empty())
        .ok_or_else(invalid)?;
    let mut stream = timeout(
        FRAME_TIMEOUT,
        connect(&Endpoint::for_environment(Environment::Backtest)?),
    )
    .await
    .map_err(io::Error::other)??;
    let peer = crate::daemon::handshake(&mut stream).await?;
    if peer.environment != Environment::Backtest
        || peer.execute_enabled
        || peer.server_instance_id.as_ref() != Some(&server_instance_id)
        || !peer.capabilities.iter().any(|c| c == CAPABILITY)
    {
        return Err(invalid());
    }
    let connected = ipc_start.map(|t| t.elapsed());
    output.check_capabilities(peer.capabilities.iter().any(|c| c == CAPABILITY_V2))?;
    let session_id = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos()
    );
    let job_id = 1;
    let req = JobRequest {
        server_instance_id,
        session_id,
        request_id: job_id,
        args,
        bundles,
        cwd: std::env::current_dir()?,
    };
    let sending = connected.map(|_| Instant::now());
    send(
        &mut stream,
        &IpcRequest::Backtest(req),
        Instant::now() + FRAME_TIMEOUT,
    )
    .await?;
    if let (Some(connect), Some(send)) = (connected, sending) {
        let timing = format!(
            "bench_ipc_submit_ns={}",
            (connect + send.elapsed()).as_nanos()
        );
        if out.json {
            out.warnings.push(timing);
        } else {
            eprintln!("{timing}");
        }
    }
    let (reader, writer) = tokio::io::split(stream);
    receive(reader, writer, stop, job_id, output, DRAIN_TIMEOUT).await
}

struct JobOutput {
    streams: BTreeMap<StreamKind, (Sink, Option<PathBuf>)>,
    directory: Option<ReportDir>,
    is_run: bool,
    json: bool,
    requires_v2: bool,
}

fn target(path: &Path) -> io::Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("expected an export file name"))?;
    #[cfg(windows)]
    if name.to_string_lossy().contains(':') || name.to_string_lossy().ends_with([' ', '.']) {
        return Err(io::Error::other("invalid export file name"));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent.canonicalize()?.join(name))
}

impl JobOutput {
    fn new(mode: Option<&str>, export: Option<PathBuf>) -> io::Result<Self> {
        let mut output = Self {
            streams: BTreeMap::new(),
            directory: None,
            is_run: mode == Some("run"),
            json: false,
            requires_v2: false,
        };
        output.add(StreamKind::Report, None)?;
        output.add(StreamKind::Trades, export)?;
        Ok(output)
    }
    fn add(&mut self, kind: StreamKind, path: Option<PathBuf>) -> io::Result<()> {
        let path = path.as_deref().map(target).transpose()?;
        self.streams
            .insert(kind, (Sink::new(path.as_deref())?, path));
        Ok(())
    }
    fn parse(args: &[String]) -> io::Result<Self> {
        let args = &args[..args.iter().position(|s| s == "--").unwrap_or(args.len())];
        let mut out = Self::new(args.first().map(String::as_str), None)?;
        out.json = args.iter().any(|s| s == "--json");
        if !out.is_run
            || args
                .iter()
                .any(|s| matches!(s.as_str(), "-h" | "--help" | "--version"))
        {
            return Ok(out);
        }
        let arg = |flag: &str| -> io::Result<Option<PathBuf>> {
            let mut found = None;
            for (i, a) in args.iter().enumerate() {
                let value = if a == flag {
                    Some(
                        args.get(i + 1)
                            .filter(|s| !s.starts_with('-'))
                            .ok_or_else(|| io::Error::other(format!("missing {flag} value")))?
                            .as_str(),
                    )
                } else {
                    a.strip_prefix(flag).and_then(|s| s.strip_prefix('='))
                };
                if let Some(s) = value {
                    if s.is_empty() || found.is_some() {
                        return Err(io::Error::other(format!("invalid or repeated {flag}")));
                    }
                    found = Some(PathBuf::from(s))
                }
            }
            Ok(found)
        };
        let dir = arg("--report-dir")?;
        out.requires_v2 = dir.is_some()
            || args.iter().any(|s| {
                matches!(
                    s.split('=').next(),
                    Some(
                        "--export-equity"
                            | "--export-positions"
                            | "--export-json"
                            | "--export-html"
                            | "--equity-sample-ms"
                    )
                )
            });
        out.directory = dir.as_deref().map(ReportDir::new).transpose()?;
        for (kind, flag, name) in REPORT_FILES {
            let path = arg(flag)?;
            if let Some(dir) = &out.directory {
                if path.is_some() {
                    return Err(io::Error::other(format!(
                        "{flag} conflicts with --report-dir"
                    )));
                }
                out.add(kind, Some(dir.stage.path().join(name)))?
            } else if path.is_some() {
                out.add(kind, path)?
            }
        }
        if let Some(mut path) = arg("--export-logs")? {
            if let Some(dir) = &out.directory {
                path = dir.log_path(&path)?;
            }
            out.add(StreamKind::Logs, Some(path))?
        }
        Targets::check(&out)?;
        Ok(out)
    }
    fn check_capabilities(&self, v2: bool) -> io::Result<()> {
        if self.requires_v2 && !v2 {
            return Err(io::Error::other(
                "upgrade velod: analytics exports require backtest_jobs_v2",
            ));
        }
        Ok(())
    }
    fn sink(&mut self, kind: StreamKind) -> io::Result<&mut Sink> {
        Ok(&mut self.streams.get_mut(&kind).ok_or_else(invalid)?.0)
    }
    fn complete(&self, kind: StreamKind) -> bool {
        self.streams.get(&kind).is_some_and(|(s, _)| s.complete)
    }
    fn publish(self) -> io::Result<()> {
        for (sink, path) in self.streams.values() {
            if path.is_some() {
                sink.file.as_file().sync_all()?;
            }
        }
        Targets::check(&self)?.publish(self)
    }

    fn finish(mut self, code: u8, error: Option<String>) -> io::Result<Terminal> {
        if !self.complete(StreamKind::Report) || !self.complete(StreamKind::Trades) {
            return Err(invalid());
        }
        let (mut report, _) = self.streams.remove(&StreamKind::Report).unwrap();
        // The daemon ends both streams even when parsing/initialization failed.
        if code != 0 && report.bytes == 0 {
            return Ok(Terminal::Failed {
                code,
                message: error.ok_or_else(invalid)?,
                accepted: true,
            });
        }
        let bytes = if self.json {
            report.json_len()?
        } else {
            report.bytes
        };
        report.file.rewind()?;
        if code == 0 {
            if error.is_some() {
                return Err(invalid());
            }
            for (kind, (sink, path)) in &self.streams {
                if !sink.complete
                    || (path.is_some() && *kind != StreamKind::Logs && sink.bytes == 0)
                {
                    return Err(invalid());
                }
            }
            if let Err(err) = self.publish() {
                return Ok(Terminal::Failed {
                    code: 1,
                    message: err.to_string(),
                    accepted: true,
                });
            }
        }
        Ok(Terminal::Report {
            file: report.file,
            bytes,
            code,
            error,
        })
    }
}

async fn receive(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    stop: impl Future<Output = io::Result<()>>,
    job_id: u64,
    output: JobOutput,
    drain_timeout: Duration,
) -> io::Result<Terminal> {
    tokio::pin!(stop);
    let mut output = output;
    // A short job can finish before the first read. An immediate heartbeat can
    // race a closed Windows pipe even when the entire report is buffered.
    let mut pulse = interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
    let mut writable = true;
    let mut accepted = false;
    let mut drain_until = None;
    let mut canceling = false;
    let mut acknowledged = false;
    let mut invalid_report = false;
    'frames: loop {
        // Keep a partially read frame alive across control writes. Neither
        // heartbeats nor an acknowledgement extend the overall drain.
        let read = read_frame::<_, JobEvent>(&mut reader);
        tokio::pin!(read);
        let frame_until = Instant::now() + FRAME_TIMEOUT;
        let event = loop {
            let mut deadline = drain_until.unwrap_or(frame_until).min(frame_until);
            if Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let control = tokio::select! {
                biased;
                _ = sleep_until(deadline) => return Err(io::ErrorKind::TimedOut.into()),
                signal = &mut stop, if !canceling && writable => {
                    signal?;
                    canceling = true;
                    let until = Instant::now() + drain_timeout;
                    drain_until = Some(until);
                    deadline = deadline.min(until);
                    JobControl::Cancel { job_id }
                }
                _ = pulse.tick(), if writable => JobControl::Heartbeat,
                response = &mut read => break response.map_err(crate::daemon::frame_to_io)?
                    .ok_or(io::ErrorKind::UnexpectedEof)?,
            };
            if let Err(err) = send(&mut writer, &control, deadline).await {
                if !crate::daemon::peer_closed(&err) {
                    return Err(err);
                }
                // Finished may already be buffered when the peer closes.
                writable = false;
                drain_until.get_or_insert_with(|| Instant::now() + drain_timeout);
            }
        };
        if invalid_report {
            if matches!(
                event,
                JobEvent::Finished { .. } | JobEvent::BacktestCanceled { .. }
            ) {
                return Err(invalid());
            }
            continue;
        }
        match event {
            JobEvent::BacktestAccepted { job_id: id } if !accepted && id == job_id => {
                accepted = true
            }
            JobEvent::Finished {
                job_id: id,
                code,
                error,
            } if id == job_id => {
                if acknowledged || code == 130 {
                    return Ok(Terminal::Canceled(None));
                }
                if code != 0
                    && (!accepted
                        || !output.complete(StreamKind::Report)
                        || !output.complete(StreamKind::Trades))
                {
                    return Ok(Terminal::Failed {
                        code,
                        message: error.ok_or_else(invalid)?,
                        accepted,
                    });
                }
                if !accepted {
                    return Err(invalid());
                }
                return output.finish(code, error);
            }
            _ if !accepted => return Err(invalid()),
            JobEvent::Heartbeat => continue 'frames,
            JobEvent::CancelAck { job_id: id } if canceling && id == job_id => acknowledged = true,
            JobEvent::BacktestCanceled {
                job_id: id,
                partial,
            } if id == job_id => {
                return Ok(Terminal::Canceled(if output.is_run {
                    partial.filter(has_frame_summary)
                } else {
                    None
                }));
            }
            JobEvent::Chunk {
                job_id: id,
                kind,
                seq,
                data,
            } if id == job_id => {
                if output.json && kind == StreamKind::Report {
                    if let Err(err) = output.sink(kind)?.append_json(seq, &data) {
                        if err.kind() != io::ErrorKind::InvalidData {
                            return Err(err);
                        }
                        // Reject the report now. Discard subsequent frames and
                        // defer stdout until the terminal event, as for JSON
                        // syntax errors. Heartbeats cannot extend this deadline.
                        invalid_report = true;
                        drain_until.get_or_insert(frame_until.min(Instant::now() + drain_timeout));
                    }
                } else {
                    output.sink(kind)?.append(seq, &data)?;
                }
            }
            JobEvent::End {
                job_id: id,
                kind,
                seq,
                total_bytes,
                sha256,
            } if id == job_id => {
                let sink = output.sink(kind)?;
                sink.verify(seq, total_bytes, &sha256)?;
            }
            _ => return Err(invalid()),
        }
    }
}
struct Sink {
    file: NamedTempFile,
    seq: u64,
    bytes: u64,
    hash: Sha256,
    complete: bool,
    newline: bool,
    utf8_tail: [u8; 3],
    utf8_len: usize,
}
impl Sink {
    fn new(target: Option<&Path>) -> io::Result<Self> {
        let file = if let Some(path) = target {
            let dir = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            NamedTempFile::new_in(dir)?
        } else {
            NamedTempFile::new()?
        };
        Ok(Self {
            file,
            seq: 0,
            bytes: 0,
            hash: Sha256::new(),
            complete: false,
            newline: false,
            utf8_tail: [0; 3],
            utf8_len: 0,
        })
    }
    fn append_json(&mut self, seq: u64, data: &[u8]) -> io::Result<()> {
        // The newline participates in the digest but not the enclosing JSON.
        let body = data.strip_suffix(b"\n").unwrap_or(data);
        if self.newline
            || (seq == 0 && !body.starts_with(b"{"))
            || body.contains(&b'\n')
            || body.contains(&b'\r')
        {
            return Err(invalid());
        }
        self.validate_utf8(data)?;
        self.append(seq, data)?;
        self.newline = body.len() < data.len();
        Ok(())
    }
    // IgnoredAny skips string contents, so validate their encoding as the
    // bytes arrive. Only the unfinished code point can span two chunks.
    fn validate_utf8(&mut self, mut data: &[u8]) -> io::Result<()> {
        if self.utf8_len != 0 {
            let n = self.utf8_len;
            let take = data.len().min(4 - n);
            let mut prefix = [0; 4];
            prefix[..n].copy_from_slice(&self.utf8_tail[..n]);
            prefix[n..n + take].copy_from_slice(&data[..take]);
            let prefix = &prefix[..n + take];
            let consumed = match std::str::from_utf8(prefix) {
                Ok(_) => take,
                // The buffer may contain the start of the next character.
                Err(e) if e.valid_up_to() > 0 => e.valid_up_to() - n,
                Err(e) if e.error_len().is_some() => return Err(invalid()),
                Err(_) => {
                    self.utf8_tail[..prefix.len()].copy_from_slice(prefix);
                    self.utf8_len = prefix.len();
                    return Ok(());
                }
            };
            self.utf8_len = 0;
            data = &data[consumed..];
        }
        if let Err(e) = std::str::from_utf8(data) {
            if e.error_len().is_some() {
                return Err(invalid());
            }
            let tail = &data[e.valid_up_to()..];
            self.utf8_tail[..tail.len()].copy_from_slice(tail);
            self.utf8_len = tail.len();
        }
        Ok(())
    }

    fn json_len(&mut self) -> io::Result<u64> {
        // A valid checksum alone does not imply valid JSON. Discard the tokens
        // without allocating a report DOM, before publishing files or stdout.
        self.file.rewind()?;
        serde_json::from_reader::<_, serde::de::IgnoredAny>(io::BufReader::new(&mut self.file))
            .map_err(|_| invalid())?;
        Ok(self.bytes - u64::from(self.newline))
    }
    fn append(&mut self, seq: u64, data: &[u8]) -> io::Result<()> {
        if self.complete || seq != self.seq || data.is_empty() || data.len() > CHUNK_BYTES {
            return Err(invalid());
        }
        self.file.write_all(data)?;
        self.hash.update(data);
        self.bytes += data.len() as u64;
        self.seq += 1;
        Ok(())
    }
    fn verify(&mut self, seq: u64, bytes: u64, digest: &str) -> io::Result<()> {
        if self.complete
            || self.utf8_len != 0
            || seq != self.seq
            || bytes != self.bytes
            || format!("{:x}", self.hash.clone().finalize()) != digest
        {
            return Err(invalid());
        }
        self.file.flush()?;
        self.complete = true;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::ready,
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::io::{AsyncWriteExt, duplex};

    fn output(mode: &str) -> JobOutput {
        JobOutput::new(Some(mode), None).unwrap()
    }

    #[test]
    fn reject_a_second_line_and_invalid_json_before_publication() {
        let mut report = Sink::new(None).unwrap();
        assert!(report.append_json(0, b"{}\n{}").is_err());
        report.append_json(0, b"{").unwrap();
        report.append_json(1, b"\n").unwrap();
        assert!(report.append_json(2, b"}").is_err());
        assert!(report.json_len().is_err());
    }

    fn receive_report(dest: &Path, data: &[u8], chunk_size: usize) -> io::Result<Terminal> {
        let mut job = JobOutput::parse(&[
            "run".into(),
            "--json".into(),
            format!("--report-dir={}", dest.display()),
        ])?;
        // All five exports are ready before the report arrives.
        for (kind, (sink, _)) in &mut job.streams {
            if *kind != StreamKind::Report {
                sink.append(0, b"x")?;
                sink.verify(1, 1, &format!("{:x}", Sha256::digest(b"x")))?;
            }
        }
        let report = job.sink(StreamKind::Report)?;
        let digest = format!("{:x}", Sha256::digest(data));
        for chunk in data.chunks(chunk_size) {
            report.append_json(report.seq, chunk)?;
        }
        report.verify(report.seq, data.len() as u64, &digest)?;
        job.finish(0, None)
    }

    #[test]
    fn invalid_utf8_with_matching_digest_never_publishes_exports() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("report");
        for bytes in [
            b"{\"s\":\"\xff\"}".as_slice(),
            b"{\"s\":\"\x80\"}",
            b"{\"s\":\"\xc0\xaf\"}",
            b"{\"s\":\"\xed\xa0\x80\"}",
            b"{\"s\":\"\xe6\xb1X\"}",
            b"{\"s\":\"\xc3\xa9\xff\"}",
            b"{\"s\":\"\xf0\x9f\x98",
        ] {
            for size in [1, 7, CHUNK_BYTES] {
                let err = receive_report(&dest, bytes, size).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::InvalidData);
                assert_eq!(dir.path().read_dir().unwrap().count(), 0);
            }
        }
        // A truncated character must fail at End, independently of JSON syntax.
        let mut sink = Sink::new(None).unwrap();
        let data = b"{\"\xf0\x9f\x98";
        sink.append_json(0, data).unwrap();
        assert!(
            sink.verify(1, data.len() as u64, &format!("{:x}", Sha256::digest(data)))
                .is_err()
        );
    }

    #[test]
    fn utf8_crossing_single_byte_and_full_chunks_round_trips_in_one_line() {
        let mut out = Output::new(true, Some(Environment::Backtest));
        out.command = "strat.bt.run".into();
        for symbol in ['\u{e9}', '\u{6c49}', '\u{1f600}'] {
            for split in 1..symbol.len_utf8() {
                for size in [1, CHUNK_BYTES] {
                    let dir = tempfile::tempdir().unwrap();
                    let dest = dir.path().join("report");
                    let padding = if size == 1 {
                        0
                    } else {
                        size - br#"{"s":""#.len() - split
                    };
                    let message = format!("{}{symbol}\u{6c49}\u{1f600}", "x".repeat(padding));
                    let report = format!("{{\"s\":\"{message}\"}}\n");
                    let Terminal::Report { file, bytes, .. } =
                        receive_report(&dest, report.as_bytes(), size).unwrap()
                    else {
                        panic!("expected a verified report")
                    };
                    let mut line = Vec::new();
                    out.write_report(&mut line, file.take(bytes), None).unwrap();
                    assert_eq!(line.iter().filter(|&&c| c == b'\n').count(), 1);
                    let json: serde_json::Value = serde_json::from_slice(&line).unwrap();
                    assert_eq!(json["data"]["s"], message);
                    assert_eq!(dest.read_dir().unwrap().count(), 5);
                }
            }
        }
    }

    #[tokio::test]
    async fn canceled_jobs_only_keep_run_snapshots_with_unsigned_frame_counts() {
        use serde_json::json;
        for (mode, partial, keep) in [
            ("run", json!({}), false),
            ("run", json!({"summary":null}), false),
            ("run", json!({"summary":{}}), false),
            ("run", json!([]), false),
            ("run", json!(null), false),
            ("run", json!({"summary":{"frames":-1}}), false),
            ("run", json!({"summary":{"frames":"7"}}), false),
            ("run", json!({"summary":{"frames":1.5}}), false),
            ("run", json!({"summary":{"frames":7}}), true),
            (
                "run",
                json!({"summary":{"frames":0},"status":"failed","strategies":[]}),
                true,
            ),
            ("opt", json!({"summary":{"frames":7}}), false),
        ] {
            let (client, mut peer) = duplex(4096);
            let (reader, writer) = tokio::io::split(client);
            let job_id = 1;
            write_frame(&mut peer, &JobEvent::BacktestAccepted { job_id })
                .await
                .unwrap();
            write_frame(
                &mut peer,
                &JobEvent::BacktestCanceled {
                    job_id,
                    partial: Some(partial.clone()),
                },
            )
            .await
            .unwrap();
            let terminal = receive(
                reader,
                writer,
                std::future::pending(),
                job_id,
                output(mode),
                DRAIN_TIMEOUT,
            )
            .await
            .unwrap();
            let Terminal::Canceled(data) = terminal else {
                panic!("expected cancellation")
            };
            assert_eq!(data, keep.then_some(partial));
        }
    }

    #[test]
    fn large_verified_report_is_copied_in_bounded_writes_and_flushed_once() {
        #[derive(Default)]
        struct Counter {
            bytes: u64,
            lines: usize,
            flushes: usize,
        }
        impl Write for Counter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                assert!(buf.len() <= CHUNK_BYTES);
                self.bytes += buf.len() as u64;
                self.lines += buf.iter().filter(|&&c| c == b'\n').count();
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.flushes += 1;
                Ok(())
            }
        }

        let mut report = Sink::new(None).unwrap();
        let block = vec![b'x'; CHUNK_BYTES];
        let mut digest = Sha256::new();
        for chunk in std::iter::once(br#"{"ledger":""#.as_slice())
            .chain(std::iter::repeat_n(block.as_slice(), 128))
            .chain([b"\"}\n".as_slice()])
        {
            report.append_json(report.seq, chunk).unwrap();
            digest.update(chunk);
        }
        report
            .verify(
                report.seq,
                report.bytes,
                &format!("{:x}", digest.finalize()),
            )
            .unwrap();
        let bytes = report.json_len().unwrap();
        assert_eq!(bytes + 1, report.bytes);
        report.file.rewind().unwrap();
        let mut out = Output::new(true, Some(Environment::Backtest));
        out.command = "strat.bt.run".into();
        let mut count = Counter::default();
        out.write_report(&mut count, report.file.take(bytes), None)
            .unwrap();
        assert_eq!(count.flushes, 1);
        assert_eq!(count.lines, 1);
        assert_eq!(count.bytes - bytes, br#"{"schema_version":1,"ok":true,"command":"strat.bt.run","environment":"backtest","data":}"#.len() as u64 + 1);
    }

    #[test]
    fn v2_negotiation_and_destination_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let arg = |flag: &str, file: &str| format!("{flag}={}", dir.path().join(file).display());
        let trades = arg("--export-trades", "one");
        let equity = arg("--export-equity", "one");
        let batch = arg("--report-dir", "batch");
        let run = "run".to_string();
        assert!(
            JobOutput::parse(&[run.clone(), trades.clone()])
                .unwrap()
                .check_capabilities(false)
                .is_ok()
        );
        assert!(
            JobOutput::parse(&[run.clone(), equity.clone()])
                .unwrap()
                .check_capabilities(false)
                .is_err()
        );
        assert!(JobOutput::parse(&[run.clone(), trades, equity.clone()]).is_err());
        assert!(JobOutput::parse(&[run.clone(), batch.clone(), equity]).is_err());
        assert!(JobOutput::parse(&[run, batch, arg("--export-logs", "batch/equity.csv")]).is_err());
        assert!(dir.path().read_dir().unwrap().next().is_none());
    }

    #[tokio::test]
    async fn multi_stream_interruption_cancel_invalid_digest_and_missing_end_leave_no_files() {
        for mode in ["eof", "canceled", "bad_hash", "missing", "success"] {
            let dir = tempfile::tempdir().unwrap();
            let dest = dir.path().join("report");
            let sinks = JobOutput::parse(&[
                "run".into(),
                format!("--report-dir={}", dest.display()),
                format!("--export-logs={}", dest.join("strategy.jsonl").display()),
            ])
            .unwrap();
            let (client, mut peer) = duplex(65536);
            let (reader, writer) = tokio::io::split(client);
            let job_id = 1;
            write_frame(&mut peer, &JobEvent::BacktestAccepted { job_id })
                .await
                .unwrap();
            for &kind in sinks.streams.keys() {
                let bytes = if kind == StreamKind::Report {
                    vec![]
                } else {
                    vec![7]
                };
                if !bytes.is_empty() {
                    write_frame(
                        &mut peer,
                        &JobEvent::Chunk {
                            job_id,
                            kind,
                            seq: 0,
                            data: bytes.clone(),
                        },
                    )
                    .await
                    .unwrap();
                }
                if kind == StreamKind::HtmlReport && mode == "missing" {
                    continue;
                }
                let digest = if kind == StreamKind::HtmlReport && mode == "bad_hash" {
                    String::new()
                } else {
                    format!("{:x}", Sha256::digest(&bytes))
                };
                write_frame(
                    &mut peer,
                    &JobEvent::End {
                        job_id,
                        kind,
                        seq: bytes.len() as u64,
                        total_bytes: bytes.len() as u64,
                        sha256: digest,
                    },
                )
                .await
                .unwrap();
            }
            if mode != "eof" {
                let terminal = if mode == "canceled" {
                    JobEvent::BacktestCanceled {
                        job_id,
                        partial: None,
                    }
                } else {
                    JobEvent::Finished {
                        job_id,
                        code: 0,
                        error: None,
                    }
                };
                write_frame(&mut peer, &terminal).await.unwrap();
            }
            drop(peer);
            let result = receive(
                reader,
                writer,
                std::future::pending(),
                job_id,
                sinks,
                DRAIN_TIMEOUT,
            )
            .await;
            if mode == "success" {
                assert!(matches!(result.unwrap(), Terminal::Report { code: 0, .. }));
                assert_eq!(dest.read_dir().unwrap().count(), 6);
            } else {
                if mode == "canceled" {
                    assert!(matches!(result.unwrap(), Terminal::Canceled(None)))
                } else {
                    assert!(result.is_err())
                }
                assert!(dir.path().read_dir().unwrap().next().is_none(), "{mode}");
            }
        }
    }

    struct ObserveWrite<W> {
        inner: W,
        errors: Vec<io::ErrorKind>,
    }

    impl<W: AsyncWrite + Unpin> AsyncWrite for ObserveWrite<W> {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            let result = Pin::new(&mut self.inner).poll_write(cx, data);
            if let Poll::Ready(Err(e)) = &result {
                self.errors.push(e.kind());
            }
            result
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    #[tokio::test]
    async fn cancel_hits_broken_pipe_but_buffered_finished_still_commits_export() {
        let (client, mut peer) = duplex(4096);
        let (reader, writer) = tokio::io::split(client);
        let mut writer = ObserveWrite {
            inner: writer,
            errors: Vec::new(),
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trades.csv");
        let sinks = JobOutput::new(Some("run"), Some(path.clone())).unwrap();
        let job_id = 1;
        let kind = StreamKind::Trades;
        let data = b"trade\n";
        for event in [
            JobEvent::BacktestAccepted { job_id },
            JobEvent::End {
                job_id,
                kind: StreamKind::Report,
                seq: 0,
                total_bytes: 0,
                sha256: format!("{:x}", Sha256::digest([])),
            },
            JobEvent::Chunk {
                job_id,
                kind,
                seq: 0,
                data: data.to_vec(),
            },
            JobEvent::End {
                job_id,
                kind,
                seq: 1,
                total_bytes: data.len() as u64,
                sha256: format!("{:x}", Sha256::digest(data)),
            },
            JobEvent::Finished {
                job_id,
                code: 0,
                error: None,
            },
        ] {
            write_frame(&mut peer, &event).await.unwrap();
        }
        drop(peer);
        // Both branches are ready. The first control is Cancel, never a pulse.
        let result = receive(
            reader,
            &mut writer,
            ready(Ok(())),
            job_id,
            sinks,
            DRAIN_TIMEOUT,
        )
        .await;
        assert_eq!(writer.errors, [io::ErrorKind::BrokenPipe]);
        assert!(matches!(result.unwrap(), Terminal::Report { code: 0, .. }));
        assert_eq!(std::fs::read(path).unwrap(), data);
    }

    #[tokio::test]
    async fn run_and_opt_cancel_once_and_wait_for_the_terminal_event() {
        for mode in ["run", "opt"] {
            let (client, mut peer) = duplex(4096);
            let (reader, writer) = tokio::io::split(client);
            let job_id = 7;
            let client = receive(
                reader,
                writer,
                ready(Ok(())),
                job_id,
                output(mode),
                DRAIN_TIMEOUT,
            );
            let server = async {
                assert!(matches!(
                    read_frame(&mut peer).await.unwrap(),
                    Some(JobControl::Cancel { job_id: 7 })
                ));
                for event in [
                    JobEvent::BacktestAccepted { job_id },
                    JobEvent::CancelAck { job_id },
                    JobEvent::Heartbeat,
                    JobEvent::BacktestCanceled {
                        job_id,
                        partial: None,
                    },
                ] {
                    write_frame(&mut peer, &event).await.unwrap();
                }
                assert!(
                    read_frame::<_, JobControl>(&mut peer)
                        .await
                        .unwrap()
                        .is_none()
                );
            };
            let (code, ()) = tokio::join!(client, server);
            assert!(matches!(code.unwrap(), Terminal::Canceled(None)));
        }
    }

    #[tokio::test]
    async fn cancel_ack_and_eof_do_not_confirm_cancellation() {
        let (client, mut peer) = duplex(1024);
        let (reader, writer) = tokio::io::split(client);
        write_frame(&mut peer, &JobEvent::BacktestAccepted { job_id: 1 })
            .await
            .unwrap();
        write_frame(&mut peer, &JobEvent::CancelAck { job_id: 1 })
            .await
            .unwrap();
        peer.shutdown().await.unwrap();
        let err = receive(
            reader,
            writer,
            ready(Ok(())),
            1,
            output("run"),
            DRAIN_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn cancel_preserves_a_partial_frame_and_the_server_error_code() {
        let mut frame = Vec::new();
        velo_command::ipc::write_frame_sync(
            &mut frame,
            &JobEvent::Finished {
                job_id: 1,
                code: 7,
                error: Some("job rejected".into()),
            },
        )
        .unwrap();
        let (client, mut peer) = duplex(1024);
        let (reader, writer) = tokio::io::split(client);
        peer.write_all(&frame[..3]).await.unwrap();
        let (signal, stop) = tokio::sync::oneshot::channel();
        let client = receive(
            reader,
            writer,
            async { stop.await.map_err(io::Error::other) },
            1,
            output("run"),
            DRAIN_TIMEOUT,
        );
        let server = async {
            signal.send(()).unwrap();
            assert!(matches!(
                read_frame(&mut peer).await.unwrap(),
                Some(JobControl::Cancel { job_id: 1 })
            ));
            peer.write_all(&frame[3..]).await.unwrap();
        };
        // Poll the reader first so the signal interrupts an incomplete header.
        let (result, ()) = tokio::join!(biased; client, server);
        assert!(matches!(result.unwrap(), Terminal::Failed { code: 7, .. }));
    }

    #[tokio::test]
    async fn nonterminal_frames_cannot_extend_cancel_drain() {
        for closed in [false, true] {
            let (reader, mut peer) = duplex(1024);
            let (writer, controls) = duplex(1024);
            let _open = (!closed).then_some(controls);
            let signals = std::cell::Cell::new(0);
            let repeated = std::future::poll_fn(|_| {
                signals.set(signals.get() + 1);
                Poll::Ready(Ok(()))
            });
            write_frame(&mut peer, &JobEvent::BacktestAccepted { job_id: 1 })
                .await
                .unwrap();
            let client = receive(
                reader,
                writer,
                repeated,
                1,
                output("opt"),
                Duration::from_millis(80),
            );
            tokio::select! {
                result = client => assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut),
                _ = async {
                    for _ in 0..100 {
                        write_frame(&mut peer, &JobEvent::Heartbeat).await.unwrap();
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                } => panic!("the drain deadline was extended"),
            }
            assert_eq!(
                signals.get(),
                1,
                "later interrupts must not restart the drain"
            );
        }
    }

    #[tokio::test]
    async fn cancel_write_zero_is_a_hard_error() {
        let mut full = [];
        let err = receive(
            tokio::io::empty(),
            io::Cursor::new(&mut full[..]),
            ready(Ok(())),
            1,
            output("opt"),
            DRAIN_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }
    #[test]
    fn truncated_or_reordered_exports_do_not_replace_the_destination() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trades.csv");
        std::fs::write(&path, "previous").unwrap();
        let mut sink = Sink::new(Some(&path)).unwrap();
        assert!(sink.append(1, b"new").is_err());
        sink.append(0, b"new").unwrap();
        assert!(sink.append(0, b"new").is_err());
        assert!(sink.verify(1, 3, "wrong").is_err());
        drop(sink);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "previous");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
