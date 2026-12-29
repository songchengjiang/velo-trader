//! Pure IPC client for the isolated historical service.
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{self, Seek, Write},
    path::{Path, PathBuf},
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
    protocol::{Environment, IpcRequest},
};

pub fn run(mut args: Vec<String>) -> io::Result<i32> {
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help") {
        println!(
            "velo strat bt <run|opt> [--strategy <project-dir>] [--prebuilt] [--manifest <file>] [OPTIONS]"
        );
        return Ok(0);
    }
    if !matches!(args[0].as_str(), "run" | "opt") {
        return Err(io::Error::other("expected velo strat bt run or opt"));
    }
    let bundles = velo_command::strategy_bundle::prepare_job(&mut args, &std::env::current_dir()?)?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(submit(args, bundles))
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
    bundles: Vec<velo_command::strategy_bundle::BundleRef>,
) -> io::Result<i32> {
    // Windows restores default termination when the last receiver goes away.
    // Keep the subscription in this scope even after the first recv completes.
    #[cfg(windows)]
    let mut interrupts = tokio::signal::windows::ctrl_c()?;
    #[cfg(windows)]
    let stop = async {
        interrupts
            .recv()
            .await
            .ok_or_else(|| io::Error::other("Ctrl-C listener closed"))
    };
    #[cfg(not(windows))]
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);
    let ipc_start = std::env::var_os("VELO_BENCH_IPC").map(|_| Instant::now());
    let info = tokio::select! {
        signal = &mut stop => {
            signal?;
            return Ok(130);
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
    let connected = ipc_start.map(|t| t.elapsed());
    let output = JobOutput::parse(&args, info.capabilities.iter().any(|c| c == CAPABILITY_V2))?;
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
        eprintln!(
            "bench_ipc_submit_ns={}",
            (connect + send.elapsed()).as_nanos()
        );
    }
    let (reader, writer) = tokio::io::split(stream);
    receive(reader, writer, stop, job_id, output, DRAIN_TIMEOUT).await
}

struct JobOutput {
    streams: BTreeMap<StreamKind, (Sink, Option<PathBuf>)>,
    directory: Option<(tempfile::TempDir, PathBuf)>,
    is_run: bool,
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
        };
        output.add(StreamKind::Report, None)?;
        output.add(StreamKind::Trades, export)?;
        Ok(output)
    }
    fn add(&mut self, kind: StreamKind, path: Option<PathBuf>) -> io::Result<()> {
        let path = path.as_deref().map(target).transpose()?;
        if let Some(p) = &path {
            if p.symlink_metadata().is_ok_and(|m| !m.is_file()) {
                return Err(io::Error::other(
                    "export destination must be a regular file",
                ));
            }
            if self
                .streams
                .values()
                .filter_map(|(_, p)| p.as_ref())
                .any(|other| {
                    other == p
                        || (cfg!(any(windows, target_os = "macos"))
                            && other
                                .to_string_lossy()
                                .eq_ignore_ascii_case(&p.to_string_lossy()))
                })
            {
                return Err(io::Error::other("use separate paths for export files"));
            }
        }
        self.streams
            .insert(kind, (Sink::new(path.as_deref())?, path));
        Ok(())
    }
    fn parse(args: &[String], v2: bool) -> io::Result<Self> {
        let mut out = Self::new(args.first().map(String::as_str), None)?;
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
                    Some(args.get(i + 1).ok_or_else(invalid)?.as_str())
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
        if !v2
            && (dir.is_some()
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
                }))
        {
            return Err(io::Error::other(
                "upgrade velod: analytics exports require backtest_jobs_v2",
            ));
        }
        if let Some(path) = &dir {
            let dest = target(path)?;
            if let Ok(m) = dest.symlink_metadata()
                && (!m.is_dir() || dest.read_dir()?.next().is_some())
            {
                return Err(io::Error::other(
                    "--report-dir requires a new or empty directory",
                ));
            }
            let stage = tempfile::tempdir_in(dest.parent().ok_or_else(invalid)?)?;
            out.directory = Some((stage, dest));
        }
        for (kind, flag, name) in REPORT_FILES {
            let path = arg(flag)?;
            if let Some((stage, _)) = &out.directory {
                if path.is_some() {
                    return Err(io::Error::other(format!(
                        "{flag} conflicts with --report-dir"
                    )));
                }
                out.add(kind, Some(stage.path().join(name)))?
            } else if path.is_some() {
                out.add(kind, path)?
            }
        }
        if let Some(mut path) = arg("--export-logs")? {
            if let Some((stage, dest)) = &out.directory {
                if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty())
                    && target(parent).ok().as_ref() == Some(dest)
                {
                    path = stage.path().join(path.file_name().ok_or_else(invalid)?)
                } else if target(&path)? == *dest {
                    return Err(io::Error::other("logs conflict with --report-dir"));
                }
            }
            out.add(StreamKind::Logs, Some(path))?
        }
        Ok(out)
    }
    fn sink(&mut self, kind: StreamKind) -> io::Result<&mut Sink> {
        Ok(&mut self.streams.get_mut(&kind).ok_or_else(invalid)?.0)
    }
    fn complete(&self, kind: StreamKind) -> bool {
        self.streams.get(&kind).is_some_and(|(s, _)| s.complete)
    }
    fn finish(mut self, code: u8) -> io::Result<i32> {
        if !self.complete(StreamKind::Report) || !self.complete(StreamKind::Trades) {
            return Err(invalid());
        }
        let (mut report, _) = self.streams.remove(&StreamKind::Report).unwrap();
        if code == 0 {
            for (kind, (sink, path)) in &self.streams {
                if !sink.complete
                    || (path.is_some() && *kind != StreamKind::Logs && sink.bytes == 0)
                {
                    return Err(invalid());
                }
                if path.is_some() {
                    sink.file.as_file().sync_all()?
                }
            }
            for (sink, path) in self.streams.into_values() {
                if let Some(path) = path {
                    sink.file.persist(path).map_err(|e| e.error)?;
                }
            }
            if let Some((stage, dest)) = self.directory {
                // Windows cannot rename over an empty directory. Only replace
                // an existing empty target at commit, never while receiving.
                #[cfg(windows)]
                if dest.is_dir() {
                    std::fs::remove_dir(&dest)?;
                }
                std::fs::rename(stage.path(), dest)?;
                let _ = stage.keep();
            }
        }
        report.file.rewind()?;
        let mut out = io::stdout().lock();
        io::copy(&mut report.file, &mut out)?;
        out.flush()?;
        Ok(i32::from(code))
    }
}

async fn receive(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    stop: impl Future<Output = io::Result<()>>,
    job_id: u64,
    output: JobOutput,
    drain_timeout: Duration,
) -> io::Result<i32> {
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
        match event {
            JobEvent::BacktestAccepted { job_id: id } if !accepted && id == job_id => {
                accepted = true
            }
            JobEvent::Finished {
                job_id: id,
                code,
                error: Some(error),
            } if id == job_id && code != 0 => {
                eprintln!("velo: {error}");
                if accepted
                    && !acknowledged
                    && output.complete(StreamKind::Report)
                    && output.complete(StreamKind::Trades)
                {
                    let report = output.sink(StreamKind::Report)?;
                    report.file.rewind()?;
                    io::copy(&mut report.file, &mut io::stdout().lock())?;
                }
                return Ok(i32::from(code));
            }
            _ if !accepted => return Err(invalid()),
            JobEvent::Heartbeat => continue 'frames,
            JobEvent::CancelAck { job_id: id } if canceling && id == job_id => acknowledged = true,
            JobEvent::BacktestCanceled {
                job_id: id,
                partial,
            } if id == job_id => {
                if output.is_run
                    && let Some(summary) = partial
                {
                    println!("{summary}");
                }
                return Ok(130);
            }
            JobEvent::Chunk {
                job_id: id,
                kind,
                seq,
                data,
            } if id == job_id => {
                let sink = output.sink(kind)?;
                sink.append(seq, &data)?;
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
            JobEvent::Finished {
                job_id: id,
                code,
                error: None,
            } if id == job_id => {
                if acknowledged {
                    return Ok(130);
                }
                return output.finish(code);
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
        })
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
    fn v2_negotiation_and_destination_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let arg = |flag: &str, file: &str| format!("{flag}={}", dir.path().join(file).display());
        let trades = arg("--export-trades", "one");
        let equity = arg("--export-equity", "one");
        let batch = arg("--report-dir", "batch");
        let run = "run".to_string();
        assert!(JobOutput::parse(&[run.clone(), trades.clone()], false).is_ok());
        assert!(JobOutput::parse(&[run.clone(), equity.clone()], false).is_err());
        assert!(JobOutput::parse(&[run.clone(), trades, equity.clone()], true).is_err());
        assert!(JobOutput::parse(&[run.clone(), batch.clone(), equity], true).is_err());
        assert!(
            JobOutput::parse(
                &[run, batch, arg("--export-logs", "batch/equity.csv")],
                true
            )
            .is_err()
        );
        assert!(dir.path().read_dir().unwrap().next().is_none());
    }

    #[tokio::test]
    async fn multi_stream_interruption_cancel_invalid_digest_and_missing_end_leave_no_files() {
        for mode in ["eof", "canceled", "bad_hash", "missing", "success"] {
            let dir = tempfile::tempdir().unwrap();
            let dest = dir.path().join("report");
            let sinks = JobOutput::parse(
                &[
                    "run".into(),
                    format!("--report-dir={}", dest.display()),
                    format!("--export-logs={}", dest.join("strategy.jsonl").display()),
                ],
                true,
            )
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
                assert_eq!(result.unwrap(), 0);
                assert_eq!(dest.read_dir().unwrap().count(), 6);
            } else {
                if mode == "canceled" {
                    assert_eq!(result.unwrap(), 130)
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
        assert_eq!(result.unwrap(), 0);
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
            assert_eq!(code.unwrap(), 130);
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
        assert_eq!(result.unwrap(), 7);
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
