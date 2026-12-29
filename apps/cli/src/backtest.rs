//! Pure IPC client for the isolated historical service.
use sha2::{Digest, Sha256};
use std::{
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
    let export = args.iter().enumerate().find_map(|(i, a)| {
        if a == "--export-trades" {
            args.get(i + 1).map(PathBuf::from)
        } else {
            a.strip_prefix("--export-trades=").map(PathBuf::from)
        }
    });
    let log_path = args.iter().enumerate().find_map(|(i, a)| {
        if a == "--export-logs" {
            args.get(i + 1).map(PathBuf::from)
        } else {
            a.strip_prefix("--export-logs=").map(PathBuf::from)
        }
    });
    if log_path.is_some() && log_path == export {
        return Err(io::Error::other(
            "use separate paths for --export-trades and --export-logs",
        ));
    }
    let mut output = JobOutput::new(args.first().map(String::as_str), export)?;
    if let Some(path) = log_path {
        output.logs = Some((Sink::new(Some(&path))?, path));
    }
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
    logs: Option<(Sink, PathBuf)>,
    report: Sink,
    trades: Sink,
    export: Option<PathBuf>,
    is_run: bool,
}

impl JobOutput {
    fn new(mode: Option<&str>, export: Option<PathBuf>) -> io::Result<Self> {
        Ok(Self {
            logs: None,
            report: Sink::new(None)?,
            trades: Sink::new(export.as_deref())?,
            export,
            is_run: mode == Some("run"),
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
) -> io::Result<i32> {
    tokio::pin!(stop);
    let JobOutput {
        mut logs,
        mut report,
        mut trades,
        export,
        is_run,
    } = output;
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
                if accepted && !acknowledged && report.complete && trades.complete {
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
                if is_run && let Some(summary) = partial {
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
                let sink = match kind {
                    StreamKind::Report => &mut report,
                    StreamKind::Trades => &mut trades,
                    StreamKind::Logs => &mut logs.as_mut().ok_or_else(invalid)?.0,
                };
                sink.append(seq, &data)?;
            }
            JobEvent::End {
                job_id: id,
                kind,
                seq,
                total_bytes,
                sha256,
            } if id == job_id => {
                let sink = match kind {
                    StreamKind::Report => &mut report,
                    StreamKind::Trades => &mut trades,
                    StreamKind::Logs => &mut logs.as_mut().ok_or_else(invalid)?.0,
                };
                sink.verify(seq, total_bytes, &sha256)?;
            }
            JobEvent::Finished {
                job_id: id,
                code,
                error: None,
            } if id == job_id => {
                if !report.complete || !trades.complete {
                    return Err(invalid());
                }
                if code == 0
                    && let Some((log, path)) = logs
                {
                    if !log.complete {
                        return Err(invalid());
                    }
                    log.file.as_file().sync_all()?;
                    log.file.persist(path).map_err(|e| e.error)?;
                }
                if code == 0
                    && let Some(path) = export
                    && trades.bytes > 0
                {
                    trades.file.as_file().sync_all()?;
                    trades.file.persist(path).map_err(|e| e.error)?;
                }
                report.file.rewind()?;
                let mut out = io::stdout().lock();
                io::copy(&mut report.file, &mut out)?;
                out.flush()?;
                return Ok(i32::from(code));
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
