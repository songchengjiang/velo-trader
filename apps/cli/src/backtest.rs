//! Pure IPC client for the isolated historical service.
use sha2::{Digest, Sha256};
use std::{
    ffi::OsString,
    io::{self, Seek, Write},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;
use tokio::{
    io::AsyncWrite,
    time::{Instant, interval_at, timeout},
};
use velo_command::{
    ipc::{Endpoint, connect, read_frame, write_frame},
    jobs::*,
    protocol::{Environment, IpcRequest},
};

pub fn run(args: impl Iterator<Item = OsString>) -> io::Result<i32> {
    let args = args
        .map(|v| {
            v.into_string()
                .map_err(|_| io::Error::other("Backtest arguments must be UTF-8"))
        })
        .collect::<io::Result<Vec<_>>>()?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(submit(args))
}
async fn send<W: AsyncWrite + Unpin, T: serde::Serialize>(w: &mut W, msg: &T) -> io::Result<()> {
    timeout(FRAME_TIMEOUT, write_frame(w, msg))
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Invalid backtest service response or incomplete output",
    )
}
async fn submit(args: Vec<String>) -> io::Result<i32> {
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);
    let info = tokio::select! {
        _=&mut stop=>return Ok(130),
        r=crate::daemon::ensure_daemon_running(Environment::Backtest)=>r?,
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
    let export = args.iter().enumerate().find_map(|(i, a)| {
        if a == "--export-trades" {
            args.get(i + 1).map(PathBuf::from)
        } else {
            a.strip_prefix("--export-trades=").map(PathBuf::from)
        }
    });
    let mut report = Sink::new(None)?;
    let mut trades = Sink::new(export.as_deref())?;
    let session_id = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos()
    );
    let job_id = 1;
    let is_run = args.first().is_some_and(|arg| arg == "run");
    let req = JobRequest {
        server_instance_id,
        session_id,
        request_id: job_id,
        args,
        cwd: std::env::current_dir()?,
    };
    send(&mut stream, &IpcRequest::Backtest(req)).await?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    // A short job can finish before the first read. An immediate heartbeat can
    // race a closed Windows pipe even when the entire report is buffered.
    let mut pulse = interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
    let mut writable = true;
    let mut accepted = false;
    let mut canceling = false;
    let mut acknowledged = false;
    'frames: loop {
        let read = timeout(FRAME_TIMEOUT, read_frame::<_, JobEvent>(&mut reader));
        tokio::pin!(read);
        let event = loop {
            tokio::select! {
                response=&mut read=>break response.map_err(io::Error::other)?.map_err(io::Error::other)?.ok_or_else(invalid)?,
                _=&mut stop,if !canceling=>{
                    canceling=true;
                    send(&mut writer,&JobControl::Cancel{job_id}).await?;
                }
                _=pulse.tick(), if writable => {
                    // If the peer has finished, drain and validate its remaining
                    // frames. EOF or the read timeout still fails incomplete jobs.
                    writable=send(&mut writer,&JobControl::Heartbeat).await.is_ok();
                }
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
                if is_run {
                    if let Some(summary) = partial {
                        println!("{summary}");
                    }
                    return Ok(1);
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
                };
                sink.verify(seq, total_bytes, &sha256)?;
            }
            JobEvent::Finished {
                job_id: id,
                code,
                error: None,
            } if id == job_id && !acknowledged => {
                if !report.complete || !trades.complete {
                    return Err(invalid());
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
