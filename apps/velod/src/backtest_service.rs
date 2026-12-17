//! Dedicated backtest-only IPC listener. No LiveNode, credentials or venue adapters.
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::HashSet,
    io::{self, Write},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWrite,
    sync::{Semaphore, mpsc, watch},
    task::JoinSet,
    time::{Instant, interval, timeout},
};
use velo_command::{
    ipc::{Endpoint, LocalConnection, LocalListener, read_frame, write_frame},
    jobs::*,
    protocol::{CommandError, ControlRequest, DaemonInfo, Environment, IpcRequest, Reply},
};

const MAX_JOBS: usize = 2;
pub fn run(idle_secs: u64) -> io::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = rt.block_on(tokio::task::LocalSet::new().run_until(serve(idle_secs)));
    rt.shutdown_timeout(DRAIN_TIMEOUT);
    result
}
struct State {
    info: DaemonInfo,
    shutdown: watch::Sender<bool>,
    permits: Arc<Semaphore>,
    seen: RefCell<HashSet<(String, u64)>>,
}
async fn serve(idle_secs: u64) -> io::Result<()> {
    let mut listener = LocalListener::bind(&Endpoint::for_environment(Environment::Backtest)?)?;
    let (shutdown, mut shutting_down) = watch::channel(false);
    let state = Rc::new(State {
        info: DaemonInfo {
            server_instance_id: Some(nautilus_core::UUID4::new().to_string()),
            capabilities: vec![CAPABILITY.into()],
            pid: std::process::id(),
            environment: Environment::Backtest,
            execute_enabled: false,
            offline: true,
            book_feed: "historical".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: None,
            dms_timeout_secs: None,
        },
        shutdown,
        permits: Arc::new(Semaphore::new(MAX_JOBS)),
        seen: RefCell::default(),
    });
    let mut connections = JoinSet::new();
    let mut last = Instant::now();
    let mut tick = interval(Duration::from_secs(1));
    let signal = tokio::signal::ctrl_c();
    tokio::pin!(signal);
    loop {
        tokio::select! {
            _=&mut signal=>break,
            _=shutting_down.changed()=>break,
            _=tick.tick()=>{
                if !connections.is_empty() || state.permits.available_permits()!=MAX_JOBS{last=Instant::now();}
                if idle_secs>0 && last.elapsed()>=Duration::from_secs(idle_secs){break}
            }
            _=connections.join_next(),if !connections.is_empty()=>{last=Instant::now();}
            conn=listener.accept(),if connections.len()<64=>{
                let stream=conn?;
                let shared=state.clone();
                connections.spawn_local(async move{let _=session(stream,shared).await;});
            }
        }
    }
    drop(listener);
    state.shutdown.send_replace(true);
    timeout(DRAIN_TIMEOUT, async {
        while connections.join_next().await.is_some() {}
        let _all = state
            .permits
            .clone()
            .acquire_many_owned(MAX_JOBS as u32)
            .await;
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Backtest shutdown did not drain"))?;
    Ok(())
}
async fn send<W: AsyncWrite + Unpin, T: serde::Serialize>(w: &mut W, msg: &T) -> io::Result<()> {
    timeout(FRAME_TIMEOUT, write_frame(w, msg))
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)
}
async fn session(mut stream: LocalConnection, state: Rc<State>) -> io::Result<()> {
    let mut shutdown = state.shutdown.subscribe();
    let request = loop {
        let frame = timeout(FRAME_TIMEOUT, read_frame::<_, IpcRequest>(&mut stream))
            .await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)?;
        match frame {
            None => return Ok(()),
            Some(IpcRequest::Control(ControlRequest::DaemonInfo)) => {
                send(
                    &mut stream,
                    &Reply::DaemonInfo {
                        info: state.info.clone(),
                    },
                )
                .await?
            }
            Some(IpcRequest::Control(ControlRequest::Shutdown)) => {
                state.shutdown.send_replace(true);
                return send(&mut stream, &Reply::ShutdownAck).await;
            }
            Some(IpcRequest::Command(_)) => {
                return send(
                    &mut stream,
                    &Reply::CommandError {
                        error: CommandError::new(
                            "wrong_environment",
                            "Backtest service accepts historical jobs only",
                        ),
                    },
                )
                .await;
            }
            Some(IpcRequest::Backtest(job)) => break job,
        }
    };
    let job_id = request.request_id;
    let reject = |reason: &str| JobEvent::Finished {
        job_id,
        code: 1,
        error: Some(reason.into()),
    };
    if *shutdown.borrow()
        || request.server_instance_id
            != state.info.server_instance_id.as_deref().unwrap_or_default()
        || request.session_id.is_empty()
        || request.session_id.len() > 128
        || !request.cwd.is_absolute()
        || !matches!(
            request.args.first().map(String::as_str),
            Some("run" | "opt")
        )
    {
        return send(
            &mut stream,
            &reject("Invalid job, stale service instance or service shutting down"),
        )
        .await;
    }
    let full = state.seen.borrow().len() >= 65536;
    if full || !state.seen.borrow_mut().insert((request.session_id, job_id)) {
        return send(
            &mut stream,
            &reject("Duplicate request or session history full"),
        )
        .await;
    }
    send(&mut stream, &JobEvent::BacktestAccepted { job_id }).await?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut events) = mpsc::channel(8);
    let stop = Arc::new(AtomicBool::new(false));
    let guard = CancelOnDrop(stop.clone());
    let job_stop = stop.clone();
    let permits = state.permits.clone();
    let mut worker = tokio::task::spawn(async move {
        let admission = permits.acquire_owned();
        tokio::pin!(admission);
        let permit = loop {
            tokio::select! {
                permit=&mut admission=>break permit.map_err(|e|e.to_string())?,
                _=tokio::time::sleep(Duration::from_millis(25))=>if job_stop.load(Ordering::Acquire){return Ok((130,velo_backtest::JobDiagnostics::default()))}
            }
        };
        if job_stop.load(Ordering::Acquire) {
            return Ok((130, velo_backtest::JobDiagnostics::default()));
        }
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut out = ChunkWriter::new(&tx, job_id, StreamKind::Report, &job_stop);
            let mut csv = ChunkWriter::new(&tx, job_id, StreamKind::Trades, &job_stop);
            let workers = std::thread::available_parallelism()
                .map_or(2, usize::from)
                .div_ceil(MAX_JOBS)
                .clamp(2, 32);
            let mut diagnostics = velo_backtest::JobDiagnostics::default();
            let result = velo_backtest::execute(
                request.args,
                &request.cwd,
                job_stop.clone(),
                &mut out,
                &mut csv,
                workers,
                &mut diagnostics,
            );
            if !job_stop.load(Ordering::Acquire) {
                csv.finish()
                    .and_then(|()| out.finish())
                    .map_err(|e| e.to_string())?;
            }
            result.map(|code| (code, diagnostics))
        })
        .await
        .map_err(|e| e.to_string())?
    });
    // Keep the in-progress read alive when a heartbeat or data frame is sent.
    let mut heartbeat = interval(HEARTBEAT);
    let mut until = None;
    let mut drained = false;
    let mut result = None;
    'read: loop {
        let next = timeout(FRAME_TIMEOUT, read_frame::<_, JobControl>(&mut reader));
        tokio::pin!(next);
        loop {
            let event = tokio::select! {
                biased;
                _=shutdown.changed(),if until.is_none()=>{stop.store(true,Ordering::Release);until=Some(Instant::now()+DRAIN_TIMEOUT);continue;}
                input=&mut next=>match input {
                    Ok(Ok(Some(JobControl::Heartbeat)))=>continue 'read,
                    Ok(Ok(Some(JobControl::Cancel{job_id:id}))) if id==job_id=>{
                        stop.store(true,Ordering::Release);
                        until.get_or_insert_with(||Instant::now()+DRAIN_TIMEOUT);
                        send(&mut writer,&JobEvent::CancelAck{job_id}).await?;
                        continue 'read;
                    },
                    _=>return Ok(()),
                },
                _=heartbeat.tick()=>{
                    if until.is_some_and(|t|Instant::now()>t){return send(&mut writer,&reject("Cancellation drain timed out, worker remains reserved")).await}
                    JobEvent::Heartbeat
                }
                done=&mut worker,if result.is_none()=>{result=Some(done.unwrap_or_else(|e|Err(e.to_string())));continue;}
                data=events.recv(),if !drained=>match data{Some(frame)=>frame,None=>{drained=true;continue;}},
                _=std::future::ready(()),if drained && result.is_some()=>break 'read,
            };
            if until.is_none() || matches!(event, JobEvent::Heartbeat) {
                send(&mut writer, &event).await?;
            }
        }
    }
    let terminal = match result.unwrap() {
        done if stop.load(Ordering::Acquire) => JobEvent::BacktestCanceled {
            job_id,
            partial: done.ok().and_then(|(_, diag)| diag.partial),
        },
        Ok((code, diagnostics)) => JobEvent::Finished {
            job_id,
            code,
            error: diagnostics.error,
        },
        Err(error) => reject(&error.chars().take(8192).collect::<String>()),
    };
    drop(guard);
    send(&mut writer, &terminal).await
}
struct CancelOnDrop(Arc<AtomicBool>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

struct ChunkWriter<'a> {
    tx: &'a mpsc::Sender<JobEvent>,
    job_id: u64,
    kind: StreamKind,
    seq: u64,
    total_bytes: u64,
    hash: Sha256,
    buf: Vec<u8>,
    stop: &'a AtomicBool,
}
impl<'a> ChunkWriter<'a> {
    fn new(
        tx: &'a mpsc::Sender<JobEvent>,
        job_id: u64,
        kind: StreamKind,
        stop: &'a AtomicBool,
    ) -> Self {
        Self {
            tx,
            job_id,
            kind,
            seq: 0,
            total_bytes: 0,
            hash: Sha256::new(),
            buf: Vec::with_capacity(CHUNK_BYTES),
            stop,
        }
    }
    fn finish(mut self) -> io::Result<()> {
        self.flush()?;
        self.tx
            .blocking_send(JobEvent::End {
                job_id: self.job_id,
                kind: self.kind,
                seq: self.seq,
                total_bytes: self.total_bytes,
                sha256: format!("{:x}", self.hash.finalize()),
            })
            .map_err(io::Error::other)
    }
}
impl Write for ChunkWriter<'_> {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        if self.stop.load(Ordering::Acquire) {
            return Err(io::Error::other("Job canceled"));
        }
        let n = input.len().min(CHUNK_BYTES - self.buf.len());
        self.buf.extend_from_slice(&input[..n]);
        if self.buf.len() == CHUNK_BYTES {
            self.flush()?;
        }
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        self.hash.update(&self.buf);
        self.total_bytes += self.buf.len() as u64;
        let data = std::mem::replace(&mut self.buf, Vec::with_capacity(CHUNK_BYTES));
        self.tx
            .blocking_send(JobEvent::Chunk {
                job_id: self.job_id,
                kind: self.kind,
                seq: self.seq,
                data,
            })
            .map_err(io::Error::other)?;
        self.seq += 1;
        Ok(())
    }
}
