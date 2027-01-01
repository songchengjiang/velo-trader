// SPDX-License-Identifier: LGPL-3.0-or-later
//! Local historical job listener.
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io::{self, Write},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWrite,
    sync::{Semaphore, mpsc, watch},
    task::JoinSet,
    time::{Instant, interval, timeout, timeout_at},
};
use velo_command::{
    ipc::{Endpoint, LocalConnection, LocalListener, read_frame, write_frame},
    jobs::*,
    protocol::{CommandError, ControlRequest, DaemonInfo, Environment, IpcRequest, Reply},
};

const EXPORT_QUEUE: usize = 8;
pub fn run(idle_secs: u64, max_jobs: usize, memory_limit_mib: Option<usize>) -> io::Result<()> {
    // Probe RAM/cgroup limits once, before entering the IPC event loop.
    let workers = Arc::new(velo_backtest::WorkerBudget::for_host_with_memory_limit_mib(
        max_jobs,
        memory_limit_mib,
    ));
    let state = service_state(workers, DRAIN_TIMEOUT);
    run_service(&state, serve(idle_secs, state.clone()))
}

fn run_service(state: &State, service: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = rt.block_on(tokio::task::LocalSet::new().run_until(service));
    // Blocking workers can outlive their sessions, even on a drain error.
    // Never start a second grace period when tearing down the runtime.
    let remaining = state.shutdown.borrow().map_or(Duration::ZERO, |deadline| {
        deadline.saturating_duration_since(Instant::now())
    });
    rt.shutdown_timeout(remaining);
    result
}
// Limit disconnected workers as well as open pipes. A session with any
// active job is pinned. Only idle sessions compete for rotation, in order
// of last completion. Inside a session the last 256 terminal IDs are kept.
const MAX_ACTIVE: usize = 64;
const MAX_SESSIONS: usize = 256;
const HISTORY_PER_SESSION: usize = 256;

#[derive(Default, Debug)]
struct SessionHistory {
    active: HashSet<u64>,
    finished: VecDeque<u64>,
}

#[derive(Default, Debug)]
struct JobHistory {
    sessions: HashMap<String, SessionHistory>,
    idle: VecDeque<String>,
    active: usize,
}

#[derive(Debug)]
struct JobTicket {
    history: Arc<Mutex<JobHistory>>,
    session: String,
    id: u64,
}

impl JobTicket {
    // No await between checking the key, reserving resources and publishing
    // admission. Refusal must neither consume an ID nor evict an idle session.
    fn admit<T>(
        history: &Arc<Mutex<JobHistory>>,
        session: &str,
        id: u64,
        reserve: impl FnOnce() -> Result<T, String>,
    ) -> Result<(Arc<Self>, T), String> {
        let mut jobs = history.lock().unwrap();
        if let Some(s) = jobs.sessions.get(session)
            && (s.active.contains(&id) || s.finished.contains(&id))
        {
            return Err("Duplicate backtest request".into());
        }
        if jobs.active >= MAX_ACTIVE {
            return Err("Backtest active job capacity exhausted".into());
        }
        let lease = reserve()?;
        if !jobs.sessions.contains_key(session) && jobs.sessions.len() == MAX_SESSIONS {
            // MAX_SESSIONS > MAX_ACTIVE guarantees an idle victim.
            let oldest = jobs.idle.pop_front().expect("idle session");
            jobs.sessions.remove(&oldest);
        }
        jobs.idle.retain(|name| name != session);
        jobs.sessions
            .entry(session.into())
            .or_default()
            .active
            .insert(id);
        jobs.active += 1;
        Ok((
            Arc::new(Self {
                history: history.clone(),
                session: session.into(),
                id,
            }),
            lease,
        ))
    }
}

impl Drop for JobTicket {
    fn drop(&mut self) {
        // Last owner wins even after EOF, failed Accepted/terminal write,
        // detached blocking work, cancellation, timeout, or worker panic.
        let mut jobs = self.history.lock().unwrap();
        let s = jobs.sessions.get_mut(&self.session).unwrap();
        s.active.remove(&self.id);
        if s.finished.len() == HISTORY_PER_SESSION {
            s.finished.pop_front();
        }
        s.finished.push_back(self.id);
        if s.active.is_empty() {
            jobs.idle.push_back(self.session.clone());
        }
        jobs.active -= 1;
    }
}

struct State {
    #[cfg(test)]
    test_log_sink: Option<velo_ts_runtime::LogSink>,
    info: DaemonInfo,
    shutdown: watch::Sender<Option<Instant>>,
    drain_timeout: Duration,
    permits: Arc<Semaphore>,
    workers: Arc<velo_backtest::WorkerBudget>,
    history: Arc<Mutex<JobHistory>>,
}
impl State {
    // The single-threaded listener and its sessions share the first deadline.
    fn begin_shutdown(&self) -> Instant {
        if let Some(deadline) = *self.shutdown.borrow() {
            return deadline;
        }
        let deadline = Instant::now() + self.drain_timeout;
        self.shutdown.send_replace(Some(deadline));
        deadline
    }
}
fn service_state(workers: Arc<velo_backtest::WorkerBudget>, drain_timeout: Duration) -> Rc<State> {
    let job_slots = workers.job_slots();
    Rc::new(State {
        #[cfg(test)]
        test_log_sink: None,
        info: DaemonInfo {
            daemon_kind: velo_command::protocol::DaemonKind::Velot,
            active_jobs: Some(0),
            daemon_version: env!("CARGO_PKG_VERSION").into(),
            ipc_schema_version: velo_command::protocol::IPC_SCHEMA_VERSION,
            engine_parity_version: velo_command::protocol::ENGINE_PARITY_VERSION,
            sdk_version: velo_command::sdk_assets::SDK_VERSION.into(),
            sdk_sha256: velo_command::sdk_assets::SDK_SHA256.clone(),
            server_instance_id: Some(nautilus_core::UUID4::new().to_string()),
            capabilities: vec![CAPABILITY.into(), CAPABILITY_V2.into()],
            pid: std::process::id(),
            environment: Environment::Backtest,
            execute_enabled: false,
            offline: true,
            book_feed: "historical".into(),
            log_path: std::env::var_os("VELO_DAEMON_LOG_PATH")
                .as_deref()
                .and_then(velo_command::protocol::lossy_log_path),
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            perp_dexes: None,
            ws_action_inflight: None,
            dms_timeout_secs: None,
        },
        shutdown: watch::channel(None).0,
        drain_timeout,
        permits: Arc::new(Semaphore::new(job_slots)),
        workers,
        history: Arc::default(),
    })
}
async fn serve(idle_secs: u64, state: Rc<State>) -> io::Result<()> {
    let listener = LocalListener::bind(&Endpoint::velot()?)?;
    serve_until(idle_secs, listener, state, shutdown_signal()).await
}

pub(crate) async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            event = terminate.recv() => event.ok_or_else(|| io::Error::other("SIGTERM listener closed")),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

async fn serve_until(
    idle_secs: u64,
    mut listener: LocalListener,
    state: Rc<State>,
    signal: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let job_slots = state.workers.job_slots();
    let mut shutting_down = state.shutdown.subscribe();
    let mut connections = JoinSet::new();
    let mut last = Instant::now();
    let mut tick = interval(Duration::from_secs(1));
    tokio::pin!(signal);
    let result = loop {
        tokio::select! {
            biased;
            result = &mut signal => break result,
            _ = shutting_down.changed() => break Ok(()),
            _=tick.tick()=>{
                if !connections.is_empty() || state.permits.available_permits()!=job_slots{last=Instant::now();}
                if idle_secs>0 && last.elapsed()>=Duration::from_secs(idle_secs){break Ok(())}
            }
            _=connections.join_next(),if !connections.is_empty()=>{last=Instant::now();}
            conn=listener.accept(),if connections.len()<MAX_ACTIVE=>{
                let stream = match conn {
                    Ok(stream) => stream,
                    Err(err) => break Err(err),
                };
                let shared=state.clone();
                connections.spawn_local(async move{let _=session(stream,shared).await;});
            }
        }
    };
    let deadline = state.begin_shutdown();
    drop(listener);
    timeout_at(deadline, async {
        while connections.join_next().await.is_some() {}
        let _all = state
            .permits
            .clone()
            .acquire_many_owned(job_slots as u32)
            .await;
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Backtest shutdown did not drain"))?;
    result
}
async fn send<W: AsyncWrite + Unpin, T: serde::Serialize>(w: &mut W, msg: &T) -> io::Result<()> {
    timeout(FRAME_TIMEOUT, write_frame(w, msg))
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)
}
async fn session(mut stream: LocalConnection, state: Rc<State>) -> io::Result<()> {
    let mut shutdown = state.shutdown.subscribe();
    // A connection accepted just before shutdown may only be polled now.
    if shutdown.borrow().is_some() {
        return Ok(());
    }
    // The upgrade client queries and retires on one pipe. Recheck at
    // shutdown linearization in case another client just admitted a job.
    let mut probed_idle = false;
    let request = loop {
        let frame = tokio::select! {
            biased;
            _ = shutdown.changed() => return Ok(()),
            result = timeout(FRAME_TIMEOUT, read_frame::<_, IpcRequest>(&mut stream)) =>
                result.map_err(io::Error::other)?.map_err(io::Error::other)?,
        };
        match frame {
            None => return Ok(()),
            Some(IpcRequest::Control(ControlRequest::DaemonInfo)) => {
                let mut info = state.info.clone();
                info.active_jobs = Some(state.history.lock().unwrap().active);
                probed_idle = info.active_jobs == Some(0);
                let reply = Reply::DaemonInfo { info };
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => return Ok(()),
                    result = send(&mut stream, &reply) => result?,
                }
            }
            Some(IpcRequest::Control(ControlRequest::Shutdown)) => {
                if probed_idle && state.history.lock().unwrap().active != 0 {
                    let error = CommandError::new(
                        "daemon_version_mismatch",
                        "velot became busy during upgrade. Retry after active jobs finish.",
                    );
                    return send(&mut stream, &Reply::CommandError { error }).await;
                }
                state.begin_shutdown();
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
    if shutdown.borrow().is_some()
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
    // Even queued requests retain their arguments and a duplex session. Hold
    // its charge through both pipe drain and worker exit (including EOF).
    let (ticket, memory) =
        match JobTicket::admit(&state.history, &request.session_id, job_id, || {
            state
                .workers
                .reserve_session(&request, EXPORT_QUEUE)
                .map(Arc::new)
        }) {
            Ok(admitted) => admitted,
            Err(e) => return send(&mut stream, &reject(&e)).await,
        };
    send(&mut stream, &JobEvent::BacktestAccepted { job_id }).await?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut events) = mpsc::channel(EXPORT_QUEUE);
    let stop = Arc::new(AtomicBool::new(false));
    let guard = CancelOnDrop(stop.clone());
    let job_stop = stop.clone();
    let permits = state.permits.clone();
    let workers = state.workers.clone();
    let worker_memory = memory.clone();
    let worker_ticket = ticket.clone();
    let worker_shutdown = shutdown.clone();
    #[cfg(test)]
    let test_log_sink = state.test_log_sink.clone();
    let mut worker = tokio::task::spawn(async move {
        let admission = permits.acquire_owned();
        tokio::pin!(admission);
        let permit = loop {
            tokio::select! {
                permit=&mut admission=>break permit.map_err(|e|e.to_string())?,
                _=tokio::time::sleep(Duration::from_millis(25))=>if job_stop.load(Ordering::Acquire){return Ok((130,velo_backtest::JobDiagnostics::default()))}
            }
        };
        // A slot may be released before the session polls shutdown.changed().
        if worker_shutdown.borrow().is_some() {
            job_stop.store(true, Ordering::Release);
        }
        if job_stop.load(Ordering::Acquire) {
            return Ok((130, velo_backtest::JobDiagnostics::default()));
        }
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _ticket = worker_ticket;
            let _memory = worker_memory;
            let mut out = ChunkWriter::new(&tx, job_id, StreamKind::Report, &job_stop);
            let mut csv = ChunkWriter::new(&tx, job_id, StreamKind::Trades, &job_stop);
            let mut diagnostics = velo_backtest::JobDiagnostics {
                #[cfg(test)]
                test_log_sink,
                ..Default::default()
            };
            let result = velo_backtest::execute_prepared(
                request.args,
                (&request.cwd, &request.bundles),
                job_stop.clone(),
                &mut out,
                &mut csv,
                &workers,
                &mut diagnostics,
            );
            if !job_stop.load(Ordering::Acquire) {
                if let Some(logs) = diagnostics.logs.take() {
                    diagnostics.exports.push((StreamKind::Logs, logs));
                }
                for (kind, mut file) in diagnostics.exports.drain(..) {
                    let mut writer = ChunkWriter::new(&tx, job_id, kind, &job_stop);
                    io::copy(&mut file, &mut writer)
                        .and_then(|_| writer.finish())
                        .map_err(|e| e.to_string())?;
                }
                csv.finish()
                    .and_then(|()| out.finish())
                    .map_err(|e| e.to_string())?;
            }
            result.map(|code| (code, diagnostics))
        })
        .await
        .map_err(|e| e.to_string())?
    });
    // Keep polling control frames even while a complete data frame is
    // waiting for pipe space. The writer owns the stream, so frames never
    // interleave. A one-shot slot reserves the acknowledgement independently
    // of the bounded bulk queue.
    let (cancel, mut canceled) = tokio::sync::oneshot::channel();
    let controls = read_controls(&mut reader, job_id, &stop, cancel);
    let output = async {
        let mut heartbeat = interval(HEARTBEAT);
        let mut until = None;
        let mut acknowledged = false;
        let mut drained = false;
        let mut result = None;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed(), if until.is_none() => {
                    stop.store(true, Ordering::Release);
                    until = *shutdown.borrow();
                }
                received = &mut canceled, if !acknowledged => {
                    let at = received.map_err(io::Error::other)?;
                    acknowledged = true;
                    until.get_or_insert(at + DRAIN_TIMEOUT);
                    send(&mut writer, &JobEvent::CancelAck { job_id }).await?;
                }
                _ = heartbeat.tick() => {
                    if until.is_some_and(|t| Instant::now() > t) {
                        return send(&mut writer, &reject("Cancellation drain timed out, worker remains reserved")).await;
                    }
                    send(&mut writer, &JobEvent::Heartbeat).await?;
                }
                done = &mut worker, if result.is_none() => {
                    result = Some(done.unwrap_or_else(|e| Err(velo_backtest::JobError::Runtime(e.to_string()))));
                }
                data = events.recv(), if !drained => match data {
                    Some(frame) if until.is_none() => send(&mut writer, &frame).await?,
                    Some(_) => {}
                    None => drained = true,
                },
                _ = std::future::ready(()), if drained && result.is_some() => break,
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
            Err(error) => JobEvent::Finished {
                job_id,
                code: error.exit_code(),
                error: Some(error.to_string().chars().take(8192).collect()),
            },
        };
        send(&mut writer, &terminal).await
    };
    let result = tokio::select! {
        biased;
        _ = controls => Ok(()),
        result = output => result,
    };
    drop(guard);
    result
}

async fn read_controls(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    job_id: u64,
    stop: &AtomicBool,
    cancel: tokio::sync::oneshot::Sender<Instant>,
) {
    let mut signal = Some(cancel);
    loop {
        match timeout(FRAME_TIMEOUT, read_frame::<_, JobControl>(reader)).await {
            Ok(Ok(Some(JobControl::Heartbeat))) => {}
            Ok(Ok(Some(JobControl::Cancel { job_id: id }))) if id == job_id => {
                if let Some(tx) = signal.take() {
                    stop.store(true, Ordering::Release);
                    let _ = tx.send(Instant::now());
                }
            }
            _ => return, // EOF, timed-out partial frame, or invalid control
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_job_budget_limits_execution_until_release() {
        let pool = velo_backtest::WorkerBudget::for_host_with_memory_limit_mib(1, Some(64));
        let state = service_state(Arc::new(pool), DRAIN_TIMEOUT);
        let first = state.permits.try_acquire().unwrap();
        assert!(state.permits.try_acquire().is_err());
        drop(first);
        assert!(state.permits.try_acquire().is_ok());
    }

    fn isolated_service(name: &str) -> (Endpoint, LocalListener, Rc<State>) {
        let endpoint = Endpoint::with_namespace(
            Environment::Backtest,
            &format!("bt-{name}-{}", std::process::id()),
        )
        .unwrap();
        let listener = LocalListener::bind(&endpoint).unwrap();
        let state = service_state(
            Arc::new(velo_backtest::WorkerBudget::for_host(1)),
            DRAIN_TIMEOUT,
        );
        (endpoint, listener, state)
    }

    #[test]
    fn shutdown_shares_one_deadline_with_runtime_teardown() {
        use std::{cell::Cell, sync::mpsc, time::Instant as WallClock};
        let budget = Duration::from_millis(500);
        let state = service_state(Arc::new(velo_backtest::WorkerBudget::for_host(1)), budget);
        let (release, held) = mpsc::channel();
        let (done, released) = mpsc::channel();
        let start = Cell::new(WallClock::now());
        let result = run_service(&state, async {
            let endpoint = Endpoint::with_namespace(
                Environment::Backtest,
                &format!("bt-runtime-{}", std::process::id()),
            )?;
            let listener = LocalListener::bind(&endpoint)?;
            let permit = state.permits.clone().acquire_owned().await.unwrap();
            let (started, ready) = tokio::sync::oneshot::channel();
            tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = held.recv_timeout(Duration::from_secs(5));
                drop(permit);
                let _ = done.send(());
            });
            ready.await.unwrap();
            serve_until(0, listener, state.clone(), async {
                // Service uptime must not consume any of the grace period.
                tokio::time::sleep(budget).await;
                start.set(WallClock::now());
                Ok(())
            })
            .await
        });
        let elapsed = start.get().elapsed();
        release.send(()).unwrap();
        released.recv_timeout(Duration::from_secs(2)).unwrap();
        eprintln!("shutdown through runtime teardown: {elapsed:?} for {budget:?}");
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(
            elapsed >= budget && elapsed < budget + budget * 3 / 4,
            "{elapsed:?}"
        );
        assert_eq!(state.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn upgrade_cannot_cancel_a_job_admitted_after_the_idle_probe() {
        use velo_command::ipc::connect;
        let (endpoint, mut listener, state) = isolated_service("upgrade");
        let probe = async {
            let mut client = connect(&endpoint).await.unwrap();
            send(
                &mut client,
                &IpcRequest::Control(ControlRequest::DaemonInfo),
            )
            .await
            .unwrap();
            let Some(Reply::DaemonInfo { info }) = read_frame(&mut client).await.unwrap() else {
                panic!("missing service info")
            };
            assert_eq!(info.active_jobs, Some(0));
            let _job = JobTicket::admit(&state.history, "race", 1, || Ok(())).unwrap();
            send(&mut client, &IpcRequest::Control(ControlRequest::Shutdown))
                .await
                .unwrap();
            let Some(Reply::CommandError { error }) = read_frame(&mut client).await.unwrap() else {
                panic!("retirement was not refused")
            };
            assert_eq!(error.code, "daemon_version_mismatch");
            assert!(state.shutdown.borrow().is_none());
        };
        let server = async {
            let stream = listener.accept().await.unwrap();
            session(stream, state.clone()).await.unwrap();
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(server, probe);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn shutdown_ack_closes_idle_and_query_connections_without_waiting_for_frame_timeout() {
        use velo_command::ipc::{FrameError, connect};
        let (endpoint, listener, state) = isolated_service("idle");
        let server = serve_until(0, listener, state.clone(), std::future::pending());
        let client = async {
            let info = IpcRequest::Control(ControlRequest::DaemonInfo);
            let mut idle = connect(&endpoint).await.unwrap();
            let mut busy = connect(&endpoint).await.unwrap();
            let mut late = connect(&endpoint).await.unwrap();
            for peer in [&mut idle, &mut busy, &mut late] {
                send(peer, &info).await.unwrap();
                assert!(matches!(
                    read_frame(peer).await.unwrap(),
                    Some(Reply::DaemonInfo { .. })
                ));
            }
            let mut control = connect(&endpoint).await.unwrap();
            let start = Instant::now();
            send(&mut control, &IpcRequest::Control(ControlRequest::Shutdown))
                .await
                .unwrap();
            assert!(matches!(
                read_frame(&mut control).await.unwrap(),
                Some(Reply::ShutdownAck)
            ));
            let _ = send(&mut busy, &info).await;
            let job = JobRequest {
                bundles: vec![],
                server_instance_id: state.info.server_instance_id.clone().unwrap(),
                session_id: "late".into(),
                request_id: 7,
                args: vec!["run".into(), "--help".into()],
                cwd: std::env::current_dir().unwrap(),
            };
            let _ = send(&mut late, &IpcRequest::Backtest(job)).await;
            for peer in [&mut busy, &mut idle, &mut late] {
                match read_frame::<_, Reply>(peer).await {
                    Ok(None) => {}
                    Err(FrameError::Io(e))
                        if matches!(
                            e.kind(),
                            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                        ) => {}
                    other => panic!("expected a closed connection after ShutdownAck: {other:?}"),
                }
            }
            eprintln!(
                "ShutdownAck and idle/query disconnect: {:?}",
                start.elapsed()
            );
        };
        let exercise = async {
            let (result, ()) = tokio::join!(server, client);
            result.unwrap();
            assert!(state.history.lock().unwrap().sessions.is_empty());
        };
        timeout(
            Duration::from_secs(3),
            tokio::task::LocalSet::new().run_until(exercise),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn shutdown_stops_accepting_cancels_queue_and_waits_for_reaping() {
        use velo_command::ipc::connect;
        let (endpoint, listener, state) = isolated_service("drain");
        // A disconnected worker still owns the only slot.
        let reaping = state.permits.clone().acquire_owned().await.unwrap();
        let (signal, received) = tokio::sync::oneshot::channel();
        let server = serve_until(0, listener, state.clone(), async {
            received.await.map_err(io::Error::other)
        });
        let client = async {
            let mut peer = connect(&endpoint).await.unwrap();
            let job = JobRequest {
                bundles: vec![],
                server_instance_id: state.info.server_instance_id.clone().unwrap(),
                session_id: "queued".into(),
                request_id: 1,
                args: vec!["run".into(), "--help".into()],
                cwd: std::env::current_dir().unwrap(),
            };
            send(&mut peer, &IpcRequest::Backtest(job)).await.unwrap();
            assert!(matches!(
                read_frame(&mut peer).await.unwrap(),
                Some(JobEvent::BacktestAccepted { job_id: 1 })
            ));
            signal.send(()).unwrap();
            loop {
                match read_frame(&mut peer).await.unwrap() {
                    Some(JobEvent::Heartbeat) => {}
                    Some(JobEvent::BacktestCanceled {
                        job_id: 1,
                        partial: None,
                    }) => break,
                    event => panic!("unexpected queued result: {event:?}"),
                }
            }
            assert!(state.shutdown.borrow().is_some());
            assert!(connect(&endpoint).await.is_err());
        };
        let exercise = async {
            tokio::pin!(server);
            tokio::select! {
                result = &mut server => panic!("returned with a slot still held: {result:?}"),
                _ = client => {}
            }
            drop(reaping);
            server.await.unwrap();
            assert_eq!(state.history.lock().unwrap().active, 0);
            assert_eq!(state.permits.available_permits(), 1);
        };
        timeout(
            Duration::from_secs(5),
            tokio::task::LocalSet::new().run_until(exercise),
        )
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_does_not_report_a_stuck_slot_as_drained() {
        let (_, listener, state) = isolated_service("stuck");
        let _reaping = state.permits.clone().acquire_owned().await.unwrap();
        let start = Instant::now();
        let err = serve_until(0, listener, state.clone(), std::future::ready(Ok(())))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(start.elapsed() >= DRAIN_TIMEOUT);
        assert!(state.shutdown.borrow().is_some());
        assert_eq!(state.permits.available_permits(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_signals_enter_the_same_drain_in_a_private_child() {
        use tokio::process::Command;
        const READY: &str = "VELO_TEST_BT_SIGNAL_READY";
        if let Some(marker) = std::env::var_os(READY) {
            let (_, listener, state) = isolated_service("signal");
            let mut stopped = state.shutdown.subscribe();
            let slot = state.permits.clone().acquire_owned().await.unwrap();
            let server = serve_until(0, listener, state, shutdown_signal());
            let release = async {
                // join! polls the listener first, installing both handlers.
                std::fs::write(marker, b"ready").unwrap();
                stopped.changed().await.unwrap();
                assert!(stopped.borrow().is_some());
                drop(slot);
            };
            let (result, ()) = tokio::join!(biased; server, release);
            result.unwrap();
            return;
        }
        for signal in ["INT", "TERM"] {
            let dir = tempfile::tempdir().unwrap();
            let ready = dir.path().join("ready");
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "service::tests::unix_signals_enter_the_same_drain_in_a_private_child",
                ])
                .env(READY, &ready)
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            timeout(Duration::from_secs(10), async {
                while !ready.exists() {
                    assert!(child.try_wait().unwrap().is_none());
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let pid = child.id().unwrap().to_string();
                assert!(
                    Command::new("kill")
                        .args(["-s", signal, &pid])
                        .status()
                        .await
                        .unwrap()
                        .success()
                );
                assert!(child.wait().await.unwrap().success());
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn terminal_cancellation_omits_settlement_but_preserves_frame_progress() {
        use velo_command::ipc::connect;
        let dir = tempfile::tempdir().unwrap();
        let endpoint = Endpoint::with_namespace(
            Environment::Backtest,
            &format!("bt-partial-{}", std::process::id()),
        )
        .unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let mut state = service_state(
            Arc::new(velo_backtest::WorkerBudget::for_host(1)),
            DRAIN_TIMEOUT,
        );
        let (progress, mut callbacks) = mpsc::unbounded_channel();
        Rc::get_mut(&mut state).unwrap().test_log_sink =
            Some(velo_ts_runtime::LogSink(Arc::new(move |line| {
                progress.send(line).is_ok()
            })));
        // Warm the actual service and prove that the same fixture fills an
        // order and finishes seven frames before testing both cancel points.
        for (id, callback) in [
            (1, ""),
            (2, "on_stop"),
            (3, "on_order_event"),
            (4, "on_order_event"),
        ] {
            let script = r#"export default {
                on_start(c){c.trade.limit({side:"BUY",amount:"0.01000",price:"102.0"})},
                on_quote(){}, CALLBACK
            }"#
            .replace(
                "CALLBACK",
                &if callback.is_empty() {
                    String::new()
                } else {
                    format!(
                        r#"{callback}(c) {{
                        if (c.query.fills().length === 1) {{
                            c.log("filled");
                            while (true) {{}}
                        }}
                    }}"#
                    )
                },
            );
            velo_command::test_project::write_test_strategy_project(
                dir.path().join("race"),
                script,
            )
            .unwrap();
            let request = IpcRequest::Backtest(JobRequest {
                bundles: vec![velo_command::test_project::bundle(dir.path().join("race"))],
                server_instance_id: state.info.server_instance_id.clone().unwrap(),
                session_id: "partial".into(),
                request_id: id,
                cwd: dir.path().to_owned(),
                args: [
                    "run",
                    "--parquet",
                    concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../../crates/velo-backtest/tests/fixtures/opt_l2.parquet"
                    ),
                    "--funding-catalog",
                    concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../../crates/velo-backtest/tests/fixtures/short-funding"
                    ),
                    "--strategy",
                    "race",
                    "--from",
                    "1704083260000",
                    "--to",
                    "1704083267000",
                    "--chunk-frames",
                    "1",
                    "--submit-latency-ms",
                    "0",
                    "--max-order-notional",
                    "10",
                    "--json",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            });
            let mut peer = connect(&endpoint).await.unwrap();
            let stream = listener.accept().await.unwrap();
            let client = async {
                send(&mut peer, &request).await.unwrap();
                let mut data = Vec::new();
                let mut acknowledged = false;
                loop {
                    let event: JobEvent = read_frame(&mut peer).await.unwrap().unwrap();
                    match event {
                        JobEvent::BacktestAccepted { job_id } if id != 1 => {
                            // Acceptance precedes worker startup. Wait for the fill in the
                            // first frame, or for settlement (on_stop) in the no-partial case.
                            let line = timeout(FRAME_TIMEOUT, callbacks.recv())
                                .await
                                .unwrap_or_else(|_| panic!("job {id} never reached {callback}"))
                                .expect("strategy log channel closed");
                            assert_eq!(line.hook.as_deref(), Some(callback));
                            assert_eq!(line.msg, "filled");
                            if id == 4 {
                                // Shutdown must drain the same running job without a client Cancel.
                                state.begin_shutdown();
                            } else {
                                send(&mut peer, &JobControl::Cancel { job_id })
                                    .await
                                    .unwrap();
                            }
                        }
                        JobEvent::Heartbeat | JobEvent::BacktestAccepted { .. } => {}
                        JobEvent::CancelAck { job_id } if job_id == id && !acknowledged => {
                            acknowledged = true
                        }
                        JobEvent::Chunk { data: chunk, .. } if id == 1 => data.extend(chunk),
                        JobEvent::End { .. } if id == 1 => {}
                        JobEvent::Finished { code: 0, .. } if id == 1 => {
                            let value: serde_json::Value = serde_json::from_slice(&data).unwrap();
                            assert_eq!(value["summary"]["frames"], 7);
                            assert_eq!(value["summary"]["fill_count"], 1);
                            break;
                        }
                        JobEvent::BacktestCanceled { job_id, partial }
                            if (acknowledged || id == 4) && id == job_id =>
                        {
                            if id == 2 {
                                assert!(partial.is_none(), "{partial:?}");
                            } else {
                                let partial = partial.unwrap_or_else(|| {
                                    panic!("job {id} lost first-frame progress after {callback}")
                                });
                                assert_eq!(partial["summary"]["frames"], 1);
                                assert_eq!(partial["summary"]["fill_count"], 1);
                            }
                            break;
                        }
                        _ => panic!("unexpected job event {event:?}"),
                    }
                }
            };
            let (result, ()) = tokio::join!(session(stream, state.clone()), client);
            result.unwrap();
        }
    }

    #[test]
    fn active_tickets_survive_pipe_loss_and_rotation() {
        let history = Arc::default();
        let accept = |s: &str, id| JobTicket::admit(&history, s, id, || Ok(())).map(|r| r.0);
        let pipe = accept("pinned", 1).unwrap();
        let worker = pipe.clone();
        drop(pipe);
        drop(accept("pinned", 2).unwrap());
        for id in 0..=65_536 {
            drop(accept(&id.to_string(), 1).unwrap());
            drop(accept("long", id).unwrap());
        }
        for (s, id) in [("pinned", 1), ("pinned", 2), ("long", 65_536)] {
            assert!(accept(s, id).unwrap_err().contains("Duplicate"));
        }
        let jobs = history.lock().unwrap();
        assert_eq!(jobs.active, 1);
        assert_eq!(jobs.sessions.len(), MAX_SESSIONS);
        assert_eq!(jobs.idle.len(), MAX_SESSIONS - 1);
        assert_eq!(jobs.sessions["long"].finished.len(), HISTORY_PER_SESSION);
        assert!(!jobs.sessions.contains_key("0"));
        drop(jobs);
        drop(worker);
        assert_eq!(history.lock().unwrap().active, 0);
        assert!(accept("pinned", 1).unwrap_err().contains("Duplicate"));
        drop(accept("long", 0).unwrap());
        drop(accept("new", 1).unwrap());
    }

    #[test]
    fn duplicate_precedes_capacity_and_refusal_does_not_consume_an_id() {
        let history = Arc::default();
        let accept = |id| JobTicket::admit(&history, "s", id, || Ok(()));
        let tickets: Vec<_> = (1..=MAX_ACTIVE as u64)
            .map(|id| accept(id).unwrap())
            .collect();
        assert!(accept(1).unwrap_err().contains("Duplicate"));
        assert!(accept(0).unwrap_err().contains("capacity"));
        drop(tickets);
        let refused = JobTicket::admit(&history, "s", 0, || Err::<(), _>("memory".into()));
        assert_eq!(refused.unwrap_err(), "memory");
        drop(accept(0).unwrap());
        assert!(accept(0).unwrap_err().contains("Duplicate"));
    }

    #[tokio::test]
    async fn cancel_reaches_worker_while_bulk_frame_cannot_finish() {
        let (mut client, server) = tokio::io::duplex(64);
        let (mut reader, mut writer) = tokio::io::split(server);
        let stopped = AtomicBool::new(false);
        let (cancel, ack) = tokio::sync::oneshot::channel();
        let controls = read_controls(&mut reader, 7, &stopped, cancel);
        let blocked = async {
            send(
                &mut writer,
                &JobEvent::Chunk {
                    job_id: 7,
                    kind: StreamKind::Report,
                    seq: 0,
                    data: vec![42; CHUNK_BYTES],
                },
            )
            .await
            .unwrap()
        };
        let client_control = async {
            use tokio::io::AsyncReadExt;
            client.read_u8().await.unwrap();
            write_frame(&mut client, &JobControl::Cancel { job_id: 7 })
                .await
                .unwrap();
            ack.await.unwrap();
            assert!(stopped.load(Ordering::Acquire));
        };
        tokio::select! {
            _ = controls => panic!("connection closed early"),
            _ = blocked => panic!("bulk frame unexpectedly completed"),
            r = timeout(Duration::from_secs(2), client_control) => r.unwrap(),
        }
    }
}
