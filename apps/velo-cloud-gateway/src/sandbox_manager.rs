// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use crate::{
    auth::{SessionPermit, TenantRegistry},
    config::{GatewayConfig, GatewayLimitsConfig, SandboxRuntimeConfig, TenantRecord},
    metrics::{GatewayMetrics, Wake},
    runtime::{BackendEndpoint, BackendStream, RunningSandbox, SandboxLaunchSpec, SandboxRuntime},
    secrets::{CredentialEnvelopeRef, SecretInjector},
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, Semaphore},
    task::JoinSet,
    time::{sleep, timeout},
};
use velo_command::{
    command::{Command, QueryTarget, StratCmd},
    ipc::{read_frame, write_frame},
    protocol::{
        ControlRequest, DaemonInfo, DaemonKind, Environment, ExchangeResult, IPC_SCHEMA_VERSION,
        IpcRequest, Reply, Request,
    },
    strategy::StrategyState,
};
use velo_remote::{RemoteHandshakeErrorCode as Code, RemoteInstanceState as State};

const PROBE: Duration = Duration::from_secs(2);

pub(crate) struct TenantSlot {
    pub id: String,
    pub env: Environment,
    pub limit: usize,
    pub sessions: Arc<Semaphore>,
    live: bool,
    envelope: Option<String>,
    lifecycle: Mutex<Option<RunningSandbox>>,
    running: AtomicBool,
    active: AtomicU64,
    since: Instant,
    last_active_ms: AtomicU64,
    idle_ms: u64,
    tenant_running: Arc<AtomicU64>,
    metrics: Arc<GatewayMetrics>,
}

impl TenantSlot {
    pub fn new(
        t: &TenantRecord,
        env: Environment,
        cfg: &GatewayConfig,
        tenant_running: Arc<AtomicU64>,
        metrics: Arc<GatewayMetrics>,
    ) -> Self {
        let live = t.live_environments.contains(&env);
        let limit = t
            .max_sessions_per_env
            .unwrap_or(cfg.limits.default_max_sessions_per_env);
        Self {
            id: t.tenant_id.clone(),
            env,
            limit,
            sessions: Arc::new(Semaphore::new(limit)),
            live,
            envelope: t.credential_envelope_ref.clone(),
            lifecycle: Mutex::new(None),
            running: AtomicBool::new(false),
            active: AtomicU64::new(0),
            since: Instant::now(),
            last_active_ms: AtomicU64::new(0),
            idle_ms: if live {
                cfg.idle_policy.live_idle_ms
            } else {
                cfg.idle_policy.paper_or_readonly_idle_ms
            },
            tenant_running,
            metrics,
        }
    }
    fn elapsed_ms(&self) -> u64 {
        self.since.elapsed().as_millis() as u64
    }
    fn touch(&self) {
        self.last_active_ms.fetch_max(self.elapsed_ms(), Release);
    }
    fn idle(&self) -> bool {
        self.running.load(Acquire)
            && self.active.load(Acquire) == 0
            && self.sessions.available_permits() == self.limit
            && self
                .elapsed_ms()
                .saturating_sub(self.last_active_ms.load(Acquire))
                >= self.idle_ms
    }
    fn started(&self) {
        self.touch();
        self.running.store(true, Release);
        self.metrics.active_sandboxes.fetch_add(1, Relaxed);
        if self.tenant_running.fetch_add(1, Relaxed) == 0 {
            self.metrics.active_tenants.fetch_add(1, Relaxed);
        }
    }
    fn stopped(&self) {
        self.running.store(false, Release);
        self.metrics.active_sandboxes.fetch_sub(1, Relaxed);
        if self.tenant_running.fetch_sub(1, Relaxed) == 1 {
            self.metrics.active_tenants.fetch_sub(1, Relaxed);
        }
    }
    fn poll(&self, state: &mut Option<RunningSandbox>) -> io::Result<()> {
        if let Some(sandbox) = state
            && let Some(status) = sandbox.poll_exit()?
        {
            // An explicit client "stop" is also forwarded transparently.
            if !status.success() {
                self.metrics.unexpected_exits.fetch_add(1, Relaxed);
            }
            *state = None;
            self.stopped();
        }
        Ok(())
    }
}

pub(crate) struct BackendSession {
    pub stream: BackendStream,
    pub state: State,
    permit: SessionPermit,
}
impl Drop for BackendSession {
    fn drop(&mut self) {
        let slot = &self.permit.slot;
        slot.touch();
        slot.active.fetch_sub(1, Release);
        slot.metrics.active_connections.fetch_sub(1, Relaxed);
    }
}

pub struct TenantSandboxManager {
    pub(crate) registry: TenantRegistry,
    runtime: SandboxRuntimeConfig,
    limits: GatewayLimitsConfig,
    injector: Arc<dyn SecretInjector>,
}

impl TenantSandboxManager {
    pub(crate) fn new(
        cfg: &GatewayConfig,
        metrics: Arc<GatewayMetrics>,
        injector: Arc<dyn SecretInjector>,
    ) -> Self {
        Self {
            registry: TenantRegistry::new(cfg, metrics),
            runtime: cfg.runtime.clone(),
            limits: cfg.limits.clone(),
            injector,
        }
    }

    pub(crate) async fn acquire_backend(
        &self,
        permit: SessionPermit,
        wake: bool,
    ) -> Result<BackendSession, Code> {
        let slot = &permit.slot;
        // Only this tenant/environment waits for a cold start or a shutdown.
        let mut guard = slot.lifecycle.lock().await;
        slot.poll(&mut guard)
            .map_err(|_| Code::GatewayUnavailable)?;
        let (state, stream) = if let Some(sandbox) = guard.as_ref() {
            let stream = timeout(PROBE, sandbox.endpoint.connect())
                .await
                .map_err(|_| Code::GatewayUnavailable)?
                .map_err(|_| Code::GatewayUnavailable)?;
            (State::Running, stream)
        } else {
            if !wake {
                return Err(Code::InstanceStopped);
            }
            let started = Instant::now();
            let mut starting = None;
            let result = timeout(Duration::from_millis(self.limits.wake_timeout_ms), async {
                let result = self
                    .injector
                    .prepare_injection(
                        &slot.id,
                        slot.env,
                        slot.live,
                        slot.envelope.as_deref().map(CredentialEnvelopeRef),
                    )
                    .await;
                if slot.live {
                    slot.metrics.injection(result.as_ref().err().copied());
                }
                let spec = SandboxLaunchSpec {
                    tenant_id: &slot.id,
                    environment: slot.env,
                    live: slot.live,
                    injection: result.map_err(|e| e.code())?,
                };
                let sandbox = starting.insert(
                    self.runtime
                        .start_sandbox(spec)
                        .await
                        .map_err(|_| Code::GatewayUnavailable)?,
                );
                wait_ready(sandbox, slot)
                    .await
                    .map_err(|_| Code::GatewayUnavailable)
            })
            .await;
            match result {
                Ok(Ok(stream)) => {
                    *guard = starting;
                    slot.started();
                    slot.metrics.wake(Wake::Succeeded, started.elapsed());
                    (State::Woken, stream)
                }
                failure => {
                    let (outcome, code) = match failure {
                        Err(_) => (Wake::Timeout, Code::WakeTimeout),
                        Ok(Err(code)) => (Wake::Failed, code),
                        Ok(Ok(_)) => unreachable!(),
                    };
                    slot.metrics.wake(outcome, started.elapsed());
                    if let Some(mut sandbox) = starting {
                        force_stop(&mut sandbox, slot).await;
                    }
                    return Err(code);
                }
            }
        };
        slot.active.fetch_add(1, Release);
        slot.metrics.active_connections.fetch_add(1, Relaxed);
        drop(guard);
        Ok(BackendSession {
            stream,
            state,
            permit,
        })
    }

    pub(crate) async fn sweep(&self, shutdown: bool) {
        let mut tasks = JoinSet::new();
        for slot in self.registry.slots() {
            if !shutdown && !slot.idle() {
                continue;
            }
            let slot = slot.clone();
            let deadline = Duration::from_millis(self.limits.shutdown_timeout_ms);
            tasks.spawn(async move {
                let mut state = slot.lifecycle.lock().await;
                if !shutdown && !slot.idle() {
                    return;
                }
                if slot.poll(&mut state).is_err() && !shutdown {
                    return;
                }
                let Some(sandbox) = state.as_mut() else {
                    return;
                };
                if !shutdown {
                    match timeout(PROBE, has_active_workload(&sandbox.endpoint, &slot)).await {
                        Ok(Ok(false)) if slot.idle() => {}
                        Ok(Ok(_)) => {
                            slot.touch();
                            return;
                        }
                        _ => {
                            // Unknown workload must never trigger an idle shutdown.
                            slot.metrics.probe_errors.fetch_add(1, Relaxed);
                            return;
                        }
                    }
                }
                let graceful = timeout(deadline, async {
                    let mut conn = sandbox.endpoint.connect().await?;
                    let ack =
                        exchange(&mut conn, IpcRequest::Control(ControlRequest::Shutdown)).await?;
                    if !matches!(ack, Reply::ShutdownAck) {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    drop(conn);
                    sandbox.child.wait().await
                })
                .await;
                if !matches!(graceful, Ok(Ok(status)) if status.success()) {
                    force_stop(sandbox, &slot).await;
                } else if !shutdown {
                    slot.metrics.idle_sleeps.fetch_add(1, Relaxed);
                }
                *state = None;
                slot.stopped();
            });
        }
        while let Some(result) = tasks.join_next().await {
            if result.is_err() {
                eprintln!("sandbox maintenance task failed");
            }
        }
    }
}

async fn force_stop(sandbox: &mut RunningSandbox, slot: &TenantSlot) {
    slot.metrics.forced_stops.fetch_add(1, Relaxed);
    if sandbox.kill_sandbox().await.is_err() {
        eprintln!("sandbox cleanup failed");
    }
}

async fn wait_ready(sandbox: &mut RunningSandbox, slot: &TenantSlot) -> io::Result<BackendStream> {
    let mut delays = [10, 25].into_iter();
    loop {
        if sandbox.poll_exit()?.is_some() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if let Ok(mut conn) = sandbox.endpoint.connect().await {
            let info = daemon_info(&mut conn, slot).await?;
            if !sandbox.matches_pid(info.pid) {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            drop(conn);
            return sandbox.endpoint.connect().await;
        }
        sleep(Duration::from_millis(delays.next().unwrap_or(50))).await;
    }
}

async fn exchange(conn: &mut BackendStream, request: IpcRequest) -> io::Result<Reply> {
    write_frame(conn, &request)
        .await
        .map_err(io::Error::other)?;
    read_frame(conn)
        .await
        .map_err(io::Error::other)?
        .ok_or(io::ErrorKind::UnexpectedEof.into())
}
async fn daemon_info(conn: &mut BackendStream, slot: &TenantSlot) -> io::Result<DaemonInfo> {
    match exchange(conn, IpcRequest::Control(ControlRequest::DaemonInfo)).await? {
        Reply::DaemonInfo { info }
            if info.daemon_kind == DaemonKind::Velod
                && info.environment == slot.env
                && info.ipc_schema_version == IPC_SCHEMA_VERSION
                && info.execute_enabled == slot.live =>
        {
            Ok(info)
        }
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}
async fn query(conn: &mut BackendStream, command: Command) -> io::Result<ExchangeResult> {
    let req = Request {
        command,
        instrument: None,
        project_scoped: false,
    };
    match exchange(conn, IpcRequest::Command(req)).await? {
        Reply::CommandResult { result, .. } => {
            result.exchange.ok_or(io::ErrorKind::InvalidData.into())
        }
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}
fn active_strategy(state: &StrategyState) -> bool {
    matches!(
        state,
        StrategyState::Starting | StrategyState::Running | StrategyState::Paused
    )
}
fn active_twap(status: &str) -> bool {
    ["running", "activated", "active"]
        .iter()
        .any(|s| status.eq_ignore_ascii_case(s))
}

async fn has_active_workload(endpoint: &BackendEndpoint, slot: &TenantSlot) -> io::Result<bool> {
    let mut conn = endpoint.connect().await?;
    let info = daemon_info(&mut conn, slot).await?;
    if info.dms_timeout_secs.unwrap_or(0) > 0 {
        return Ok(true);
    }
    let status = Command::Strat {
        cmd: StratCmd::Status {
            target: None,
            all: false,
            watch: false,
        },
    };
    let ExchangeResult::StrategyRuns(runs) = query(&mut conn, status).await? else {
        return Err(io::ErrorKind::InvalidData.into());
    };
    if runs.iter().any(|r| active_strategy(&r.state)) {
        return Ok(true);
    }
    if info.execute_enabled {
        let twap = Command::Query {
            target: QueryTarget::Twap {
                twap_id: None,
                symbol: None,
            },
        };
        let ExchangeResult::TwapHistory(entries) = query(&mut conn, twap).await? else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        return Ok(entries.iter().any(|row| active_twap(&row.status)));
    }
    Ok(false)
}

#[cfg(test)]
impl TenantSlot {
    pub(crate) async fn crash_owned_child(&self) {
        self.lifecycle
            .lock()
            .await
            .as_mut()
            .unwrap()
            .child
            .kill()
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn workload_states() {
        for state in [
            StrategyState::Starting,
            StrategyState::Running,
            StrategyState::Paused,
        ] {
            assert!(active_strategy(&state));
        }
        for state in [StrategyState::Stopped, StrategyState::Faulted] {
            assert!(!active_strategy(&state));
        }
        for status in ["RUNNING", "Activated", "active"] {
            assert!(active_twap(status));
        }
        for status in ["cancelled", "finished", "inactive"] {
            assert!(!active_twap(status));
        }
    }

    #[tokio::test]
    async fn live_probe_requires_positive_evidence_before_sleep() {
        use serde_json::{Value, json};
        use velo_command::ipc::{Endpoint, LocalListener};
        let mut cfg: GatewayConfig = serde_json::from_str(include_str!(
            "../../../deploy/cloud/gateway-config.example.json"
        ))
        .unwrap();
        let env = Environment::Testnet;
        cfg.tenants[0].allowed_environments = vec![env];
        cfg.tenants[0].live_environments = vec![env];
        let slot = TenantSlot::new(&cfg.tenants[0], env, &cfg, Arc::default(), Arc::default());
        assert_eq!(slot.idle_ms, 7_200_000);
        let name = format!("gw-probe-{}", std::process::id());
        let ipc = Endpoint::with_namespace(env, &name).unwrap();
        let mut listener = LocalListener::bind(&ipc).unwrap();
        let endpoint = BackendEndpoint::Local(ipc);
        for (dms, twap, expected) in [
            (30, None, Some(true)),
            (0, Some("ACTIVATED"), Some(true)),
            (0, Some("finished"), Some(false)),
            (0, None, None),
        ] {
            let daemon = async {
                let (mut peer, request) = {
                    let mut peer = listener.accept().await.unwrap();
                    let request = read_frame::<_, IpcRequest>(&mut peer)
                        .await
                        .unwrap()
                        .unwrap();
                    (peer, request)
                };
                assert!(matches!(
                    request,
                    IpcRequest::Control(ControlRequest::DaemonInfo)
                ));
                write_frame(&mut peer,&json!({"event":"daemon_info","info":{
                    "pid":1,"daemon_kind":"velod","ipc_schema_version":IPC_SCHEMA_VERSION,"environment":"testnet",
                    "offline":false,"book_feed":"l2","execute_enabled":true,"dms_timeout_secs":dms
                }})).await.unwrap();
                if dms != 0 {
                    return;
                }
                for kind in ["strategy_runs", "twap_history"] {
                    let request = read_frame::<_, Value>(&mut peer).await.unwrap().unwrap();
                    let data = if kind == "strategy_runs" {
                        assert_eq!(request["command"]["cmd"]["op"], "status");
                        json!([])
                    } else {
                        let Some(status) = twap else { return };
                        json!([{"twap_id":1,"coin":"BTC","side":"buy","size":"1","executed_size":"0",
                            "executed_notional":"0","minutes":15,"randomize":false,"reduce_only":false,
                            "status":status,"ts_ms":1}])
                    };
                    write_frame(&mut peer,&json!({"event":"command_result","simulated":false,
                        "result":{"command":request["command"],"exchange":{"kind":kind,"data":data}}})).await.unwrap();
                }
            };
            let (result, ()) = tokio::join!(has_active_workload(&endpoint, &slot), daemon);
            assert_eq!(result.ok(), expected, "DMS {dms} TWAP {twap:?}");
        }
    }
}
