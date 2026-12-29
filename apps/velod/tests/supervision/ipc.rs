use super::*;
use crate::reporting::Reporter;
use velo_command::ipc::Endpoint;

async fn exercise(send_ok: bool) {
    let reporter = Reporter::start().unwrap();
    let environment = Environment::Paper;
    let endpoint = Endpoint::with_namespace(
        environment,
        &format!("exit-{}-{send_ok}", std::process::id()),
    )
    .unwrap();
    let mut listener = LocalListener::bind(&endpoint).unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    if send_ok {
        tx.send(Ok(())).unwrap();
    }
    drop(tx);
    let info: DaemonInfo = serde_json::from_value(serde_json::json!({
        "pid": std::process::id(), "environment": environment,
        "execute_enabled": false, "offline": true, "book_feed": "l2Book"
    }))
    .unwrap();
    let run = run_with_node_exit(
        &mut listener,
        environment,
        std::future::pending(),
        LocalBackend::OfflinePaperFixture,
        reporter.sender(),
        info,
        Some(rx),
    );
    let result = timeout(Duration::from_secs(3), run)
        .await
        .expect("IPC still accepting");
    assert!(result.is_err(), "unexpected service success");
}

#[tokio::test]
async fn closed_exit_channel() {
    tokio::task::LocalSet::new()
        .run_until(exercise(false))
        .await;
}

#[tokio::test]
async fn unexpected_ok() {
    tokio::task::LocalSet::new().run_until(exercise(true)).await;
}

#[cfg(debug_assertions)]
#[test]
fn host_failure_bounds_ipc_with_stalled_resume() {
    stalled_resume(false);
}

#[cfg(debug_assertions)]
#[test]
fn followup_ipc_first_error_survives_deadline() {
    stalled_resume(true);
}

#[cfg(debug_assertions)]
fn stalled_resume(prior_deadline: bool) {
    use nautilus_model::identifiers::{AccountId, TraderId};
    use velo_command::ipc::connect;
    use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = LiveNodeHost::build_offline_live_for_test(
        TraderId::from("TRADER-TEST"),
        velo_venues::HyperliquidAdapter::venue_id(),
        AccountId::from("HYPERLIQUID-001"),
        false,
        Some(&path),
        None,
        None,
        false,
        None,
        None,
        None,
    )
    .unwrap();
    let gate = host.ctx.execution.risk_gate.clone();
    gate.on_equity_update(100.into());
    gate.set_paused(true, None).unwrap();
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let barrier = std::sync::Mutex::new(Some((entered, wait)));
    gate.on_persistence_for_test(move |p| {
        if p == "resume-before" {
            let (tx, rx) = barrier.lock().unwrap().take().unwrap();
            tx.send(()).unwrap();
            rx.recv_timeout(Duration::from_secs(15)).unwrap();
        }
    });
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&rt, async {
        let reporter = Reporter::start().unwrap();
        let env = Environment::Paper;
        let endpoint = Endpoint::with_namespace(env,&format!("stalled-resume-{}",std::process::id())).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (tx,rx) = mpsc::unbounded_channel();
        let backend = LocalBackend::Live { state: new_shared_live_state(host.ctx.clone(), true, None) };
        let info = serde_json::from_value(serde_json::json!({
            "pid":std::process::id(), "environment":env, "execute_enabled":false, "offline":true, "book_feed":"l2Book"
        })).unwrap();
        let reports = reporter.sender();
        let task = tokio::task::spawn_local(async move {
            run_with_node_exit(&mut listener,env,std::future::pending(),backend,reports,info,Some(rx)).await
        });
        let mut stream = connect(&endpoint).await.unwrap();
        write_frame(&mut stream,&IpcRequest::Command(Request {command: Command::Resume,instrument:None,project_scoped:false})).await.unwrap();
        timeout(Duration::from_secs(5),reached).await.unwrap().unwrap();
        tokio::time::pause();
        if prior_deadline {
            // Model the node consuming 24s of the existing service budget.
            let _deadline = gate.live_drain_deadline();
            tokio::time::advance(Duration::from_secs(24)).await;
        }
        tx.send(Err(anyhow::anyhow!("injected host failure"))).unwrap();
        while !gate.reconcile_blocking() { tokio::task::yield_now().await; }
        tokio::time::advance(Duration::from_secs(if prior_deadline { 7 } else { 120 })).await;
        tokio::task::yield_now().await;
        let exited = task.is_finished();
        release.send(()).unwrap();
        assert!(exited, "IPC still waiting on blocked resume past the deadline");
        let error = task.await.unwrap().unwrap_err();
        if prior_deadline {
            assert!(error.to_string().contains("injected host failure"), "lost first error: {error}");
        }
    });
    drop(rt);
    assert!(velod::RiskConfigStore::new(path).load().unwrap().paused);
}

use std::{cell::Cell, path::Path, sync::mpsc as sync};
use tokio::{io::DuplexStream, runtime::Builder, sync::oneshot, task::LocalSet};
use velod::{
    RiskConfigStore,
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost},
    risk_guard::{ProposedRiskOrder, VeloRiskGuard},
};

fn offline(path: &Path) -> LiveNodeHost {
    LiveNodeHost::build_offline_live_for_test(
        "TRADER-TEST".into(),
        velo_venues::HyperliquidAdapter::venue_id(),
        "HYPERLIQUID-001".into(),
        false,
        Some(path),
        None,
        None,
        false,
        None,
        None,
        None,
    )
    .unwrap()
}

fn info() -> DaemonInfo {
    serde_json::from_value(serde_json::json!({
        "pid": std::process::id(), "environment": Environment::Paper,
        "execute_enabled": false, "offline": true, "book_feed": "l2Book"
    }))
    .unwrap()
}

// Only exercise the local risk projection. No order goes to an execution client.
fn blocked(gate: &VeloRiskGuard) -> bool {
    gate.set_reconcile_blocking(false);
    let mut order = ProposedRiskOrder {
        client_order_id: "IPC-OPEN".into(),
        instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
        strategy_id: None,
        side: nautilus_model::enums::OrderSide::Buy,
        price: nautilus_model::types::Price::from("100"),
        quantity: 1.into(),
        reduce_only: false,
        notional: Some(100.into()),
        is_resting_limit: true,
    };
    let denied = gate.admit(std::slice::from_ref(&order)).is_err();
    gate.release(&order.client_order_id);
    order.reduce_only = true;
    gate.admit(std::slice::from_ref(&order)).unwrap();
    gate.release(&order.client_order_id);
    gate.admit_cancel(1).unwrap();
    denied
}

struct Connections(mpsc::UnboundedReceiver<io::Result<DuplexStream>>);
impl IpcListener for Connections {
    type Stream = DuplexStream;
    async fn accept(&mut self) -> io::Result<DuplexStream> {
        self.0.recv().await.unwrap()
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Stop {
    AcceptError,
    SignalError,
    HostError,
    Both,
    Requested,
    ClosedHost,
    HostOk,
}

type PendingSignals = (
    Option<mpsc::UnboundedSender<anyhow::Result<()>>>,
    Option<oneshot::Sender<io::Result<()>>>,
);

impl Stop {
    fn trigger(
        self,
        exit: mpsc::UnboundedSender<anyhow::Result<()>>,
        shutdown: oneshot::Sender<io::Result<()>>,
    ) -> PendingSignals {
        if matches!(self, Self::HostError | Self::Both) {
            exit.send(Err(anyhow::anyhow!("host failed"))).unwrap();
        } else if self == Self::HostOk {
            exit.send(Ok(())).unwrap();
        }
        let mut pending = Some(shutdown);
        if matches!(self, Self::Requested | Self::Both | Self::SignalError) {
            let result = if self == Self::SignalError {
                Err(io::Error::other("signal failed"))
            } else {
                Ok(())
            };
            pending.take().unwrap().send(result).unwrap();
        }
        ((self != Self::ClosedHost).then_some(exit), pending)
    }

    fn check(self, result: io::Result<()>) {
        let expected = match self {
            Self::Requested => return result.unwrap(),
            Self::HostError | Self::Both => "host failed",
            Self::SignalError => "signal failed",
            Self::AcceptError => "accept failed",
            Self::ClosedHost => "exit channel closed",
            Self::HostOk => "exited unexpectedly",
        };
        let error = result.unwrap_err();
        assert!(
            error.to_string().contains(expected),
            "{self:?} lost cause: {error}"
        );
    }
}

#[cfg(debug_assertions)]
fn resume_at_exit(stop: Stop) {
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let marker = path.with_extension("resume-pending");
    let store = RiskConfigStore::new(&path);
    let host = offline(&path);
    let gate = host.ctx.risk_gate();
    gate.on_equity_update(100.into());
    gate.set_paused(true, None).unwrap();
    let (entered, reached) = oneshot::channel();
    let (release, wait) = sync::channel();
    let hook = std::sync::Mutex::new(Some((entered, wait)));
    gate.on_persistence_for_test(move |p| {
        if p == "resume-before" {
            let (tx, rx) = hook.lock().unwrap().take().unwrap();
            tx.send(()).unwrap();
            rx.recv_timeout(Duration::from_secs(15)).unwrap();
        }
    });
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let observed = LocalSet::new().block_on(&rt, async {
        let reporter = Reporter::start().unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(5))
            .await
            .unwrap();
        hosted.arm_unexpected_exit();
        let (tx, rx) = mpsc::unbounded_channel();
        let mut listener = Connections(rx);
        let (mut client, server) = tokio::io::duplex(1);
        tx.send(Ok(server)).unwrap();
        let (exit, events) = mpsc::unbounded_channel();
        let (signal, shutdown) = oneshot::channel();
        let mut ipc = Box::pin(run_with_node_exit(
            &mut listener,
            Environment::Paper,
            async { shutdown.await.unwrap() },
            LocalBackend::Live {
                state: new_shared_live_state(ctx, true, None),
            },
            reporter.sender(),
            info(),
            Some(events),
        ));
        tokio::select! {
            result = &mut ipc => panic!("premature exit: {result:?}"),
            () = async {
                write_frame(&mut client, &IpcRequest::Command(Request {
                    command: Command::Resume, instrument: None, project_scoped:false,
                })).await.unwrap();
                reached.await.unwrap();
            } => {}
        }
        assert!(marker.exists());
        // Keep unrelated senders alive. Deliver signals before polling IPC,
        // so even simultaneous arrivals have a deterministic priority.
        let _held = stop.trigger(exit, signal);
        if stop == Stop::AcceptError {
            tx.send(Err(io::Error::other("accept failed"))).unwrap();
        }
        assert!(futures::poll!(&mut ipc).is_pending());
        let fenced = gate.reconcile_blocking();
        release.send(()).unwrap();
        // The first header byte proves the command completed. The remaining
        // bytes cannot fit, so the real connection permit is still held.
        let first = client.read_u8().await.unwrap();
        assert!(futures::poll!(&mut ipc).is_pending());
        let denied = blocked(&gate);
        let header = [first];
        let mut replay = header.as_slice().chain(&mut client);
        let reply: Reply = read_frame(&mut replay).await.unwrap().unwrap();
        let code = match reply {
            Reply::CommandError { error } => error.code,
            Reply::CommandResult { .. } => "OK".to_owned(),
            _ => panic!("unexpected reply"),
        };
        let result = ipc.await;
        // Mirror main's late fallback. Dirty on the original wallet must not
        // mask a lost operator pause when changing checkpoint scopes.
        if result.is_err() {
            gate.fail_live_session();
        }
        stop.check(result);
        let observed = (
            fenced,
            denied,
            marker.exists(),
            gate.config().paused,
            store.load().unwrap().paused,
            code,
        );
        hosted.stop_and_dispose().await.unwrap();
        observed
    });
    let clean = store.load_checkpoint().unwrap().unwrap().clean_shutdown;
    let mut restarts = Vec::new();
    for scope in [None, Some("other-wallet"), None] {
        let mut config = RiskConfigStore::new(&path);
        if let Some(scope) = scope {
            config.scope_checkpoint(scope).unwrap();
        }
        let gate = VeloRiskGuard::with_store(Arc::new(config), None).unwrap();
        gate.on_equity_update(100.into());
        restarts.push((gate.config().paused, blocked(&gate)));
        gate.flush_risk_state().unwrap();
    }
    assert_eq!(
        observed,
        (true, true, true, true, true, "resume_superseded".into()),
        "{stop:?}: fence, admission denied, veto, memory, disk, reply. clean={clean} restarts={restarts:?}"
    );
    assert_eq!(restarts, [(true, true); 3]);
    assert_eq!(clean, stop == Stop::Requested);
}

#[cfg(debug_assertions)]
macro_rules! resume_cases {
    ($($name:ident: $stop:ident),*) => {$(
        #[test] fn $name() {resume_at_exit(Stop::$stop);}
    )*};
}

#[cfg(debug_assertions)]
resume_cases! {
    followup_ipc_accept_error: AcceptError,
    followup_ipc_signal_error: SignalError,
    followup_ipc_host_error_control: HostError,
    followup_ipc_requested_stop: Requested,
    followup_ipc_exit_channel_closed: ClosedHost,
    followup_ipc_exit_ok: HostOk,
    followup_ipc_simultaneous_host_and_shutdown: Both
}

// Pause the history-open worker before it can take its job. No history
// writer or strategy implementation is substituted. The offline host
// has its own exit guard. Only the IPC notification is injected.
fn during_history(stop: Stop) {
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = offline(&path);
    let gate = host.ctx.risk_gate();
    gate.on_equity_update(100.into());
    let (entered, mut reached) = oneshot::channel();
    let (release, wait) = sync::channel();
    let mut release = Some(release);
    let barrier = Arc::new(std::sync::Mutex::new(
        None::<(oneshot::Sender<()>, sync::Receiver<()>)>,
    ));
    let hook = barrier.clone();
    let rt = Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            let first = hook.lock().unwrap().take();
            if let Some((entered, wait)) = first {
                entered.send(()).unwrap();
                let _ = wait.recv_timeout(Duration::from_secs(15));
            }
        })
        .build()
        .unwrap();
    let endpoint = Endpoint::with_namespace(
        Environment::Paper,
        &format!("history-{}", std::process::id()),
    )
    .unwrap();
    let listener = {
        let _entered = rt.enter();
        LocalListener::bind(&endpoint).unwrap()
    };
    let mut service = VeloRiskGuard::own_checkpoint_writers(rt, listener);
    let (rt, listener) = service.parts();
    // Keep an actual write to a temporary history file in flight across
    // IPC return and Runtime::drop. A second blocking worker may legally
    // take the queued open when the checkpoint finalizer starts.
    let history_path = dir.path().join("strategy-runs.json");
    let (writing, active) = sync::channel();
    let (complete, resume) = sync::channel();
    let writer = rt.spawn_blocking(move || {
        let history =
            velo_storage::run_history::RunHistory::open(history_path, "ipc-fixture").unwrap();
        writing.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(20)).unwrap();
        history.save().unwrap();
    });
    active.recv_timeout(Duration::from_secs(5)).unwrap();
    let observations = LocalSet::new().block_on(rt, async {
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(5))
            .await
            .unwrap();
        hosted.arm_unexpected_exit();
        let reporter = Reporter::start().unwrap();
        let (exit, events) = mpsc::unbounded_channel();
        let (signal, shutdown) = oneshot::channel();
        let consumed = Cell::new(0);
        let mut ipc = Box::pin(run_with_node_exit(
            listener,
            Environment::Paper,
            async {
                let result = shutdown.await.unwrap();
                consumed.set(consumed.get() + 1);
                result
            },
            LocalBackend::Live {
                state: new_shared_live_state(ctx, true, None),
            },
            reporter.sender(),
            info(),
            Some(events),
        ));
        *barrier.lock().unwrap() = Some((entered, wait));
        assert!(matches!(
            reached.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(futures::poll!(&mut ipc).is_pending());
        reached.await.unwrap();
        tokio::time::pause();
        let start = Instant::now();
        if matches!(stop, Stop::Both | Stop::HostError) {
            // A failing hosted node already started the common deadline.
            assert_eq!(gate.live_drain_deadline(), start + Duration::from_secs(30));
        }
        let _pending = stop.trigger(exit, signal);
        let mut result = futures::poll!(&mut ipc);
        let immediate = result.is_ready();
        let fenced = blocked(&gate);
        let mut ready = Vec::new();
        for seconds in [31, 89] {
            if result.is_pending() {
                tokio::time::advance(Duration::from_secs(seconds)).await;
                result = futures::poll!(&mut ipc);
            }
            ready.push(result.is_ready());
        }
        let calls = consumed.get();
        tokio::time::resume();
        let result = match result {
            Poll::Ready(outcome) => outcome,
            Poll::Pending => {
                // Let the broken implementation finish so the failure reports
                // the actual late result, without a wall-clock race.
                release.take().unwrap().send(()).unwrap();
                ipc.await
            }
        };
        if result.is_err() {
            gate.fail_live_session();
        }
        let terminal = hosted.stop_and_dispose().await;
        (immediate, fenced, ready, calls, result, terminal)
    });
    let (immediate, fenced, ready, calls, result, terminal) = observations;
    if let Some(release) = release {
        release.send(()).unwrap();
        // Runtime cancellation begins before the old worker is released.
        let (guard, dropped) = sync::channel::<()>();
        rt.spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        let closing = std::thread::spawn(move || service.shutdown());
        let probe = Builder::new_current_thread().enable_all().build().unwrap();
        let _entered = probe.enter();
        assert_eq!(
            dropped.recv_timeout(Duration::from_secs(5)),
            Err(sync::RecvTimeoutError::Disconnected)
        );
        assert!(LocalListener::bind(&endpoint).is_err());
        assert!(!closing.is_finished());
        complete.send(()).unwrap();
        closing.join().unwrap().unwrap();
        probe.block_on(writer).unwrap();
        let _rebound = LocalListener::bind(&endpoint).unwrap();
    } else {
        complete.send(()).unwrap();
        rt.block_on(writer).unwrap();
        service.shutdown().unwrap();
    }
    let store = Arc::new(RiskConfigStore::new(path));
    let clean = store.load_checkpoint().unwrap().unwrap().clean_shutdown;
    assert!(
        immediate && fenced && ready == [true, true],
        "{stop:?}: immediate={immediate} denied={fenced} ready by 31s/120s={ready:?} shutdown calls={calls} IPC={result:?} stop={terminal:?} clean={clean}"
    );
    assert_eq!(
        calls,
        usize::from(matches!(stop, Stop::Requested | Stop::SignalError))
    );
    stop.check(result);
    terminal.unwrap();
    assert_eq!(clean, stop == Stop::Requested);
    let restarted = VeloRiskGuard::with_store(store, None).unwrap();
    restarted.on_equity_update(100.into());
    assert_eq!(blocked(&restarted), !clean);
}

#[test]
fn followup_ipc_history_host_exit() {
    during_history(Stop::HostError);
}

#[test]
fn followup_ipc_history_shutdown() {
    during_history(Stop::Requested);
}

#[test]
fn followup_ipc_history_both() {
    during_history(Stop::Both);
}

#[test]
fn followup_ipc_history_signal_error() {
    during_history(Stop::SignalError);
}

#[test]
fn followup_ipc_history_closed_channel() {
    during_history(Stop::ClosedHost);
}

#[test]
fn followup_ipc_history_unexpected_ok() {
    during_history(Stop::HostOk);
}

// The invalid namespace makes the actual diagnostic history open return
// Err. With one blocking worker, the next job is a deterministic join fence.
fn failed_history(stop: Option<Stop>) {
    let _serial = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let host = offline(&path);
    let gate = host.ctx.risk_gate();
    gate.on_equity_update(100.into());
    let mut ctx = host.ctx.clone();
    ctx.account_id = "HYPERLIQUID-001.history".into();
    assert!(velo_command::ipc::namespace_hash(&ctx.strategy_account_scope()).is_err());
    let rt = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    LocalSet::new().block_on(&rt, async {
        let reporter = Reporter::start().unwrap();
        let (connections, rx) = mpsc::unbounded_channel();
        let mut listener = Connections(rx);
        let (exit, events) = mpsc::unbounded_channel();
        let (signal, shutdown) = oneshot::channel();
        let mut ipc = Box::pin(run_with_node_exit(
            &mut listener,
            Environment::Paper,
            async { shutdown.await.unwrap() },
            LocalBackend::Live {
                state: new_shared_live_state(ctx, true, None),
            },
            reporter.sender(),
            info(),
            Some(events),
        ));
        assert!(futures::poll!(&mut ipc).is_pending());
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        if let Some(stop) = stop {
            let _held = stop.trigger(exit, signal);
            connections
                .send(Err(io::Error::other("accept failed")))
                .unwrap();
            stop.check(ipc.await);
        } else {
            drop(ipc);
        }
        assert!(
            blocked(&gate),
            "failed initialization or cancellation left admission open"
        );
        gate.finish_live_session(true, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            !RiskConfigStore::new(path)
                .load_checkpoint()
                .unwrap()
                .unwrap()
                .clean_shutdown
        );
    });
}

#[test]
fn followup_ipc_failed_history_and_both_notifications() {
    failed_history(Some(Stop::Both));
}

#[test]
fn followup_ipc_failed_history_still_observes_accept_error() {
    failed_history(Some(Stop::AcceptError));
}

#[test]
fn followup_ipc_cancel_pending_history() {
    failed_history(None);
}
