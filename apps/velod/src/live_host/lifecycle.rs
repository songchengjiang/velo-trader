use std::{collections::HashSet, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::Duration};

use nautilus_common::msgbus::{self, TypedHandler};
use nautilus_live::node::{LiveNodeHandle, NodeRunMode, NodeState};
use nautilus_model::{events::{AccountState, OrderEventAny}, identifiers::{InstrumentId, StrategyId}, instruments::Instrument, orders::Order, types::Currency};
use tokio::{sync::watch, time::{Instant, timeout}};
use velo_storage::{AuditEvent, AuditRecord};

use crate::manual_desk::MANUAL_DESK_STRATEGY_ID;

use super::{LiveNodeContext, LiveNodeHost, ORDER_EVENT_PATTERN, OrderEventSubscription, compute_effective_reconcile_grace};

const ACCOUNT_EVENT_PATTERN: &str = "events.account.*";

struct AccountEventSubscription(TypedHandler<AccountState>);
impl Drop for AccountEventSubscription {
    fn drop(&mut self) { msgbus::unsubscribe_account_state(ACCOUNT_EVENT_PATTERN.into(), &self.0); }
}

fn subscribe_order_audit_and_equity(ctx: &LiveNodeContext) -> (OrderEventSubscription, AccountEventSubscription) {
    let (audit, risk, cache, acct_id, venue) = (
        ctx.audit_log.clone(), ctx.risk_gate.clone(), std::rc::Rc::clone(&ctx.cache), ctx.account_id, ctx.primary_venue,
    );
    let risk_fill = risk.clone();
    let order_handler = TypedHandler::from(move |event: &OrderEventAny| match event {
        OrderEventAny::Submitted(e) => {
            let (side, qty, price) = cache.borrow().order(&e.client_order_id).map_or_else(
                || ("unknown".to_owned(), "0".to_owned(), None),
                |o| (format!("{:?}", o.order_side()).to_lowercase(), o.quantity().to_string(), o.price().map(|p| p.to_string())),
            );
            audit.record(AuditRecord::now(AuditEvent::OrderSubmitted {
                client_order_id: e.client_order_id.to_string(), instrument_id: e.instrument_id.to_string(),
                side, qty, price, strategy_id: Some(e.strategy_id.to_string()),
            }));
        }
        OrderEventAny::Accepted(e) => audit.record(AuditRecord::now(AuditEvent::OrderAccepted {
            client_order_id: e.client_order_id.to_string(), venue_order_id: e.venue_order_id.to_string(),
            instrument_id: e.instrument_id.to_string(),
        })),
        OrderEventAny::Filled(e) => {
            audit.record(AuditRecord::now(AuditEvent::OrderFilled {
                client_order_id: e.client_order_id.to_string(), venue_order_id: e.venue_order_id.to_string(),
                instrument_id: e.instrument_id.to_string(), last_qty: e.last_qty.to_string(),
                last_px: e.last_px.to_string(), liquidity: Some(format!("{:?}", e.liquidity_side).to_lowercase()),
            }));
            // Portfolio applies fill commissions to Cache synchronously after events.order.* handlers;
            // sample the updated equity on the next LocalSet tick (zero blocking, exact post-fill balance).
            let (c, r) = (std::rc::Rc::clone(&cache), risk_fill.clone());
            tokio::task::spawn_local(async move {
                if let Some(total) = c.borrow().account_for_venue(&venue)
                    .and_then(|a| a.balance(Some(Currency::USDC())).copied())
                    .map(|b| b.total.as_decimal())
                {
                    r.on_equity_update(total);
                }
            });
        }
        OrderEventAny::Canceled(e) => audit.record(AuditRecord::now(AuditEvent::OrderCanceled {
            client_order_id: e.client_order_id.to_string(), instrument_id: e.instrument_id.to_string(), reason: None,
        })),
        OrderEventAny::Rejected(e) => audit.record(AuditRecord::now(AuditEvent::OrderRejected {
            client_order_id: e.client_order_id.to_string(), instrument_id: e.instrument_id.to_string(), reason: e.reason.to_string(),
        })),
        _ => {}
    });
    let account_handler = TypedHandler::from(move |state: &AccountState| {
        if state.account_id == acct_id
            && let Some(bal) = state.balances.iter().find(|b| b.currency == Currency::USDC()).or_else(|| state.balances.first())
        {
            risk.on_equity_update(bal.total.as_decimal());
        }
    });
    msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), order_handler.clone(), None);
    msgbus::subscribe_account_state(ACCOUNT_EVENT_PATTERN.into(), account_handler.clone(), None);
    (OrderEventSubscription(order_handler), AccountEventSubscription(account_handler))
}

pub(super) struct WatcherGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl WatcherGuard {
    pub(super) fn new(handle: tokio::task::JoinHandle<()>) -> Self { Self { handle: Some(handle) } }
    pub(super) async fn finish(&mut self, cancel: &watch::Sender<bool>) {
        let _ = cancel.send(true);
        if let Some(handle) = self.handle.as_mut() {
            let _ = handle.await;
            self.handle = None;
        }
    }
}
impl Drop for WatcherGuard {
    fn drop(&mut self) { if let Some(handle) = self.handle.take() { handle.abort(); } }
}

async fn wait_watcher_cancel(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() && rx.changed().await.is_ok() {}
}
fn is_stopping(state: NodeState) -> bool { matches!(state, NodeState::ShuttingDown | NodeState::Stopped) }

fn claim_new_instruments(ctx: &LiveNodeContext, manual_sid: StrategyId, claimed: &mut HashSet<InstrumentId>) {
    let new_ids: Vec<InstrumentId> = ctx.cache.borrow().instruments(&ctx.primary_venue, None)
        .into_iter().map(Instrument::id).filter(|id| !claimed.contains(id)).collect();
    if !new_ids.is_empty() {
        let mut cache = ctx.cache.borrow_mut();
        for id in new_ids {
            if cache.external_order_claim(&id).is_none() { let _ = cache.register_external_order_claims(manual_sid, &[id]); }
            claimed.insert(id);
        }
    }
}

fn spawn_ready_watcher(
    ready_ctx: LiveNodeContext,
    mut cancel_rx: watch::Receiver<bool>,
    initial_ready_tx: Option<watch::Sender<bool>>,
) -> WatcherGuard {
    WatcherGuard::new(tokio::task::spawn_local(async move {
        let _order_audit_guard = subscribe_order_audit_and_equity(&ready_ctx);
        let (mut changes, manual_sid, mut claimed) = (None, StrategyId::from(MANUAL_DESK_STRATEGY_ID), HashSet::new());
        loop {
            tokio::select! {
                () = wait_watcher_cancel(&mut cancel_rx) => break,
                () = tokio::time::sleep(Duration::from_millis(1)) => {
                    claim_new_instruments(&ready_ctx, manual_sid, &mut claimed);
                    let state = ready_ctx.node_handle.state();
                    if state != NodeState::Running {
                        if is_stopping(state) { break; }
                        continue;
                    }
                    let recovery_lease = ready_ctx.recovery_gate.as_ref().map(|g| (g, g.state().generation));
                    changes = ready_ctx.connection_gate.as_ref().map(velo_venues::OrderGate::subscribe);
                    // Fail-closed: arm reconciliation latch before any `.await` or readiness signal.
                    if ready_ctx.live_execution_enabled {
                        if ready_ctx.adapter.is_some() { ready_ctx.risk_gate.set_reconcile_blocking(true); }
                        if ready_ctx.risk_gate.reconcile_blocking() {
                            *ready_ctx.last_reconcile_error.borrow_mut() = Some("Initial account reconciliation in progress".to_owned());
                        }
                    }
                    ready_ctx.risk_gate.sync_to_risk_engine(&ready_ctx.risk_engine);

                    let mut pending_reconcile = if ready_ctx.live_execution_enabled {
                        let grace = compute_effective_reconcile_grace(ready_ctx.initial_reconcile_grace, ready_ctx.startup_deadline, Instant::now());
                        let mut fut = Box::pin(ready_ctx.reconcile_account_recovery());
                        if grace.is_zero() {
                            Some(fut)
                        } else {
                            let res = tokio::select! {
                                biased;
                                () = wait_watcher_cancel(&mut cancel_rx) => Some(true),
                                _ = &mut fut => None,
                                () = tokio::time::sleep(grace) => Some(false),
                            };
                            match res { Some(true) => break, None => None, Some(false) => Some(fut) }
                        }
                    } else { None };
                    if let Some((gate, generation)) = recovery_lease { gate.open(generation); }
                    if let Some(tx) = &initial_ready_tx { let _ = tx.send(true); }
                    if let Some(fut) = pending_reconcile.take() {
                        let cancelled = tokio::select! { biased; () = wait_watcher_cancel(&mut cancel_rx) => true, _ = fut => false };
                        if cancelled { break; }
                    }
                    // Bounded exponential-backoff recovery retry until reconciliation succeeds.
                    if ready_ctx.live_execution_enabled {
                        let mut backoff = Duration::from_millis(200);
                        while ready_ctx.risk_gate.reconcile_blocking() && !is_stopping(ready_ctx.node_handle.state()) {
                            let cancelled = tokio::select! { biased; () = wait_watcher_cancel(&mut cancel_rx) => true, () = tokio::time::sleep(backoff) => false };
                            if cancelled || is_stopping(ready_ctx.node_handle.state()) { break; }
                            let attempt = tokio::select! { biased; () = wait_watcher_cancel(&mut cancel_rx) => None, res = ready_ctx.reconcile_account_recovery_if_needed() => Some(res) };
                            match attempt { None | Some(Ok(())) => break, Some(Err(_)) => backoff = (backoff * 2).min(Duration::from_secs(2)) }
                        }
                    }
                    break;
                }
            }
        }
        if ready_ctx.live_execution_enabled && ready_ctx.adapter.is_some() {
            tokio::select! { biased; () = wait_watcher_cancel(&mut cancel_rx) => {} () = monitor_live_account(&ready_ctx, changes) => {} }
        } else {
            wait_watcher_cancel(&mut cancel_rx).await;
        }
    }))
}

async fn monitor_live_account(ctx: &LiveNodeContext, changes: Option<watch::Receiver<velo_venues::OrderGateState>>) {
    let (Some(gate), Some(mut changes)) = (ctx.connection_gate.as_ref(), changes) else { return };
    let (mut pending_reconnect_sync, mut retry_at) = (false, Instant::now());
    while ctx.is_running() {
        tokio::select! {
            biased;
            changed = changes.changed() => {
                if changed.is_err() { break; }
                if !ctx.opening_gate.as_ref().is_some_and(|g| g.account_snapshot_current()) {
                    ctx.risk_gate.set_reconcile_blocking(true);
                    pending_reconnect_sync = true;
                    retry_at = Instant::now();
                }
            }
            () = tokio::time::sleep_until(retry_at), if pending_reconnect_sync && gate.state().ready => {
                if !ctx.is_running() { break; }
                if ctx.is_nuke_in_progress() || ctx.reconcile_account_recovery().await.is_err() {
                    retry_at = Instant::now() + Duration::from_secs(2);
                } else {
                    pending_reconnect_sync = false;
                }
            }
        }
    }
}

pub struct HostedLiveNode {
    stop_handle: LiveNodeHandle,
    cancel_watcher: watch::Sender<bool>,
    abort_startup: watch::Sender<bool>,
    initial_ready_rx: watch::Receiver<bool>,
    stopping: Arc<AtomicBool>,
    unexpected_exit_armed: Arc<AtomicBool>,
    node_task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}

impl HostedLiveNode {
    pub fn arm_unexpected_exit(&self) { self.unexpected_exit_armed.store(true, Ordering::Release); }

    async fn join_early_exit(&mut self, msg: &str) -> anyhow::Result<()> {
        if let Some(task) = self.node_task.take() {
            return match task.await {
                Ok(Ok(())) => anyhow::bail!("{msg}"),
                Ok(Err(err)) => Err(err),
                Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
            };
        }
        anyhow::bail!("{msg}")
    }

    pub async fn wait_until_ready(&mut self, ctx: &LiveNodeContext, max_wait: Duration) -> anyhow::Result<()> {
        let deadline = Instant::now() + max_wait;
        loop {
            if self.node_task.as_ref().is_some_and(tokio::task::JoinHandle::is_finished) {
                return self.join_early_exit("LiveNode stopped before reaching Running state").await;
            }
            match ctx.node_handle.state() {
                NodeState::Running => break,
                s if is_stopping(s) => return self.join_early_exit("LiveNode stopped before reaching Running state").await,
                _ => {
                    if Instant::now() >= deadline { anyhow::bail!("Timed out waiting for LiveNode startup"); }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
        while !*self.initial_ready_rx.borrow() {
            if self.node_task.as_ref().is_some_and(tokio::task::JoinHandle::is_finished) {
                return self.join_early_exit("LiveNode stopped during startup reconciliation").await;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() { anyhow::bail!("Timed out waiting for LiveNode startup reconciliation"); }
            match timeout(remaining, self.initial_ready_rx.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => break,
                Err(_) => anyhow::bail!("Timed out waiting for LiveNode startup reconciliation"),
            }
        }
        if self.node_task.as_ref().is_some_and(tokio::task::JoinHandle::is_finished) {
            return self.join_early_exit("LiveNode stopped during startup reconciliation").await;
        }
        if !*self.initial_ready_rx.borrow() {
            return self.join_early_exit("LiveNode stopped before completing startup reconciliation").await;
        }
        if is_stopping(ctx.node_handle.state()) {
            return self.join_early_exit("LiveNode stopped before startup completed").await;
        }
        Ok(())
    }

    pub async fn stop_and_dispose(mut self) -> anyhow::Result<()> {
        self.stopping.store(true, Ordering::Release);
        let _ = self.cancel_watcher.send(true);
        let state = self.stop_handle.state();
        self.stop_handle.stop();
        if matches!(state, NodeState::Idle | NodeState::Starting) { let _ = self.abort_startup.send(true); }
        match self.node_task.take() {
            Some(task) => task.await.map_err(|e| anyhow::anyhow!("LiveNode task failed: {e}"))?,
            None => Ok(()),
        }
    }
}

impl Drop for HostedLiveNode {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        let _ = self.cancel_watcher.send(true);
        let _ = self.abort_startup.send(true);
        self.stop_handle.stop();
        if let Some(task) = self.node_task.take() { task.abort(); }
    }
}
impl Drop for LiveNodeHost {
    fn drop(&mut self) { self.node.dispose(); }
}

impl LiveNodeHost {
    #[must_use]
    pub fn spawn_hosted(
        mut self,
        unexpected_exit: Option<tokio::sync::mpsc::UnboundedSender<anyhow::Result<()>>>,
    ) -> (LiveNodeContext, HostedLiveNode) {
        let (ctx, ready_ctx, stop_handle) = (self.ctx.clone(), self.ctx.clone(), self.ctx.node_handle.clone());
        let (cancel_watcher, cancel_rx) = watch::channel(false);
        let (cancel_inner, (abort_startup, mut abort_rx)) = (cancel_watcher.clone(), watch::channel(false));
        let (initial_ready_tx, initial_ready_rx) = watch::channel(false);
        let (stopping, unexpected_exit_armed) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
        let (stopping_inner, armed_inner) = (Arc::clone(&stopping), Arc::clone(&unexpected_exit_armed));

        let node_task = tokio::task::spawn_local(async move {
            let mut watcher = spawn_ready_watcher(ready_ctx, cancel_rx, Some(initial_ready_tx));
            let node_result = {
                let mut node_fut = Box::pin(self.node.run_with_mode(NodeRunMode::Hosted));
                tokio::select! { biased; () = wait_watcher_cancel(&mut abort_rx) => Ok(()), res = &mut node_fut => res }
            };
            watcher.finish(&cancel_inner).await;
            tokio::task::yield_now().await;
            drop(self);
            if armed_inner.load(Ordering::Acquire) && !stopping_inner.load(Ordering::Acquire) && let Some(tx) = unexpected_exit {
                let _ = tx.send(match &node_result { Ok(()) => Ok(()), Err(e) => Err(anyhow::anyhow!("{e:#}")) });
            }
            node_result
        });
        (ctx, HostedLiveNode {
            stop_handle, cancel_watcher, abort_startup, initial_ready_rx,
            stopping, unexpected_exit_armed, node_task: Some(node_task),
        })
    }

    pub async fn run_hosted<F, Fut>(mut self, host_task: F) -> anyhow::Result<()>
    where
        F: FnOnce(LiveNodeContext) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<()>>,
    {
        let (ctx, ready_ctx, stop_handle) = (self.ctx.clone(), self.ctx.clone(), self.ctx.node_handle.clone());
        let (cancel_watcher, cancel_rx) = watch::channel(false);
        let mut watcher = spawn_ready_watcher(ready_ctx, cancel_rx, None);
        let mut node_fut = Box::pin(self.node.run_with_mode(NodeRunMode::Hosted));
        let mut host_fut = Box::pin(host_task(ctx));
        let host_result = tokio::select! {
            node_res = &mut node_fut => {
                watcher.finish(&cancel_watcher).await;
                tokio::task::yield_now().await;
                drop(host_fut);
                drop(node_fut);
                return node_res;
            }
            host_res = &mut host_fut => host_res,
        };
        watcher.finish(&cancel_watcher).await;
        tokio::task::yield_now().await;
        stop_handle.stop();
        let node_result = node_fut.await;
        drop(host_fut);
        host_result?;
        node_result
    }
}
