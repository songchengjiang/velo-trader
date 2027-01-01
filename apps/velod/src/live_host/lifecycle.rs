use std::{cell::Cell, collections::HashSet, rc::Rc, sync::atomic::Ordering, time::Duration};

use futures::FutureExt;
use nautilus_common::msgbus::{self, TypedHandler};
use nautilus_live::node::{LiveNodeHandle, NodeRunMode, NodeState};
use nautilus_model::{
    data::{MarkPriceUpdate, OrderBookDeltas, QuoteTick},
    events::{AccountState, OrderEventAny},
    identifiers::{InstrumentId, StrategyId},
    instruments::Instrument,
    orders::Order,
};
use tokio::{
    sync::watch,
    time::{Instant, timeout},
};
use velo_storage::{AuditEvent, AuditRecord};
use velo_venues::hyperliquid::{StartupPhase, StartupProgress};

use crate::{manual_desk::MANUAL_DESK_STRATEGY_ID, risk_guard::LiveRiskSupervisor};

use super::{
    LiveNodeContext, LiveNodeHost, ORDER_EVENT_PATTERN, OrderEventSubscription,
    compute_effective_reconcile_grace,
};

const ACCOUNT_EVENT_PATTERN: &str = "events.account.*";

#[cfg(test)]
#[path = "../../tests/supervision/host.rs"]
mod supervision_tests;

struct AccountEventSubscription(TypedHandler<AccountState>);
impl Drop for AccountEventSubscription {
    fn drop(&mut self) {
        msgbus::unsubscribe_account_state(ACCOUNT_EVENT_PATTERN.into(), &self.0);
    }
}

const QUOTES: &str = "data.quotes.*";
const MARKS: &str = "data.mark_prices.*";
const BOOKS: &str = "data.book.deltas.*";
struct RiskSyncGuard(
    LiveRiskSupervisor,
    TypedHandler<QuoteTick>,
    TypedHandler<MarkPriceUpdate>,
    TypedHandler<OrderBookDeltas>,
);

#[cfg(test)]
pub(super) fn subscribe_order_events_for_test(ctx: &LiveNodeContext) -> impl Sized {
    subscribe_order_audit_and_equity(ctx)
}

impl Drop for RiskSyncGuard {
    fn drop(&mut self) {
        msgbus::unsubscribe_quotes(QUOTES.into(), &self.1);
        msgbus::unsubscribe_mark_prices(MARKS.into(), &self.2);
        msgbus::unsubscribe_book_deltas(BOOKS.into(), &self.3);
        self.0.set_global_event_sync(false);
    }
}

fn subscribe_order_audit_and_equity(
    ctx: &LiveNodeContext,
) -> (
    OrderEventSubscription,
    AccountEventSubscription,
    RiskSyncGuard,
) {
    let (audit, risk, cache, acct_id) = (
        ctx.execution.audit_log.clone(),
        ctx.execution.risk_gate.clone(),
        std::rc::Rc::clone(&ctx.node.cache),
        ctx.account_id,
    );
    risk.set_global_event_sync(true);
    let (q, m) = (ctx.clone(), ctx.clone());
    let quote_fn = TypedHandler::from(move |tick: &QuoteTick| {
        if q.execution.risk_gate.on_quote(tick) {
            q.execution
                .risk_gate
                .sync_to_risk_engine(&q.node.risk_engine);
        }
    });
    let mark_fn = TypedHandler::from(move |tick: &MarkPriceUpdate| {
        if m.execution.risk_gate.on_mark(
            tick.instrument_id,
            tick.value.as_decimal(),
            tick.ts_event.as_u64(),
        ) {
            m.execution
                .risk_gate
                .sync_to_risk_engine(&m.node.risk_engine);
        }
    });
    msgbus::subscribe_quotes(QUOTES.into(), quote_fn.clone(), Some(1));
    msgbus::subscribe_mark_prices(MARKS.into(), mark_fn.clone(), Some(1));
    let depth = ctx.clone();
    let book_fn = TypedHandler::from(move |book: &OrderBookDeltas| {
        depth
            .market
            .book_receipts
            .borrow_mut()
            .insert(book.instrument_id, (book.ts_event, book.ts_init));
        // Use the same connection and BBO tie-break as order admission.
        // Do not replay a cached BBO on a CLEAR or a lagging L2 update.
        if depth.execution.risk_gate.has_positions()
            && let Some(top) = depth.current_top(book.instrument_id)
            && top.ts_event == book.ts_event
            && top.ts_init == book.ts_init
            && depth.execution.risk_gate.on_quote(&top)
        {
            depth
                .execution
                .risk_gate
                .sync_to_risk_engine(&depth.node.risk_engine);
        }
    });
    msgbus::subscribe_book_deltas(BOOKS.into(), book_fn.clone(), Some(1));
    let risk_guard = RiskSyncGuard(risk.clone(), quote_fn, mark_fn, book_fn);
    let (ctx_fill, ctx_acct) = (ctx.clone(), ctx.clone());
    let order_handler = TypedHandler::from(move |event: &OrderEventAny| {
        ctx_fill
            .execution
            .state_version
            .fetch_add(1, Ordering::AcqRel);
        ctx_fill
            .execution
            .execution_revision
            .set(ctx_fill.execution.execution_revision.get().wrapping_add(1));
        ctx_fill.execution.nuke_state.order_changed.notify_one();
        if matches!(event, OrderEventAny::Filled(_)) {
            ctx_fill.execution.nuke_state.fill_changed.notify_one();
        }
        ctx_fill.observe_fault_order(event);
        match event {
            OrderEventAny::Submitted(e) => {
                let (side, qty, price) = cache.borrow().order(&e.client_order_id).map_or_else(
                    || ("unknown".to_owned(), "0".to_owned(), None),
                    |o| {
                        (
                            format!("{:?}", o.order_side()).to_lowercase(),
                            o.quantity().to_string(),
                            o.price().map(|p| p.to_string()),
                        )
                    },
                );
                audit.record(AuditRecord::now(AuditEvent::OrderSubmitted {
                    client_order_id: e.client_order_id.to_string(),
                    instrument_id: e.instrument_id.to_string(),
                    side,
                    qty,
                    price,
                    strategy_id: Some(e.strategy_id.to_string()),
                }));
            }
            OrderEventAny::Accepted(e) => {
                risk.on_order_accepted(&e.client_order_id);
                if ctx_fill.venue.live_execution_enabled
                    && e.account_id == acct_id
                    && e.instrument_id.venue == ctx_fill.primary_venue
                    && let Some(adapter) = ctx_fill.venue.adapter.as_ref()
                {
                    let result = cache
                        .borrow()
                        .order(&e.client_order_id)
                        .ok_or_else(|| format!("Missing accepted order {}", e.client_order_id))
                        .and_then(|order| {
                            // Only a tagged synthetic market repair has no price
                            // until its synchronous Filled event. The snapshot
                            // verifies its execution and remaining open orders.
                            if e.reconciliation
                                && order.order_type() == nautilus_model::enums::OrderType::Market
                                && super::twap::is_reconciliation_order(&order)
                                && risk.reconcile_pending()
                            {
                                return Ok(());
                            }
                            risk.observe_accepted_order(&order)
                        });
                    if let Err(reason) = result {
                        risk.mark_reconcile_dirty();
                        *ctx_fill.execution.last_reconcile_error.borrow_mut() = Some(reason);
                        if let Some(handle) = adapter.execution_handle() {
                            handle.gates.account_activity.notify_one();
                        }
                    }
                }
                ctx_fill.execution.nuke_state.cancel_late_ack(
                    &ctx_fill,
                    e.strategy_id,
                    e.instrument_id,
                    e.client_order_id,
                    e.venue_order_id,
                );
                audit.record(AuditRecord::now(AuditEvent::OrderAccepted {
                    client_order_id: e.client_order_id.to_string(),
                    venue_order_id: e.venue_order_id.to_string(),
                    instrument_id: e.instrument_id.to_string(),
                }))
            }
            OrderEventAny::Triggered(e) => {
                risk.on_order_triggered(
                    &cache.borrow(),
                    e,
                    Some((ctx_fill.primary_venue, acct_id)),
                );
            }
            OrderEventAny::Filled(e) => {
                if e.account_id != acct_id || e.instrument_id.venue != ctx_fill.primary_venue {
                    return;
                }
                if ctx_fill.venue.live_execution_enabled
                    && ctx_fill.require_current_account().is_ok()
                {
                    let top = ctx_fill
                        .current_top(e.instrument_id)
                        .filter(|q| ctx_fill.fresh_for_valuation(q));
                    if risk.on_fill_with_reports(
                        &cache.borrow(),
                        e,
                        true,
                        top.as_ref(),
                        nautilus_execution::reconciliation::inferred_reconciliation_trade_ids,
                    ) {
                        if risk.reconcile_blocking() {
                            *ctx_fill.execution.last_reconcile_error.borrow_mut() = Some(format!(
                                "Fill {} for {} did not match the cached position change; verifying account",
                                e.trade_id, e.instrument_id
                            ));
                            if let Some(handle) = ctx_fill
                                .venue
                                .adapter
                                .as_ref()
                                .and_then(|a| a.execution_handle())
                            {
                                handle.gates.account_activity.notify_one();
                            }
                        }
                        risk.sync_to_risk_engine(&ctx_fill.node.risk_engine);
                    }
                } else {
                    // The socket can revoke a live snapshot before the local
                    // watcher runs. Protect the account before consuming the
                    // Cache delta, so this execution contributes to recovery.
                    if ctx_fill.venue.live_execution_enabled && !risk.reconcile_blocking() {
                        use nautilus_model::enums::TradingState;
                        risk.set_reconcile_blocking(true);
                        let mut engine = ctx_fill.node.risk_engine.borrow_mut();
                        if engine.trading_state() == TradingState::Active {
                            engine.set_trading_state(TradingState::Reducing);
                        }
                        if let Some(handle) = ctx_fill
                            .venue
                            .adapter
                            .as_ref()
                            .and_then(|a| a.execution_handle())
                        {
                            handle.gates.account_activity.notify_one();
                        }
                    }
                    risk.on_fill_with_reports(
                        &cache.borrow(),
                        e,
                        false,
                        None,
                        nautilus_execution::reconciliation::inferred_reconciliation_trade_ids,
                    );
                }
                audit.record(AuditRecord::now(AuditEvent::OrderFilled {
                    client_order_id: e.client_order_id.to_string(),
                    venue_order_id: e.venue_order_id.to_string(),
                    instrument_id: e.instrument_id.to_string(),
                    last_qty: e.last_qty.to_string(),
                    last_px: e.last_px.to_string(),
                    liquidity: Some(format!("{:?}", e.liquidity_side).to_lowercase()),
                }));
                if !ctx_fill.venue.live_execution_enabled {
                    let c = ctx_fill.clone();
                    let ts = e.ts_event.as_millis();
                    tokio::task::spawn_local(async move {
                        c.update_risk_equity(None, ts);
                    });
                }
            }
            OrderEventAny::Canceled(e) => {
                risk.on_order_canceled(&e.client_order_id);
                audit.record(AuditRecord::now(AuditEvent::OrderCanceled {
                    client_order_id: e.client_order_id.to_string(),
                    instrument_id: e.instrument_id.to_string(),
                    reason: None,
                }));
            }
            OrderEventAny::Rejected(e) => {
                risk.on_order_rejected(&e.client_order_id);
                audit.record(AuditRecord::now(AuditEvent::OrderRejected {
                    client_order_id: e.client_order_id.to_string(),
                    instrument_id: e.instrument_id.to_string(),
                    reason: e.reason.to_string(),
                }));
            }
            OrderEventAny::Denied(e) => {
                risk.on_order_denied(&e.client_order_id);
                audit.record(AuditRecord::now(AuditEvent::OrderRejected {
                    client_order_id: e.client_order_id.to_string(),
                    instrument_id: e.instrument_id.to_string(),
                    reason: e.reason.to_string(),
                }));
            }
            OrderEventAny::Expired(e) => {
                risk.on_order_expired(&e.client_order_id);
                audit.record(AuditRecord::now(AuditEvent::OrderCanceled {
                    client_order_id: e.client_order_id.to_string(),
                    instrument_id: e.instrument_id.to_string(),
                    reason: Some("expired".to_owned()),
                }));
            }
            OrderEventAny::PendingUpdate(e) => {
                if let Some(id) = e.causation_id {
                    risk.bind_amend(&e.client_order_id, id);
                }
            }
            OrderEventAny::ModifyRejected(e) => {
                risk.reject_amend(&e.client_order_id, e.causation_id)
            }
            OrderEventAny::ModifyDenied(e) => risk.reject_amend(&e.client_order_id, e.causation_id),
            OrderEventAny::Updated(e) => {
                if let Some(vid) = e.venue_order_id {
                    ctx_fill.execution.nuke_state.cancel_late_ack(
                        &ctx_fill,
                        e.strategy_id,
                        e.instrument_id,
                        e.client_order_id,
                        vid,
                    );
                }
                let rem = cache
                    .borrow()
                    .order(&e.client_order_id)
                    .map(|o| o.leaves_qty().as_decimal());
                risk.on_order_updated(&e.client_order_id, e.causation_id, e.price, rem);
            }
            _ => {}
        }
        if matches!(
            event,
            OrderEventAny::Canceled(_)
                | OrderEventAny::Denied(_)
                | OrderEventAny::Filled(_)
                | OrderEventAny::Rejected(_)
                | OrderEventAny::Expired(_)
        ) {
            ctx_fill
                .execution
                .nuke_state
                .confirm_late_terminal(&ctx_fill, event.client_order_id());
        }
    });
    let account_handler = TypedHandler::from(move |state: &AccountState| {
        if state.account_id == acct_id {
            ctx_acct
                .execution
                .state_version
                .fetch_add(1, Ordering::AcqRel);
            let (c, st) = (ctx_acct.clone(), state.clone());
            tokio::task::spawn_local(async move {
                c.update_risk_equity(Some(&st), st.ts_event.as_millis());
            });
        }
    });
    msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), order_handler.clone(), None);
    msgbus::subscribe_account_state(ACCOUNT_EVENT_PATTERN.into(), account_handler.clone(), None);
    (
        OrderEventSubscription(order_handler),
        AccountEventSubscription(account_handler),
        risk_guard,
    )
}

pub(super) struct WatcherGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl WatcherGuard {
    pub(super) fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }
    fn spawn(
        run: impl Future<Output = ()> + 'static,
        mut cancelled: watch::Receiver<bool>,
        gate: LiveRiskSupervisor,
    ) -> Self {
        Self::new(tokio::task::spawn_local(async move {
            // Fence openings in the failing task's own poll, before another
            // LocalSet command can run. The host also observes the join.
            let mut fence = FailureFence(Some(gate));
            let stopping = tokio::select! {
                biased;
                () = wait_watcher_cancel(&mut cancelled) => true,
                () = run => false,
            };
            // Dropping the cancelled future can itself panic. Disarm only
            // once its destructors have completed.
            if stopping {
                fence.0 = None;
            }
        }))
    }

    async fn join(&mut self) -> Result<(), tokio::task::JoinError> {
        if let Some(handle) = self.handle.as_mut() {
            let result = handle.await;
            self.handle = None;
            return result;
        }
        Ok(())
    }

    pub(super) async fn finish(
        &mut self,
        cancel: &watch::Sender<bool>,
    ) -> Result<(), tokio::task::JoinError> {
        cancel.send_replace(true);
        self.join().await
    }
}
impl Drop for WatcherGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn wait_watcher_cancel(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() && rx.changed().await.is_ok() {}
}
fn is_stopping(state: NodeState) -> bool {
    matches!(state, NodeState::ShuttingDown | NodeState::Stopped)
}

fn claim_new_instruments(
    ctx: &LiveNodeContext,
    manual_sid: StrategyId,
    claimed: &mut HashSet<InstrumentId>,
) {
    let new_ids: Vec<InstrumentId> = ctx
        .node
        .cache
        .borrow()
        .instruments(&ctx.primary_venue, None)
        .into_iter()
        .map(Instrument::id)
        .filter(|id| !claimed.contains(id))
        .collect();
    if !new_ids.is_empty() {
        let mut cache = ctx.node.cache.borrow_mut();
        for id in new_ids {
            if cache.external_order_claim(&id).is_none() {
                let _ = cache.register_external_order_claims(manual_sid, &[id]);
            }
            claimed.insert(id);
        }
    }
}

fn spawn_ready_watcher(
    ready_ctx: LiveNodeContext,
    cancel_rx: watch::Receiver<bool>,
    initial_ready_tx: watch::Sender<bool>,
    mut running: watch::Receiver<bool>,
    startup: StartupProgress,
) -> WatcherGuard {
    let risk = ready_ctx.execution.risk_gate.clone();
    let run = async move {
        let changes;
        if running.wait_for(|v| *v).await.is_err() {
            return std::future::pending().await;
        }
        startup.enter(StartupPhase::HostReconciling);
        {
            let recovery_lease = ready_ctx
                .venue
                .recovery_gate
                .as_ref()
                .map(|g| (g, g.state().generation));
            changes = ready_ctx
                .venue
                .connection_gate
                .as_ref()
                .map(velo_venues::OrderGate::subscribe);
            // Fail-closed: arm reconciliation latch before any `.await` or readiness signal.
            if ready_ctx.venue.live_execution_enabled {
                if ready_ctx.venue.adapter.is_some() {
                    ready_ctx.execution.risk_gate.set_reconcile_blocking(true);
                }
                if ready_ctx.execution.risk_gate.reconcile_blocking() {
                    *ready_ctx.execution.last_reconcile_error.borrow_mut() =
                        Some("Initial account reconciliation in progress".to_owned());
                }
            }
            ready_ctx
                .execution
                .risk_gate
                .sync_to_risk_engine(&ready_ctx.node.risk_engine);

            if ready_ctx.venue.live_execution_enabled {
                let grace = compute_effective_reconcile_grace(
                    ready_ctx.timeouts.initial_reconcile_grace,
                    ready_ctx.timeouts.startup_deadline,
                    Instant::now(),
                );
                if timeout(grace, Box::pin(ready_ctx.reconcile_account_recovery()))
                    .await
                    .is_err()
                {
                    startup.fail("HostReconciling account verification timed out");
                    return std::future::pending().await;
                }
            }
            if !ready_ctx.execution.risk_gate.reconcile_blocking()
                && let Some((gate, generation)) = recovery_lease
            {
                gate.open(generation);
            }
            #[cfg(test)]
            if supervision_tests::close_ready() {
                drop(initial_ready_tx);
                return std::future::pending().await;
            }
            // Bounded exponential-backoff recovery retry until reconciliation succeeds.
            if ready_ctx.venue.live_execution_enabled {
                let mut backoff = Duration::from_millis(200);
                while ready_ctx.execution.risk_gate.reconcile_blocking()
                    && !is_stopping(ready_ctx.node.node_handle.state())
                {
                    ready_ctx.observe_valuation_overflow();
                    tokio::time::sleep(backoff).await;
                    if is_stopping(ready_ctx.node.node_handle.state()) {
                        break;
                    }
                    // Success covers only the sequence sampled before the read.
                    // Recheck the watermark before releasing the startup lease.
                    if ready_ctx
                        .reconcile_account_recovery_if_needed()
                        .await
                        .is_ok()
                    {
                        backoff = Duration::from_millis(200);
                    } else {
                        backoff = (backoff * 2).min(Duration::from_secs(3));
                    }
                }
                if !ready_ctx.execution.risk_gate.reconcile_blocking()
                    && let Some((gate, generation)) = recovery_lease
                {
                    gate.open(generation);
                }
            }
            startup.enter(StartupPhase::Ready);
            initial_ready_tx.send_replace(true);
        }
        if ready_ctx.venue.live_execution_enabled && ready_ctx.venue.adapter.is_some() {
            tokio::select! {
                biased;
                () = monitor_live_account(&ready_ctx, changes) => {}
                () = ready_ctx.monitor_twaps() => {}
            }
        } else {
            std::future::pending().await
        }
    };
    #[cfg(test)]
    let run = supervision_tests::watcher(run);
    WatcherGuard::spawn(run, cancel_rx, risk)
}

// A due state transition must not depend on a timer wheel tick.
async fn wait_until_due(deadline: Instant) {
    if deadline > Instant::now() {
        tokio::time::sleep_until(deadline).await;
    }
}

async fn monitor_live_account(
    ctx: &LiveNodeContext,
    changes: Option<watch::Receiver<velo_venues::OrderGateState>>,
) {
    let (Some(gate), Some(mut changes)) = (ctx.venue.connection_gate.as_ref(), changes) else {
        return;
    };
    let mut backoff = Duration::from_millis(200);
    let Some(handle) = ctx
        .venue
        .adapter
        .as_ref()
        .and_then(|a| a.execution_handle())
    else {
        return;
    };
    let risk = &ctx.execution.risk_gate;
    let mut dirty_rx = risk.subscribe_reconcile_dirty();
    let mut retry_at = Instant::now();
    let mut verify_at = None;
    let mut nuke = ctx.execution.nuke_state.subscribe();
    let idle = ctx.execution.twaps.borrow().non_query_readers_idle.clone();
    let mut freshness = tokio::time::interval(Duration::from_secs(1));
    freshness.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    while ctx.is_running() {
        // Also cover a pending retry and a wakeup ahead of account callbacks.
        // A failed reconciliation may have just refreshed the engine state.
        ctx.observe_valuation_overflow();
        let pending = risk.reconcile_pending();
        let reading = {
            let book = ctx.execution.twaps.borrow();
            book.readers != book.query_readers
        };
        let emergency = *nuke.borrow_and_update();
        let busy = pending && ctx.execution.reconcile_lock.inner.try_lock().is_err();
        tokio::select! {
            biased;
            changed = changes.changed() => {
                if changed.is_err() { break; }
                ctx.execution.twaps.borrow_mut().retain_repair_generation(gate.state());
                if !ctx.venue.opening_gate.as_ref().is_some_and(|g| g.account_snapshot_current()) {
                    // A pending read already fences its connection before
                    // and after publication. A delayed watch notification
                    // for that same generation is not another private event.
                    if !risk.reconcile_pending() {
                        risk.mark_reconcile_dirty();
                    }
                    backoff = Duration::from_millis(200);
                    retry_at = Instant::now();
                }
            }
            changed = dirty_rx.changed() => {
                if changed.is_err() { break; }
                verify_at = None;
                backoff = Duration::from_millis(200);
                retry_at = Instant::now();
            }
            _ = freshness.tick() => ctx.execution.risk_gate.refresh_liquidation_freshness(),
            () = ctx.execution.reconcile_lock.released.notified(), if busy => { retry_at=Instant::now(); }
            _=nuke.changed()=>{retry_at=Instant::now();}
            ()=idle.notified(), if reading && pending=>{retry_at=Instant::now();}
            () = handle.gates.account_activity.notified(), if !pending => {
                let key=(gate.state().generation,handle.gates.private_revision());
                let delayed=handle.gates.opening.account_snapshot_current() && handle.gates.position_discrepancy_pending(&ctx.node.cache.borrow(),ctx.account_id,ctx.primary_venue);
                let now=Instant::now();
                if !delayed || verify_at.is_none_or(|(old,_)|old!=key) {
                    verify_at=Some((key,if delayed {now+Duration::from_millis(200)}else{now}));
                }
            }
            ()=ctx.execution.nuke_state.fill_changed.notified(), if verify_at.is_some() => {
                if !handle.gates.position_discrepancy_pending(&ctx.node.cache.borrow(),ctx.account_id,ctx.primary_venue)
                   && let Some((_,at))=&mut verify_at { *at=Instant::now(); }
            }
            () = wait_until_due(verify_at.map(|(_,at)|at).unwrap_or_else(Instant::now)), if verify_at.is_some() => {
                verify_at = None;
                if !pending && gate.state().ready
                    && (ctx.execution.risk_gate.reconcile_blocking()
                        || !handle.gates.opening.account_snapshot_current()
                        || handle.gates.take_position_discrepancy(&ctx.node.cache.borrow(), ctx.account_id, ctx.primary_venue)) {
                    ctx.execution.risk_gate.set_reconcile_blocking(true);
                    ctx.execution.risk_gate.sync_to_risk_engine(&ctx.node.risk_engine);
                    backoff = Duration::from_millis(200);
                    retry_at = Instant::now();
                } else if !pending && gate.state().ready
                    && let Some(update) = handle.gates.take_liquidation_snapshot(
                        &ctx.node.cache.borrow(), ctx.account_id, ctx.primary_venue,
                    ) {
                    ctx.execution.risk_gate.update_liquidation_snapshot(update.prices, update.marks, update.ts_ns);
                }
            }
            () = wait_until_due(retry_at), if pending && gate.state().ready && !reading && !emergency && !busy => {
                if !ctx.is_running() { break; }
                if ctx.reconcile_account_recovery_if_needed().await.is_err() {
                    retry_at = Instant::now() + backoff;
                    backoff = (backoff * 2).min(Duration::from_secs(3));
                } else {
                    retry_at = Instant::now();
                }
            }
        }
    }
}

const NODE_STOP_TIMEOUT: Duration = Duration::from_secs(10);

struct FailureFence(Option<LiveRiskSupervisor>);

impl Drop for FailureFence {
    fn drop(&mut self) {
        if let Some(gate) = self.0.take() {
            gate.fail_live_session();
        }
    }
}

type ExitSender = tokio::sync::mpsc::UnboundedSender<anyhow::Result<()>>;

#[derive(Clone, Copy, PartialEq)]
enum HostPhase {
    Starting,
    Serving,
    Failed,
    Stopped,
}

// Construct before spawn so even cancellation before the first poll closes
// admission and wakes the service. Only an explicit stop can disarm this.
struct ExitSentinel {
    gate: LiveRiskSupervisor,
    stop: LiveNodeHandle,
    phase: Rc<Cell<HostPhase>>,
    tx: Option<ExitSender>,
}

impl ExitSentinel {
    fn observe(&mut self, result: &mut anyhow::Result<()>, next: anyhow::Result<()>) {
        if let Err(err) = next {
            self.fail(&format!("{err:#}"));
            *result = combine(std::mem::replace(result, Ok(())), Err(err));
        }
    }

    fn fail(&mut self, reason: &str) {
        let phase = self.phase.get();
        if matches!(phase, HostPhase::Failed | HostPhase::Stopped) {
            return;
        }
        self.phase.set(HostPhase::Failed);
        self.gate.fail_live_session();
        self.stop.stop();
        if let Some(tx) = self.tx.take()
            && phase == HostPhase::Serving
        {
            let _ = tx.send(Err(anyhow::anyhow!("{reason}")));
        }
    }
}

impl Drop for ExitSentinel {
    fn drop(&mut self) {
        self.fail("LiveNode supervisor panicked or was cancelled");
    }
}

// The request owns cancellation before commit. After commit the terminal
// observer and its sentinel belong to the service, even on requester abort.
struct StopWait {
    gate: LiveRiskSupervisor,
    cancel: Option<tokio::task::AbortHandle>,
}

impl Drop for StopWait {
    fn drop(&mut self) {
        if let Some(task) = self.cancel.take()
            && self.gate.cancel_live_stop()
        {
            task.abort();
        }
    }
}

pub struct HostedLiveNode {
    stop_handle: LiveNodeHandle,
    gate: LiveRiskSupervisor,
    shutdown: watch::Sender<bool>,
    initial_ready_rx: watch::Receiver<bool>,
    startup_rx: watch::Receiver<StartupPhase>,
    phase: Rc<Cell<HostPhase>>,
    node_task: Option<tokio::task::JoinHandle<anyhow::Result<ExitSentinel>>>,
}

impl HostedLiveNode {
    pub fn arm_unexpected_exit(&self) {
        if self.phase.get() == HostPhase::Starting {
            self.phase.set(HostPhase::Serving);
        }
    }

    pub async fn wait_until_ready(
        &mut self,
        ctx: &LiveNodeContext,
        max_wait: Duration,
    ) -> anyhow::Result<()> {
        let deadline = (Instant::now() + max_wait).min(
            ctx.timeouts
                .startup_deadline
                .unwrap_or_else(|| Instant::now() + max_wait),
        );
        let result = loop {
            let stage = self.startup_rx.borrow_and_update().clone();
            let budget = match &stage {
                StartupPhase::Failed { phase, error } => {
                    break Err(anyhow::anyhow!(
                        "LiveNode startup failed phase={phase}: {error}"
                    ));
                }
                StartupPhase::HostReconciling | StartupPhase::StartupReconciling => {
                    Duration::from_secs(15)
                }
                _ => Duration::from_secs(20),
            };
            let Some(task) = self.node_task.as_mut() else {
                break Err(anyhow::anyhow!("Missing LiveNode task phase={stage:?}"));
            };
            tokio::select! {
                biased;
                joined=task=>{
                    self.node_task=None;
                    let cause=match joined {
                        Ok(Err(e))=>format!("{e:#}"),
                        Err(e)=>e.to_string(),
                        Ok(Ok(_))=>"node stopped".to_string(),
                    };
                    break Err(anyhow::anyhow!("LiveNode exited phase={stage:?}: {cause}"));
                }
                changed=self.startup_rx.changed(), if !matches!(stage,StartupPhase::Ready)=>{
                    if changed.is_err(){break Err(anyhow::anyhow!("Startup channel closed phase={stage:?}"));}
                }
                ready=self.initial_ready_rx.wait_for(|v|*v)=>{
                    if ready.is_err() || self.phase.get()==HostPhase::Failed || !ctx.is_running(){
                        break Err(anyhow::anyhow!("LiveNode readiness channel closed phase={stage:?}"));
                    }
                    break Ok(());
                }
                ()=tokio::time::sleep_until(deadline.min(Instant::now()+budget))=>{
                    break Err(anyhow::anyhow!("LiveNode timed out phase={stage:?}"));
                }
            }
        };
        if result.is_err() {
            ctx.execution.risk_gate.fail_live_session();
            self.shutdown.send_replace(true);
        }
        result
    }

    pub async fn stop_and_dispose(mut self) -> anyhow::Result<()> {
        let deadline = self.gate.live_drain_deadline();
        self.shutdown.send_replace(true);
        let Some(task) = self.node_task.as_mut() else {
            return Ok(());
        };
        // Keep ownership on cancellation so Drop can still abort the task.
        let result = task.await;
        self.node_task = None;
        let mut exit = result.map_err(|e| anyhow::anyhow!("LiveNode supervisor failed: {e}"))??;
        let observer = self.gate.live_stop_observer();
        let terminal = tokio::task::spawn_local(async move {
            let _observer = observer;
            if let Err(err) = exit
                .gate
                .finish_live_session(true, deadline.saturating_duration_since(Instant::now()))
                .await
            {
                exit.fail(&err.message);
                anyhow::bail!("{}", err.message);
            }
            exit.phase.set(HostPhase::Stopped);
            Ok(())
        });
        let mut wait = StopWait {
            gate: self.gate.clone(),
            cancel: Some(terminal.abort_handle()),
        };
        let result = terminal.await;
        wait.cancel = None;
        result.map_err(|err| anyhow::anyhow!("LiveNode finalizer failed: {err}"))?
    }
}

impl Drop for HostedLiveNode {
    fn drop(&mut self) {
        if let Some(task) = self.node_task.take() {
            self.gate.fail_live_session();
            self.stop_handle.stop();
            task.abort();
        }
    }
}

impl Drop for LiveNodeHost {
    fn drop(&mut self) {
        self.node.dispose();
    }
}

async fn ready_closed(mut rx: watch::Receiver<bool>) {
    while rx.changed().await.is_ok() {}
}

fn early_exit(name: &str, result: Result<(), tokio::task::JoinError>) -> anyhow::Error {
    match result {
        Ok(()) => anyhow::anyhow!("{name} exited unexpectedly"),
        Err(err) => anyhow::Error::new(err).context(format!("{name} failed")),
    }
}

impl LiveNodeHost {
    #[must_use]
    pub fn spawn_hosted(
        mut self,
        unexpected_exit: Option<ExitSender>,
    ) -> (LiveNodeContext, HostedLiveNode) {
        self.ctx
            .timeouts
            .startup_deadline
            .get_or_insert_with(|| Instant::now() + Duration::from_secs(40));
        let ctx = self.ctx.clone();
        let startup = ctx
            .venue
            .adapter
            .as_ref()
            .map(|a| a.startup_progress())
            .unwrap_or_default();
        let startup_rx = startup.subscribe();
        let stop_handle = ctx.node.node_handle.clone();
        let (shutdown, mut requested) = watch::channel(false);
        let (ready_tx, initial_ready_rx) = watch::channel(false);
        let ready = initial_ready_rx.clone();
        let phase = Rc::new(Cell::new(HostPhase::Starting));
        let gate = ctx.execution.risk_gate.clone();
        let mut exit = ExitSentinel {
            gate: gate.clone(),
            stop: stop_handle.clone(),
            phase: phase.clone(),
            tx: unexpected_exit,
        };
        let node_task = tokio::task::spawn_local(async move {
            // The host owns global subscriptions through the final node event.
            let subscriptions = subscribe_order_audit_and_equity(&self.ctx);
            let (cancel, cancelled) = watch::channel(false);
            let (running, started) = watch::channel(false);
            let mut watcher = spawn_ready_watcher(
                self.ctx.clone(),
                cancelled.clone(),
                ready_tx,
                started,
                startup.clone(),
            );
            let monitor = self.ctx.clone().monitor_fault_orders();
            #[cfg(test)]
            let monitor = supervision_tests::monitor(monitor);
            let mut monitor = WatcherGuard::spawn(monitor, cancelled, exit.gate.clone());
            let result = {
                let run = self.node.run_with_mode(NodeRunMode::Hosted);
                #[cfg(test)]
                let run = supervision_tests::node(run);
                let mut node =
                    Box::pin(std::panic::AssertUnwindSafe(run).catch_unwind().map(|res| {
                        res.unwrap_or_else(|_| Err(anyhow::anyhow!("LiveNode panicked")))
                    }));
                // The upstream handle has no watch channel. Observe the state
                // immediately after the node's own poll, without a timer.
                let handle = exit.stop.clone();
                let claim_ctx = self.ctx.clone();
                let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
                let mut claimed = HashSet::new();
                let mut signalled = false;
                let mut node = Box::pin(std::future::poll_fn(move |cx| {
                    let result = node.as_mut().poll(cx);
                    if !signalled {
                        // Instruments arrive during connect. The upstream startup
                        // reconciliation resolves external order claims *before*
                        // Running; waiting until Ready would lose the desk PID.
                        claim_new_instruments(&claim_ctx, manual_sid, &mut claimed);
                        if handle.state() == NodeState::Running {
                            signalled = true;
                            running.send_replace(true);
                        }
                    }
                    result
                }));
                let mut done = false;
                // A completed task wins over concurrent shutdown. No child
                // receives cancellation until the cause has been recorded.
                let mut result = tokio::select! {
                    biased;
                    res = watcher.join() => Err(early_exit("Ready watcher", res)),
                    res = monitor.join() => Err(early_exit("Fault monitor", res)),
                    res = &mut node => {
                        done = true;
                        res.and(Err(anyhow::anyhow!("LiveNode exited unexpectedly")))
                    }
                    () = ready_closed(ready) => Err(anyhow::anyhow!("LiveNode readiness channel closed")),
                    res = requested.changed() => res.map_err(anyhow::Error::from),
                };
                if let Err(err) = &result {
                    startup.fail(format!("{err:#}"));
                    exit.fail(&format!("{err:#}"));
                }
                let deadline = exit.gate.live_drain_deadline();
                let state = exit.stop.state();
                exit.stop.stop();
                #[cfg(test)]
                supervision_tests::stopping();
                exit.observe(
                    &mut result,
                    watcher.finish(&cancel).await.map_err(Into::into),
                );
                exit.observe(
                    &mut result,
                    monitor.finish(&cancel).await.map_err(Into::into),
                );
                if !done && !matches!(state, NodeState::Idle | NodeState::Starting) {
                    let stopped = tokio::time::timeout_at(
                        deadline.min(Instant::now() + NODE_STOP_TIMEOUT),
                        node,
                    )
                    .await
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("Timed out stopping LiveNode")));
                    exit.observe(&mut result, stopped);
                }
                result
            };
            drop(subscriptions);
            #[cfg(test)]
            supervision_tests::before_yield(&exit.gate);
            tokio::task::yield_now().await;
            if let Err(err) = result {
                // An abnormal supervisor must drain even without a waiter.
                let remaining = exit
                    .gate
                    .live_drain_deadline()
                    .saturating_duration_since(Instant::now());
                return Err(
                    match exit.gate.finish_live_session(false, remaining).await {
                        Ok(()) => err,
                        Err(flush) => err.context(format!("Risk flush failed: {}", flush.message)),
                    },
                );
            }
            drop(self);
            Ok(exit)
        });
        (
            ctx,
            HostedLiveNode {
                stop_handle,
                gate,
                shutdown,
                initial_ready_rx,
                startup_rx,
                phase,
                node_task: Some(node_task),
            },
        )
    }

    pub async fn run_hosted<F, Fut>(self, host_task: F) -> anyhow::Result<()>
    where
        F: FnOnce(LiveNodeContext) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<()>>,
    {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (ctx, hosted) = self.spawn_hosted(Some(tx));
        hosted.arm_unexpected_exit();
        let gate = ctx.execution.risk_gate.clone();
        let result = tokio::select! {
            biased;
            res = rx.recv() => match res {
                Some(Err(err)) => Err(err),
                _ => Err(anyhow::anyhow!("LiveNode supervisor exited unexpectedly")),
            },
            // Keep the caller's command tree out of the supervisor's select state.
            result = Box::pin(host_task(ctx)) => result,
        };
        if result.is_err() {
            gate.fail_live_session();
        }
        combine(result, hosted.stop_and_dispose().await)
    }
}

fn combine(first: anyhow::Result<()>, later: anyhow::Result<()>) -> anyhow::Result<()> {
    match (first, later) {
        (Err(err), Err(later)) => {
            Err(err.context(format!("LiveNode shutdown also failed: {later:#}")))
        }
        (first, later) => first.and(later),
    }
}
