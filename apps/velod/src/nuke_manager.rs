//! Session-scoped emergency kill switch.
//!
//! Synchronously latches `RiskGate` + `opening_gate`, freezes strategy participants, batch-cancels
//! all cached + venue open orders and native TWAPs, optionally submits `reduce_only` closes, and records the result.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    rc::{Rc, Weak},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use futures_util::future::join_all;
use nautilus_common::{
    messages::execution::{BatchCancelOrders, CancelOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard},
};
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
};
use rust_decimal::Decimal;
use tokio::time::{Instant, timeout_at};
use velo_command::{
    command::Command,
    protocol::{
        CommandError, NukeCloseAttempt, NukeOrderSummary, NukeParticipantSummary,
        NukePositionVerification, NukeReport, NukeResidualPosition, NukeScope, NukeStatusSummary,
        NukeTaskState,
    },
};
use velo_engine_core::order_planner::{OrderPlanner, PlanContext, PlannedSubmission};
use velo_live_core::manual_desk::MANUAL_DESK_STRATEGY_ID;
use velo_storage::{AuditEvent, AuditRecord};
use velo_venues::{
    HyperliquidAdapter, VenueTwap,
    hyperliquid::{AccountSnapshot, HyperliquidWebSocketClient},
};

use crate::live_host::LiveNodeContext;

pub use velo_command::protocol::NUKE_INLINE_WAIT;

const MAX_BATCH_CANCEL: usize = 100;
const CANCEL_CONFIRM_WAIT: Duration = Duration::from_secs(3);
const VENUE_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Default, PartialEq)]
pub(crate) struct AccountGeneration {
    connection: Option<u64>,
    recovery: Option<u64>,
}

impl AccountGeneration {
    pub(crate) fn capture(ctx: &LiveNodeContext) -> Self {
        Self {
            connection: ctx
                .venue
                .connection_gate
                .as_ref()
                .map(|g| g.state().generation),
            recovery: ctx
                .venue
                .recovery_gate
                .as_ref()
                .map(|g| g.state().generation),
        }
    }

    pub(crate) fn current(self, ctx: &LiveNodeContext) -> Result<(), StaleAccountReason> {
        let now = Self::capture(ctx);
        if self.connection != now.connection {
            return Err(StaleAccountReason::ConnectionGenerationChanged {
                before: self.connection,
                after: now.connection,
            });
        }
        if self.recovery != now.recovery {
            return Err(StaleAccountReason::RecoveryGenerationChanged {
                before: self.recovery,
                after: now.recovery,
            });
        }
        if ctx.venue.live_execution_enabled {
            if let Some(gate) = &ctx.venue.connection_gate
                && !gate.state().ready
            {
                return Err(StaleAccountReason::ExecutionDisconnected {
                    generation: gate.state().generation,
                });
            }
            if let Some(gate) = &ctx.venue.recovery_gate
                && !gate.state().ready
            {
                return Err(StaleAccountReason::RecoveryNotReady {
                    generation: gate.state().generation,
                });
            }
        }
        ctx.require_current_account()
            .map_err(|_| StaleAccountReason::ReconciliationPending {
                generation: now.connection,
                snapshot_current: ctx.venue.account_snapshot_current(),
                last_reconcile_error: ctx.execution.last_reconcile_error.borrow().clone(),
            })
    }
}

#[derive(Debug)]
pub(crate) enum StaleAccountReason {
    ConnectionGenerationChanged {
        before: Option<u64>,
        after: Option<u64>,
    },
    RecoveryGenerationChanged {
        before: Option<u64>,
        after: Option<u64>,
    },
    ExecutionDisconnected {
        generation: u64,
    },
    RecoveryNotReady {
        generation: u64,
    },
    ReconciliationPending {
        generation: Option<u64>,
        snapshot_current: bool,
        last_reconcile_error: Option<String>,
    },
}
impl std::fmt::Display for StaleAccountReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "account_generation: ")?;
        match self {
            Self::ConnectionGenerationChanged { before, after } => {
                write!(f, "connection_generation changed {before:?} -> {after:?}")
            }
            Self::RecoveryGenerationChanged { before, after } => {
                write!(f, "recovery_generation changed {before:?} -> {after:?}")
            }
            Self::ExecutionDisconnected { generation } => {
                write!(f, "execution disconnected generation={generation}")
            }
            Self::RecoveryNotReady { generation } => {
                write!(f, "recovery not ready generation={generation}")
            }
            Self::ReconciliationPending {
                generation,
                snapshot_current,
                last_reconcile_error,
            } => write!(
                f,
                "reconciliation pending generation={generation:?} snapshot_current={snapshot_current} last_reconcile_error={last_reconcile_error:?}"
            ),
        }
    }
}

const UNCONFIRMED_TWAP: &str = "TWAP submission in flight or outcome unknown";

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EmergencyFreezeSummary {
    pub participant: String,
    pub frozen_count: usize,
    pub canceled_pending_count: usize,
    pub frozen_ids: Vec<String>,
    pub errors: Vec<String>,
}
impl From<EmergencyFreezeSummary> for NukeParticipantSummary {
    fn from(s: EmergencyFreezeSummary) -> Self {
        Self {
            participant: s.participant,
            frozen_count: s.frozen_count,
            canceled_pending_count: s.canceled_pending_count,
            frozen_ids: s.frozen_ids,
            errors: s.errors,
        }
    }
}

#[async_trait(?Send)]
pub trait EmergencyStopParticipant {
    fn participant_name(&self) -> &'static str;
    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary;
}

#[derive(Default)]
pub(crate) struct NukeManagerState {
    participants: RefCell<Vec<Weak<dyn EmergencyStopParticipant>>>,
    run_lock: Arc<tokio::sync::Mutex<()>>,
    latest_report: RefCell<Option<NukeReport>>,
    report_generation: Cell<AccountGeneration>,
    deferred_removals: RefCell<Option<HashSet<StrategyId>>>,
    in_progress_tx: tokio::sync::watch::Sender<bool>,
    pub(crate) nuke_epoch: Cell<u64>,
    pub(crate) order_changed: tokio::sync::Notify,
    pub(crate) fill_changed: tokio::sync::Notify,
}
impl NukeManagerState {
    pub(crate) fn new() -> Self {
        Self::default()
    }
    pub(crate) fn register_participant(&self, participant: Weak<dyn EmergencyStopParticipant>) {
        let mut list = self.participants.borrow_mut();
        list.retain(|w| w.strong_count() > 0);
        if let Some(new_rc) = participant.upgrade()
            && !list
                .iter()
                .any(|e| e.upgrade().is_some_and(|rc| Rc::ptr_eq(&rc, &new_rc)))
        {
            list.push(participant);
        }
    }
    pub(crate) fn is_in_progress(&self) -> bool {
        *self.in_progress_tx.borrow()
    }
    fn transition(&self, active: bool) {
        self.nuke_epoch.set(self.nuke_epoch.get().wrapping_add(1));
        self.in_progress_tx.send_replace(active);
    }
    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<bool> {
        self.in_progress_tx.subscribe()
    }
    pub(crate) fn blocks_opening(&self) -> bool {
        self.is_in_progress()
            || self.run_lock.try_lock().is_err()
            || self
                .latest_report
                .borrow()
                .as_ref()
                .is_some_and(|r| r.latched)
    }
    pub(crate) fn blocks_resume(&self) -> bool {
        // The sweep may return before a late ACK. Keep its cancellation handler latched.
        self.is_in_progress()
            || self.run_lock.try_lock().is_err()
            || self
                .latest_report
                .borrow()
                .as_ref()
                .is_some_and(|r| r.latched && r.state == NukeTaskState::Canceling)
    }
    pub(crate) fn defer_removal(&self, id: StrategyId) -> bool {
        if let Some(ids) = self.deferred_removals.borrow_mut().as_mut() {
            ids.insert(id);
            return true;
        }
        false
    }
    fn finish_removals(&self, ctx: &LiveNodeContext, failures: &mut Vec<String>) {
        if let Some(ids) = self.deferred_removals.take() {
            for id in ids {
                if let Err(e) = ctx.node.controller.borrow_mut().remove_strategy(&id) {
                    failures.push(format!("remove frozen strategy {id}: {e}"));
                }
            }
        }
    }
    pub(crate) fn latest_report(&self) -> Option<NukeReport> {
        self.latest_report.borrow().clone()
    }
    pub(crate) fn status_summary(&self, latched: bool) -> Option<NukeStatusSummary> {
        self.latest_report
            .borrow()
            .as_ref()
            .map(|r| r.to_status_summary(latched))
    }
    pub(crate) fn sync_latched_flag(&self, latched: bool) {
        if let Some(r) = self.latest_report.borrow_mut().as_mut() {
            r.latched = latched;
        }
    }
    // A send can finish after the bounded sweep. Match only the affected ID,
    // never cancel an unrelated reduce-only order submitted after the stop.
    pub(crate) fn cancel_late_ack(
        &self,
        ctx: &LiveNodeContext,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        cid: ClientOrderId,
        vid: VenueOrderId,
    ) {
        {
            let mut report = self.latest_report.borrow_mut();
            let Some(report) = report
                .as_mut()
                .filter(|r| r.latched && r.verified_at_ms.is_none())
            else {
                return;
            };
            let Some(item) = report.canceled_orders.iter_mut().find(|item| {
                item.client_order_id.as_deref() == Some(cid.as_str())
                    && (item.status == "awaiting_ack"
                        || (item.status == "cancel_sent"
                            && item.venue_order_id.as_deref() != Some(vid.as_str())))
            }) else {
                return;
            };
            item.venue_order_id = Some(vid.to_string());
            item.status = "cancel_sent".into();
            report.updated_at_ms = now_ms();
        }
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::CancelOrder(CancelOrder::new(
                ctx.trader_id,
                None,
                strategy_id,
                instrument_id,
                cid,
                Some(vid),
                UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
                None,
                None,
            )),
        );
    }

    pub(crate) fn confirm_late_terminal(&self, ctx: &LiveNodeContext, cid: ClientOrderId) {
        let mut latest = self.latest_report.borrow_mut();
        let Some(report) = latest
            .as_mut()
            .filter(|r| r.latched && r.state == NukeTaskState::Canceling)
        else {
            return;
        };
        let cache = ctx.node.cache.borrow();
        let Some(order) = cache.order(&cid).filter(|o| o.is_closed()) else {
            return;
        };
        let mut matched = false;
        for item in &mut report.canceled_orders {
            if item.client_order_id.as_deref() == Some(cid.as_str())
                && matches!(item.status.as_str(), "awaiting_ack" | "cancel_sent")
            {
                item.status = format!("{:?}", order.status()).to_ascii_lowercase();
                item.filled_qty = order.filled_qty().as_decimal();
                matched = true;
            }
        }
        if !matched {
            return;
        }
        report.updated_at_ms = now_ms();
        if let Err(reason) = self.report_generation.get().current(ctx) {
            report.failure_reasons.push(reason.to_string());
            report.state = NukeTaskState::HaltedForManualReview;
            return;
        }
        let scope = report.instrument_scope.as_deref().map(InstrumentId::from);
        if ctx.twap_in_flight() {
            report.failure_reasons.push(UNCONFIRMED_TWAP.into());
            report.state = NukeTaskState::HaltedForManualReview;
            return;
        }
        report.failure_reasons.extend(ctx.uncovered_twaps(scope));
        if !report.failure_reasons.is_empty() {
            report.state = NukeTaskState::HaltedForManualReview;
            return;
        }
        if !report.force_close_all
            && report.failure_reasons.is_empty()
            && !report
                .canceled_orders
                .iter()
                .any(|o| matches!(o.status.as_str(), "cancel_sent" | "awaiting_ack"))
            && cache
                .orders_open(None, scope.as_ref(), None, None, None)
                .is_empty()
            && cache
                .orders_inflight(None, scope.as_ref(), None, None, None)
                .is_empty()
        {
            report.state = NukeTaskState::CompletedLatched;
            report.verified_at_ms = Some(report.updated_at_ms);
        }
    }

    fn live_participants(&self) -> Vec<Rc<dyn EmergencyStopParticipant>> {
        let mut live = Vec::new();
        self.participants
            .borrow_mut()
            .retain(|w| match w.upgrade() {
                Some(rc) => {
                    live.push(rc);
                    true
                }
                None => false,
            });
        live
    }
}

pub struct NukeManager<'a> {
    ctx: &'a LiveNodeContext,
}
impl<'a> NukeManager<'a> {
    #[must_use]
    pub const fn new(ctx: &'a LiveNodeContext) -> Self {
        Self { ctx }
    }
    pub async fn execute_nuke(
        &self,
        all: bool,
        force_close_all: bool,
        scope: Option<InstrumentId>,
    ) -> Result<NukeReport, CommandError> {
        execute_kill_switch(self.ctx, if all { None } else { scope }, force_close_all).await
    }
}

struct EmergencyReadGuard<'a>(&'a LiveNodeContext);

impl Drop for EmergencyReadGuard<'_> {
    fn drop(&mut self) {
        let state = &self.0.execution.nuke_state;
        state.finish_removals(self.0, &mut Vec::new());
        self.0.finish_nuke_twaps();
        state.transition(false);
    }
}

pub async fn execute_kill_switch(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    force_close: bool,
) -> Result<NukeReport, CommandError> {
    let _guard = ctx.execution.nuke_state.run_lock.lock().await;
    // Invalidate queued resumes under the gate lock before publishing the
    // LocalSet flag. Reset never releases this session latch.
    ctx.execution
        .risk_gate
        .latch_emergency(&ctx.node.risk_engine);
    ctx.execution.nuke_state.transition(true);
    if force_close {
        ctx.execution
            .nuke_state
            .deferred_removals
            .replace(Some(HashSet::new()));
    }
    let reset = EmergencyReadGuard(ctx);
    // Keep the joined venue and TWAP futures off the daemon command stack.
    // Every manual command carries the largest dispatch branch, even
    // when a caller is only placing or querying a plan. Keep the complete
    // emergency state machine off those nested Windows thread stacks.
    velo_venues::hyperliquid::critical(Box::pin(run_kill_switch_inner(
        ctx,
        scope,
        force_close,
        reset,
    )))
    .await
}

// An image belongs to exactly one sweep. Capture before any await,
// including participant freezes and the concurrent TWAP discovery.
#[derive(Clone, Copy, PartialEq)]
struct SweepStamp {
    generation: AccountGeneration,
    private_revision: u64,
    twap_observation: u64,
    stream: Option<crate::live_host::TwapStream>,
}

impl SweepStamp {
    fn capture(ctx: &LiveNodeContext) -> Option<Self> {
        let handle = ctx.venue.adapter.as_ref()?.execution_handle()?;
        Some(Self {
            generation: AccountGeneration::capture(ctx),
            private_revision: handle.gates.private_revision(),
            twap_observation: ctx.twap_observation(),
            stream: ctx.twap_stream(),
        })
    }

    fn current(self, ctx: &LiveNodeContext) -> bool {
        self.generation.current(ctx).is_ok() && Some(self) == Self::capture(ctx)
    }
}

#[derive(Default)]
struct CancelSweep {
    stamp: Option<SweepStamp>,
    image: Option<Box<nautilus_model::reports::ExecutionMassStatus>>,
    builders: Vec<String>,
    seen_venue_ids: HashSet<(InstrumentId, VenueOrderId)>,
    sent_without_venue_id: HashSet<ClientOrderId>,
    orders: Vec<NukeOrderSummary>,
}
impl CancelSweep {
    fn reusable(
        &self,
        ctx: &LiveNodeContext,
    ) -> Option<(SweepStamp, &nautilus_model::reports::ExecutionMassStatus)> {
        let stamp = self.stamp?;
        let image = self.image.as_deref()?;
        (self.orders.is_empty() && stamp.current(ctx)).then_some((stamp, image))
    }

    fn dispatch(&mut self, ctx: &LiveNodeContext, scope: Option<InstrumentId>) -> bool {
        let Self {
            seen_venue_ids,
            sent_without_venue_id,
            orders: canceled_orders,
            stamp,
            ..
        } = self;
        let mut by_inst = HashMap::<InstrumentId, Vec<CancelOrder>>::new();
        let ts_now = get_atomic_clock_realtime().get_time_ns();
        let cache = ctx.node.cache.borrow();
        let open = cache.orders_open(None, scope.as_ref(), None, None, None);
        let unresolved = !open.is_empty()
            || !cache
                .orders_inflight(None, scope.as_ref(), None, None, None)
                .is_empty();
        if unresolved {
            *stamp = None;
        }
        for o in open {
            let fresh = match o.venue_order_id() {
                Some(vid) => seen_venue_ids.insert((o.instrument_id(), vid)),
                None => sent_without_venue_id.insert(o.client_order_id()),
            };
            if !fresh {
                continue;
            }
            by_inst
                .entry(o.instrument_id())
                .or_default()
                .push(CancelOrder::new(
                    ctx.trader_id,
                    None,
                    o.strategy_id(),
                    o.instrument_id(),
                    o.client_order_id(),
                    o.venue_order_id(),
                    UUID4::new(),
                    ts_now,
                    None,
                    None,
                ));
            canceled_orders.push(NukeOrderSummary {
                instrument: o.instrument_id().to_string(),
                client_order_id: Some(o.client_order_id().to_string()),
                venue_order_id: o.venue_order_id().map(|v| v.to_string()),
                cloid: None,
                side: format!("{:?}", o.order_side()).to_lowercase(),
                quantity: o.quantity().as_decimal(),
                filled_qty: o.filled_qty().as_decimal(),
                status: "cancel_sent".to_owned(),
                message: None,
            });
        }
        drop(cache);
        for (inst_id, cancels) in &by_inst {
            for chunk in cancels.chunks(MAX_BATCH_CANCEL) {
                msgbus::send_trading_command(
                    MessagingSwitchboard::exec_engine_queue_execute(),
                    TradingCommand::CancelOrders(BatchCancelOrders::new(
                        ctx.trader_id,
                        None,
                        StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                        *inst_id,
                        chunk.to_vec(),
                        UUID4::new(),
                        ts_now,
                        None,
                        None,
                    )),
                );
            }
        }
        unresolved
    }

    async fn dispatch_venue(
        &mut self,
        ctx: &LiveNodeContext,
        adapter: &HyperliquidAdapter,
        instruments: &[InstrumentAny],
        scope: Option<InstrumentId>,
        confirmation_deadline: Instant,
        failure_reasons: &mut Vec<String>,
    ) {
        // Reading every DEX can take longer than a cancel ACK. Keep the
        // original deadline for orders already sent, even during discovery.
        let client = self
            .stamp
            .map(|_| ClientId::from(ctx.primary_venue.as_str()));
        let read = HyperliquidWebSocketClient::snapshot_until(
            Instant::now() + VENUE_QUERY_TIMEOUT,
            adapter.query_order_sweep(instruments, scope, client),
        );
        tokio::pin!(read);
        let result = tokio::select! {
            result = &mut read => result,
            () = tokio::time::sleep_until(confirmation_deadline) => {
                if self.dispatch(ctx, scope) {
                    failure_reasons.push("cancel confirmation timed out".into());
                }
                read.await
            }
        };
        match result {
            Ok(Ok(sweep)) => {
                self.builders = sweep.builders;
                self.image = sweep.image;
                let venue_orders = sweep.orders;
                let cancel_deadline = Instant::now() + CANCEL_CONFIRM_WAIT;
                let inst_map: HashMap<_, _> = instruments.iter().map(|i| (i.id(), i)).collect();
                if venue_orders.iter().any(|o| {
                    scope.is_none_or(|id| o.instrument_id == id)
                        && !inst_map.contains_key(&o.instrument_id)
                }) {
                    failure_reasons.push("unresolved instrument in open orders".into());
                }
                let futs: Vec<_> = venue_orders
                    .into_iter()
                    .filter(|o| {
                        scope.is_none_or(|id| o.instrument_id == id)
                            && self.seen_venue_ids.insert((
                                o.instrument_id,
                                VenueOrderId::from(o.venue_order_id.as_str()),
                            ))
                    })
                    .filter_map(|o| {
                        inst_map
                            .get(&o.instrument_id)
                            .copied()
                            .map(|inst| (o, inst))
                    })
                    .map(|(o, inst)| async move {
                        (
                            o.clone(),
                            timeout_at(
                                cancel_deadline,
                                adapter.cancel_venue_order(inst, &o.venue_order_id),
                            )
                            .await,
                        )
                    })
                    .collect();
                for (o, res) in join_all(futs).await {
                    let (status, msg) = match res {
                        Ok(Ok(())) => ("canceled".to_owned(), None),
                        Ok(Err(e)) => ("failed".to_owned(), Some(e.to_string())),
                        Err(_) => ("timeout".to_owned(), Some("cancel timed out".to_owned())),
                    };
                    if let Some(m) = &msg {
                        failure_reasons.push(format!("cancel {} failed: {m}", o.venue_order_id));
                    }
                    self.orders.push(NukeOrderSummary {
                        instrument: o.instrument_id.to_string(),
                        client_order_id: None,
                        venue_order_id: Some(o.venue_order_id),
                        cloid: o.cloid,
                        side: format!("{:?}", o.side).to_lowercase(),
                        quantity: o.quantity,
                        filled_qty: o.filled_qty,
                        status,
                        message: msg,
                    });
                }
            }
            Ok(Err(e)) => failure_reasons.push(format!("venue_open_orders_failed: {e}")),
            Err(detail) => failure_reasons.push(format!("venue_open_orders_timeout: {detail}")),
        }
    }
}

// TWAPs are scheduled at the venue and absent from the open-order snapshot.
// A terminal event stops future scheduling. A slice may still be settling.
fn confirmed_twap<'a>(plan: &VenueTwap, history: &'a [VenueTwap]) -> Option<&'a VenueTwap> {
    history.iter().find(|row| {
        row.twap_id == plan.twap_id
            && row.coin == plan.coin
            && row.side == plan.side
            && row.quantity == plan.quantity
            && row.reduce_only == plan.reduce_only
            && row.minutes == plan.minutes
            && row.randomize == plan.randomize
            && row.started_at_ms == plan.started_at_ms
            && row.updated_at_ms >= plan.updated_at_ms
            && row.executed_quantity >= plan.executed_quantity
            && !row.is_active()
    })
}

fn missing_twap(
    tracked: impl IntoIterator<Item = u64>,
    history: &[VenueTwap],
    coin: Option<&str>,
) -> Option<u64> {
    let visible: HashSet<_> = history
        .iter()
        .filter(|row| coin.is_none_or(|c| c == row.coin))
        .map(|row| row.twap_id)
        .collect();
    tracked.into_iter().find(|id| !visible.contains(id))
}

async fn cancel_twaps(
    ctx: &LiveNodeContext,
    adapter: &HyperliquidAdapter,
    instruments: &[InstrumentAny],
    scope: Option<InstrumentId>,
    tracked: Vec<u64>,
    deadline: Instant,
    orders: &mut Vec<NukeOrderSummary>,
) -> Result<(), String> {
    let scoped_coin = scope
        .map(|id| {
            instruments
                .iter()
                .find(|i| i.id() == id)
                .map(Instrument::raw_symbol)
                .ok_or_else(|| format!("missing TWAP instrument {id}"))
        })
        .transpose()?;
    let discovery_deadline = Instant::now() + VENUE_QUERY_TIMEOUT;
    let in_scope = |row: &VenueTwap| scoped_coin.is_none_or(|coin| coin.as_str() == row.coin);
    let history = async || {
        timeout_at(deadline, ctx.read_native_history(adapter))
            .await
            .map_err(|_| "TWAP history timed out".to_owned())?
            .map_err(|e| format!("TWAP history unavailable: {e}"))
            .inspect(|rows| ctx.record_twap_evidence(rows))
    };
    // Poll the child transport alongside a scoped discovery, never
    // delaying a visible cancel for its completion. On a changed parent
    // we still need a new child window after observing that change.
    let before = (ctx.twap_observation(), ctx.twap_stream());
    let overlap = scope.is_some() && ctx.can_overlap_children();
    let page = adapter.read_twap_slice_page();
    tokio::pin!(page);
    let parents = history();
    tokio::pin!(parents);
    let (mut initial, early) = tokio::select! {
        rows = &mut parents => (rows?, None),
        data = &mut page, if overlap => (parents.await?, Some(data)),
    };
    // A successful submission can precede its first history row. Preserve
    // locally known IDs from both sides of the read, even during recovery.
    let missing = missing_twap(
        tracked.into_iter().chain(ctx.tracked_twap_ids(scope)),
        &initial,
        scoped_coin.as_ref().map(|c| c.as_str()),
    );
    let mut targets = Vec::new();
    let mut unresolved = None;
    for row in initial.iter().filter(|t| in_scope(t) && t.is_active()) {
        let mut matches = instruments
            .iter()
            .filter(|i| i.raw_symbol().as_str() == row.coin);
        if let Some(inst) = matches.next()
            && matches.next().is_none()
        {
            targets.push((row, inst));
        } else {
            unresolved = Some(format!(
                "unresolved market for TWAP {} on {}",
                row.twap_id, row.coin
            ));
        }
    }
    if targets.is_empty() {
        // The terminal parent may already have fallen out of history.
        // Preserve child evidence even when this scan has nothing to cancel.
        // Discovery and cancel confirmation have separate budgets, as for
        // ordinary orders. Under shared venue throttling the empty scan can
        // still be awaiting its slice window at the confirmation deadline.
        // Continue the same read only if there is nothing to confirm.
        let read = async {
            if overlap {
                let raw = match early {
                    Some(data) => data,
                    None => page.await,
                };
                let window = ctx
                    .consume_twap_page(adapter, &mut initial, Some(raw))
                    .await?;
                if before == (ctx.twap_observation(), ctx.twap_stream()) {
                    return Ok(window);
                }
            }
            ctx.refresh_twap_slices(adapter, &mut initial).await
        };
        tokio::pin!(read);
        let result = match timeout_at(deadline, &mut read).await {
            Ok(result) => result,
            Err(_) => {
                let pending = {
                    let cache = ctx.node.cache.borrow();
                    !cache
                        .orders_open(None, scope.as_ref(), None, None, None)
                        .is_empty()
                        || !cache
                            .orders_inflight(None, scope.as_ref(), None, None, None)
                            .is_empty()
                };
                if pending || ctx.twap_in_flight() || missing.is_some() || unresolved.is_some() {
                    return Err("TWAP slices timed out".to_owned());
                }
                timeout_at(discovery_deadline, read)
                    .await
                    .map_err(|_| "TWAP slices timed out".to_owned())?
            }
        };
        result.map_err(|e| format!("TWAP slices unavailable: {e}"))?;
    } else {
        // The ordinary monitor must still see other plans, conflicting
        // terminals and every abandoned or unverified cancellation.
        let watches = adapter.execution_handle().map(|handle| {
            let watches: Vec<_> = targets
                .iter()
                .map(|(plan, _)| handle.gates.watch_twap_cancel(plan.twap_id))
                .collect();
            (handle, watches)
        });
        let requests = targets.iter().map(|(t, inst)| async move {
            ctx.record_twap_sweep_attempt(t, inst.id());
            timeout_at(deadline, adapter.cancel_twap(inst, t.twap_id)).await
        });
        for ((t, inst), result) in targets.iter().zip(join_all(requests).await) {
            let message = match result {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(e.to_string()),
                Err(_) => Some("TWAP cancellation timed out".to_owned()),
            };
            orders.push(NukeOrderSummary {
                instrument: inst.id().to_string(),
                client_order_id: None,
                venue_order_id: Some(format!("twap:{}", t.twap_id)),
                cloid: None,
                side: format!("{:?}", t.side).to_ascii_lowercase(),
                quantity: t.quantity,
                filled_qty: t.executed_quantity,
                status: "unconfirmed".into(),
                message,
            });
        }
        // Even a speculative page that arrived before discovery can
        // expose conflicting children. Process it after dispatch without
        // allowing it to replace the independent post-cancel window.
        let early_error = if let Some(raw) = early {
            ctx.consume_twap_page(adapter, &mut initial.clone(), Some(raw))
                .await
                .err()
                .map(|e| format!("TWAP slices unavailable: {e}"))
        } else {
            None
        };
        let mut first_poll = true;
        let confirmation = loop {
            let mut latest = match history().await {
                Ok(rows) => rows,
                Err(reason) => break Err(reason),
            };
            // Capture the first post-cancel window even if a parent has
            // disappeared. Thereafter poll only history until confirmation.
            if first_poll
                || targets.iter().all(|(plan, _)| {
                    ctx.twap_cancel_conflicted(plan.twap_id)
                        || confirmed_twap(plan, &latest).is_some()
                })
            {
                first_poll = false;
                match timeout_at(deadline, ctx.refresh_twap_slices(adapter, &mut latest)).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => break Err(format!("TWAP slices unavailable: {e}")),
                    Err(_) => break Err("TWAP slices timed out".to_owned()),
                }
            }
            let mut pending = None;
            for ((plan, _), summary) in targets.iter().zip(orders.iter_mut()) {
                // A clean scan/confirmation pair cannot override earlier
                // contradictory evidence. Keep polling the other plans.
                if ctx.twap_cancel_conflicted(plan.twap_id) {
                    continue;
                }
                if let Some(row) = confirmed_twap(plan, &latest) {
                    summary.filled_qty = row.executed_quantity;
                    summary.status = match row.status.as_str() {
                        "terminated" => "canceled".into(),
                        _ => row.status.clone(),
                    };
                    summary.message = None;
                } else {
                    pending = Some(plan.twap_id);
                }
            }
            let Some(id) = pending else {
                if let Some(row) = latest.iter().find(|r| in_scope(r) && r.is_active()) {
                    break Err(format!(
                        "TWAP {} still active after cancellation",
                        row.twap_id
                    ));
                }
                if let Some((handle, watches)) = &watches {
                    for watch in watches {
                        match VenueTwap::cancel_terminal(handle, watch) {
                            Ok(Some(row))
                                if confirmed_twap(&row, &latest).is_some_and(|r| {
                                    r.status == row.status
                                        && r.executed_notional >= row.executed_notional
                                        && !r.slices_truncated
                                        && !ctx.twap_cancel_conflicted(row.twap_id)
                                }) =>
                            {
                                watch.committed_terminal(handle.gates.connection.state().generation)
                            }
                            Ok(None) => {}
                            _ => {
                                return Err("Conflicting private TWAP cancellation evidence".into());
                            }
                        }
                    }
                }
                break Ok(());
            };
            let Some(handle) = adapter.execution_handle() else {
                break Err(format!("unconfirmed cancellation of TWAP {id}"));
            };
            // The watchdog covers a missing private event. A receipt alone
            // never establishes a terminal plan.
            let until = (Instant::now() + Duration::from_secs(1)).min(deadline);
            let _ = timeout_at(until, handle.gates.twap_cancel_activity.notified()).await;
            if Instant::now() >= deadline {
                break Err(format!("unconfirmed cancellation of TWAP {id}"));
            }
        };
        // Even a rejected history or slice read can prove a contradiction,
        // including for an item that a previous poll appeared to confirm.
        let mut failures: Vec<_> = confirmation.err().into_iter().chain(early_error).collect();
        for ((plan, _), summary) in targets.iter().zip(orders.iter_mut()) {
            if ctx.twap_cancel_conflicted(plan.twap_id) {
                let reason = format!(
                    "Contradictory TWAP evidence for {}, cancellation unconfirmed",
                    plan.twap_id
                );
                summary.status = "unconfirmed".into();
                summary.message = Some(reason.clone());
                failures.push(reason);
            }
        }
        if !failures.is_empty() {
            return Err(failures.join(", "));
        }
    }
    // Still attempt all visible cancels before reporting a missing plan.
    if let Some(id) = missing {
        return Err(format!("TWAP {id} not found in scoped venue history"));
    }
    // A retry may see only clean terminal rows and have no new targets.
    // Propagate the earlier failure without marking unrelated items.
    if let Some(id) = ctx.invalid_twap_window() {
        return Err(format!(
            "Contradictory TWAP evidence for {id}, manual review required"
        ));
    }
    unresolved.map_or(Ok(()), Err)
}

// Created only after a successful dispatch and borrowed by the final
// verification of that invocation. Never stored in session state.
#[derive(Clone, Copy)]
pub(crate) struct SubmittedClose {
    pub(crate) attempt: usize,
    pub(crate) cid: ClientOrderId,
    pub(crate) position_id: PositionId,
    pub(crate) opening_order_id: ClientOrderId,
    pub(crate) strategy_id: StrategyId,
    pub(crate) instrument_id: InstrumentId,
    pub(crate) position_side: OrderSide,
    pub(crate) qty: Decimal,
}

async fn run_kill_switch_inner(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    force_close: bool,
    reset: EmergencyReadGuard<'_>,
) -> Result<NukeReport, CommandError> {
    let started_ms = now_ms();
    let mut failure_reasons = Vec::new();
    let generation = AccountGeneration::capture(ctx);
    let pending_recovery = match generation.current(ctx) {
        Err(
            reason @ StaleAccountReason::ReconciliationPending {
                snapshot_current: true,
                ..
            },
        ) if !force_close && ctx.execution.risk_gate.reconcile_pending() => Some(reason),
        Err(reason) => {
            failure_reasons.push(reason.to_string());
            None
        }
        Ok(()) => None,
    };

    let mut sweep = CancelSweep::default();
    let quiet = (scope.is_none() && force_close && failure_reasons.is_empty())
        .then(|| ctx.quiet_twap_stream())
        .flatten();
    if force_close && ctx.venue.live_execution_enabled {
        sweep.stamp = SweepStamp::capture(ctx);
    }

    // A pending submission can become visible only after the venue sweep.
    let twap_pending = ctx.cancel_pending_twap(scope);
    let tracked_twaps = ctx.tracked_twap_ids(scope);
    let participants = ctx.execution.nuke_state.live_participants();
    let frozen_participants: Vec<NukeParticipantSummary> = join_all(
        participants
            .iter()
            .map(|p| async { NukeParticipantSummary::from(p.freeze_and_cancel_pending().await) }),
    )
    .await;
    for participant in &frozen_participants {
        failure_reasons.extend(
            participant
                .errors
                .iter()
                .map(|e| format!("freeze {}: {e}", participant.participant)),
        );
    }
    let participant_canceled = frozen_participants
        .iter()
        .any(|p| p.canceled_pending_count != 0);
    if participant_canceled || twap_pending || !tracked_twaps.is_empty() {
        sweep.stamp = None;
    }
    // Local cancellations and native TWAP cancellations start immediately.
    let cancel_deadline = Instant::now()
        + if force_close {
            CANCEL_CONFIRM_WAIT
        } else {
            VENUE_QUERY_TIMEOUT
        };
    sweep.dispatch(ctx, scope);
    if ctx.venue.live_execution_enabled
        && let Some(adapter) = &ctx.venue.adapter
    {
        let instruments: Vec<InstrumentAny> = {
            let c = ctx.node.cache.borrow();
            match scope {
                Some(id) => c.instrument(&id).cloned().into_iter().collect(),
                None => c
                    .instruments(&ctx.primary_venue, None)
                    .into_iter()
                    .cloned()
                    .collect(),
            }
        };
        let mut twap_orders = Vec::new();
        // An uninterrupted terminal-only stream can cover discovery
        // through the *new* order barrier. Any change, gap, or uncertainty
        // requires the full independent TWAP sweep. In particular, nothing
        // in this branch can authorize a close or certify a write.
        let venue = sweep.dispatch_venue(
            ctx,
            adapter,
            &instruments,
            scope,
            cancel_deadline,
            &mut failure_reasons,
        );
        let twap_result = {
            let twaps = Box::pin(cancel_twaps(
                ctx,
                adapter,
                &instruments,
                scope,
                tracked_twaps,
                cancel_deadline,
                &mut twap_orders,
            ));
            if quiet.is_some() && !participant_canceled && !twap_pending {
                venue.await;
                if quiet == ctx.quiet_twap_stream() && failure_reasons.is_empty() {
                    Ok(())
                } else {
                    twaps.await
                }
            } else {
                // Start both sweeps immediately for live or unproven plans.
                tokio::join!(venue, twaps).1
            }
        };
        sweep.orders.extend(twap_orders);
        if let Err(reason) = twap_result {
            failure_reasons.push(reason);
        }
    }

    let (mut close_attempts, mut residual_positions) = (Vec::new(), Vec::new());
    let deadline = cancel_deadline;
    // A Submitted order is not in orders_open yet. Re-scan after every yield;
    // a replacement with a new venue ID must receive a new cancel too.
    let unresolved = loop {
        let pending = sweep.dispatch(ctx, scope);
        if !pending || Instant::now() >= deadline {
            break pending;
        }
        if timeout_at(deadline, ctx.execution.nuke_state.order_changed.notified())
            .await
            .is_err()
        {
            break sweep.dispatch(ctx, scope);
        }
    };
    if twap_pending || ctx.twap_in_flight() {
        failure_reasons.push(UNCONFIRMED_TWAP.into());
    }
    if unresolved
        && force_close
        && !failure_reasons
            .iter()
            .any(|r| r == "cancel confirmation timed out")
    {
        failure_reasons.push("cancel confirmation timed out".into());
    }
    // Cancel first. An older in-flight image cannot cover this terminal.
    // Keep the latch and run_lock, but release the emergency reader fence
    // before joining the new account image. This branch never sends a close.
    if let Some(reason) = pending_recovery {
        if failure_reasons.is_empty()
            && !unresolved
            && ctx.local_nuke_terminal(scope)
            && AccountGeneration::capture(ctx) == generation
        {
            drop(reset);
            if let Err(error) = Box::pin(ctx.reconcile_account_recovery_if_needed()).await {
                failure_reasons.push(error);
            }
            if ctx.local_nuke_terminal(scope) {
                failure_reasons.push("TWAP terminal not committed after cancellation".into());
            }
        } else {
            failure_reasons.push(reason.to_string());
        }
    }
    // A confirmed cancel can overtake the account sync of a direct WS
    // opening. Verify after the cancel, without ever sending a close here.
    if !force_close && failure_reasons.is_empty() && !ctx.uncovered_twaps(scope).is_empty() {
        let observation = ctx.twap_observation();
        let image = read_close_snapshot_including(
            ctx,
            scope,
            generation,
            Instant::now() + VENUE_QUERY_TIMEOUT,
            true,
            &sweep.builders,
        )
        .await;
        match image {
            Ok(Some(image)) => {
                if let Err(reason) = ctx.verify_nuke_twaps(&image.net, scope, observation) {
                    failure_reasons.push(reason);
                }
            }
            Ok(None) => {}
            Err(reason) => failure_reasons.push(reason),
        }
    }
    let mut submitted_closes = Vec::new();
    let mut verified_empty = None;
    let mut verified_positions = false;
    if force_close && failure_reasons.is_empty() {
        let (targets, verified) = collect_close_targets(
            ctx,
            scope,
            generation,
            Instant::now() + VENUE_QUERY_TIMEOUT,
            CloseCheck::Initial(&mut sweep),
            &mut failure_reasons,
            &mut residual_positions,
        )
        .await;
        verified_positions = verified;
        // Ownership is market-local. A rejected market is recorded with
        // its residual, but cannot veto an independently proven market.
        // Account-wide verification errors return no targets at all.
        let market_failures = failure_reasons.len();
        if sweep.dispatch(ctx, scope) {
            failure_reasons.push("new order during position verification".into());
        }
        if targets.is_empty() && failure_reasons.is_empty() {
            verified_empty = sweep.reusable(ctx).map(|(stamp, _)| stamp);
        }
        // Any subsequent verification must fetch a new image.
        sweep.image = None;
        for (idx, target) in targets.into_iter().enumerate() {
            if failure_reasons.len() == market_failures
                && let Err(reason) = generation.current(ctx)
            {
                failure_reasons.push(reason.to_string());
            }
            if failure_reasons.len() != market_failures {
                residual_positions.push(target.residual());
                continue;
            }
            let CloseTarget {
                inst,
                side,
                qty,
                owner,
                position_id,
                opening_order_id,
            } = target;
            let (inst_id, side_s) = (inst.id(), format!("{side:?}").to_lowercase());
            match submit_reduce_only_close(ctx, &inst, side, qty, owner, position_id) {
                Ok(cid) => {
                    submitted_closes.push(SubmittedClose {
                        attempt: close_attempts.len(),
                        cid,
                        position_id,
                        opening_order_id,
                        strategy_id: owner,
                        instrument_id: inst_id,
                        position_side: side,
                        qty: qty.normalize(),
                    });
                    close_attempts.push(NukeCloseAttempt {
                        instrument: inst_id.to_string(),
                        action_id: format!("close-{idx}-{cid}"),
                        side: side_s,
                        requested_qty: qty.normalize(),
                        filled_qty: Decimal::ZERO,
                        status: "submitted".to_owned(),
                        venue_order_id: None,
                        message: None,
                    });
                }
                Err(err) => {
                    failure_reasons.push(format!("close {inst_id} failed: {}", err.message));
                    close_attempts.push(NukeCloseAttempt {
                        instrument: inst_id.to_string(),
                        action_id: format!("close-{idx}"),
                        side: side_s.clone(),
                        requested_qty: qty.normalize(),
                        filled_qty: Decimal::ZERO,
                        status: "failed".to_owned(),
                        venue_order_id: None,
                        message: Some(err.message),
                    });
                    residual_positions.push(NukeResidualPosition {
                        instrument: inst_id.to_string(),
                        side: side_s,
                        quantity: qty.normalize(),
                        unattributed: false,
                    });
                }
            }
        }
        if !submitted_closes.is_empty() {
            let deadline = Instant::now() + CANCEL_CONFIRM_WAIT;
            while Instant::now() < deadline
                && submitted_closes.iter().any(|sent| {
                    ctx.node
                        .cache
                        .borrow()
                        .order(&sent.cid)
                        .is_none_or(|o| !o.is_closed())
                })
            {
                if timeout_at(deadline, ctx.execution.nuke_state.order_changed.notified())
                    .await
                    .is_err()
                {
                    break;
                }
            }
            let cache = ctx.node.cache.borrow();
            for sent in &submitted_closes {
                let attempt = &mut close_attempts[sent.attempt];
                let (cid, inst_id, req_qty) = (sent.cid, sent.instrument_id, sent.qty);
                let side_s = attempt.side.clone();
                if let Some(ord) = cache.order(&cid) {
                    attempt.filled_qty = ord.filled_qty().as_decimal().normalize();
                    attempt.venue_order_id = ord.venue_order_id().map(|v| v.to_string());
                    attempt.status = format!("{:?}", ord.status()).to_ascii_lowercase();
                    let rem = (req_qty - attempt.filled_qty).max(Decimal::ZERO);
                    if !ord.is_closed() || rem > Decimal::ZERO {
                        let msg = if !ord.is_closed() {
                            "close confirmation timed out".to_owned()
                        } else {
                            format!("residual {rem} after {}", attempt.status)
                        };
                        failure_reasons.push(format!("close {inst_id} {msg}"));
                        attempt.message = Some(msg);
                        if rem > Decimal::ZERO {
                            residual_positions.push(NukeResidualPosition {
                                instrument: inst_id.to_string(),
                                side: side_s,
                                quantity: rem,
                                unattributed: false,
                            });
                        }
                    }
                } else {
                    attempt.status = "unknown".to_owned();
                    attempt.message = Some("close order missing from cache".to_owned());
                    failure_reasons.push(format!("close {inst_id} outcome unknown"));
                    residual_positions.push(NukeResidualPosition {
                        instrument: inst_id.to_string(),
                        side: side_s,
                        quantity: req_qty,
                        unattributed: false,
                    });
                }
            }
        }
    }

    // No action and no new observation since a fully verified empty sweep.
    // Every write (including a TWAP cancellation) requires a fresh final image.
    let acted = participant_canceled || !sweep.orders.is_empty() || !close_attempts.is_empty();
    if force_close
        && (acted
            || (failure_reasons.is_empty()
                && !verified_empty.is_some_and(|stamp| stamp.current(ctx))))
    {
        let (remaining, verified) = collect_close_targets(
            ctx,
            scope,
            generation,
            Instant::now() + VENUE_QUERY_TIMEOUT,
            CloseCheck::Final(&submitted_closes, &sweep.builders),
            &mut failure_reasons,
            &mut residual_positions,
        )
        .await;
        verified_positions = verified;
        for target in remaining {
            failure_reasons.push(format!("residual position on {}", target.inst.id()));
            residual_positions.push(target.residual());
        }
    }
    sweep.dispatch(ctx, scope);
    ctx.execution
        .nuke_state
        .finish_removals(ctx, &mut failure_reasons);
    if let Err(reason) = generation.current(ctx) {
        verified_positions = false;
        if !failure_reasons.contains(&reason.to_string()) {
            failure_reasons.push(reason.to_string());
        }
        // An outside position itself invalidates the opening snapshot.
        // Preserve that veto and the latch. A fresh, read-only proof may
        // report exposure, but must never produce an executable target.
        if scope.is_none()
            && force_close
            && matches!(reason, StaleAccountReason::ReconciliationPending { .. })
            && let Some(handle) = ctx
                .venue
                .adapter
                .as_ref()
                .and_then(|a| a.execution_handle())
            && let Some(outside) = handle.gates.out_of_scope_position()
        {
            let only_snapshot_veto = failure_reasons.len() == 1;
            failure_reasons.push(outside.to_string());
            match Box::pin(verify_quarantined_residuals(
                ctx,
                generation,
                &sweep.builders,
            ))
            .await
            {
                Ok(rows) => {
                    residual_positions = rows;
                    verified_positions = only_snapshot_veto
                        && !ctx.twap_in_flight()
                        && ctx.invalid_twap_window().is_none()
                        && ctx.uncovered_twaps(None).is_empty();
                }
                Err(detail) => failure_reasons.push(detail),
            }
        }
    }
    if ctx.twap_in_flight() && !failure_reasons.iter().any(|r| r == UNCONFIRMED_TWAP) {
        failure_reasons.push(UNCONFIRMED_TWAP.into());
    }
    let mut canceled_orders = sweep.orders;
    let cache = ctx.node.cache.borrow();
    let inflight = cache.orders_inflight(None, scope.as_ref(), None, None, None);
    for order in &inflight {
        if order.status() == nautilus_model::enums::OrderStatus::Submitted {
            canceled_orders.push(NukeOrderSummary {
                instrument: order.instrument_id().to_string(),
                client_order_id: Some(order.client_order_id().to_string()),
                venue_order_id: None,
                cloid: None,
                side: format!("{:?}", order.order_side()).to_ascii_lowercase(),
                quantity: order.quantity().as_decimal(),
                filled_qty: order.filled_qty().as_decimal(),
                status: "awaiting_ack".into(),
                message: None,
            });
        }
    }
    for item in &mut canceled_orders {
        if item.status == "cancel_sent"
            && let Some(cid) = item.client_order_id.as_deref()
            && let Some(order) = cache.order(&ClientOrderId::from(cid))
            && order.is_closed()
        {
            item.status = format!("{:?}", order.status()).to_ascii_lowercase();
            item.filled_qty = order.filled_qty().as_decimal();
        }
    }
    let pending = !inflight.is_empty()
        || canceled_orders
            .iter()
            .any(|item| item.status == "cancel_sent")
        || !cache
            .orders_open(None, scope.as_ref(), None, None, None)
            .is_empty();
    if pending && force_close && failure_reasons.is_empty() {
        failure_reasons.push("cancel confirmation missing".into());
    }
    if !force_close || !failure_reasons.is_empty() {
        failure_reasons.extend(ctx.uncovered_twaps(scope));
    }
    ctx.execution
        .audit_log
        .record(AuditRecord::now(AuditEvent::KillSwitch {
            scope: scope.map(|id| id.to_string()),
            force_close,
            canceled: canceled_orders
                .iter()
                .filter(|o| o.status == "canceled")
                .count(),
            closed: close_attempts
                .iter()
                .filter(|a| a.filled_qty > Decimal::ZERO || a.status == "filled")
                .count(),
        }));

    let finished_ms = now_ms();
    let report = NukeReport {
        position_verification: if !force_close {
            NukePositionVerification::NotApplicable
        } else if !verified_positions || pending {
            NukePositionVerification::Unverified
        } else if !residual_positions.is_empty() {
            NukePositionVerification::VerifiedWithResiduals
        } else if failure_reasons.is_empty() {
            NukePositionVerification::VerifiedFlat
        } else {
            NukePositionVerification::Unverified
        },
        task_id: format!("nuke-{started_ms}"),
        account_id: ctx.account_id.to_string(),
        state: if pending && failure_reasons.is_empty() {
            NukeTaskState::Canceling
        } else if failure_reasons.is_empty() {
            NukeTaskState::CompletedLatched
        } else {
            NukeTaskState::HaltedForManualReview
        },
        force_close_all: force_close,
        latched: true,
        created_at_ms: started_ms,
        updated_at_ms: finished_ms,
        verified_at_ms: (!pending && failure_reasons.is_empty()).then_some(finished_ms),
        scope: match scope {
            Some(id) => NukeScope::Instrument {
                instrument: id.to_string(),
            },
            None => NukeScope::All,
        },
        instrument_scope: scope.map(|id| id.to_string()),
        frozen_participants,
        canceled_orders,
        close_attempts,
        residual_positions,
        failure_reasons,
    };
    ctx.execution.nuke_state.report_generation.set(generation);
    *ctx.execution.nuke_state.latest_report.borrow_mut() = Some(report.clone());
    Ok(report)
}

/// Report only a positive, independently confirmed exposure. A stale
/// account cannot certify flatness, trade, or reuse its discovery image.
async fn verify_quarantined_residuals(
    ctx: &LiveNodeContext,
    generation: AccountGeneration,
    builders: &[String],
) -> Result<Vec<NukeResidualPosition>, String> {
    let handle = ctx
        .venue
        .adapter
        .as_ref()
        .and_then(|a| a.execution_handle())
        .ok_or("missing execution client")?;
    let revision = handle.gates.private_revision();
    let touched: Vec<_> = handle.ws_client.touched_dexes().into_iter().collect();
    let snapshot = HyperliquidWebSocketClient::snapshot_until(
        Instant::now() + VENUE_QUERY_TIMEOUT,
        Box::pin(handle.verify_execution_snapshot(
            ClientId::from(ctx.primary_venue.as_str()),
            builders,
            &touched,
        )),
    )
    .await
    .map_err(|e| format!("venue_positions_timeout: {e}"))?
    .map_err(|e| format!("venue_positions_incomplete: {e}"))?;
    let proof = validate_close_snapshot(ctx, None, &snapshot, true)?;
    if !matches!(
        generation.current(ctx),
        Err(StaleAccountReason::ReconciliationPending { .. })
    ) || handle.gates.private_revision() != revision
        || handle.gates.out_of_scope_position().is_none()
    {
        return Err("account_generation: changed during out-of-scope verification".into());
    }
    let mut outside = false;
    let mut residuals = Vec::new();
    for (id, qty) in proof.net {
        if qty.is_zero() {
            continue;
        }
        let dex = velo_venues::hyperliquid::perp_dex_from_coin(id.symbol.as_str());
        outside |= !handle.perp_dex_scope.allows_dex(dex.as_deref());
        residuals.push(NukeResidualPosition {
            instrument: id.to_string(),
            side: if qty.is_sign_positive() {
                "buy"
            } else {
                "sell"
            }
            .into(),
            quantity: qty.abs(),
            unattributed: true,
        });
    }
    if !outside {
        return Err("venue_positions_incomplete: unconfirmed out-of-scope exposure".into());
    }
    residuals.sort_by(|a, b| a.instrument.cmp(&b.instrument));
    Ok(residuals)
}

pub(crate) struct CloseTarget {
    pub(crate) inst: InstrumentAny,
    pub(crate) side: OrderSide,
    pub(crate) qty: Decimal,
    pub(crate) owner: StrategyId,
    pub(crate) position_id: PositionId,
    pub(crate) opening_order_id: ClientOrderId,
}

impl CloseTarget {
    fn residual(&self) -> NukeResidualPosition {
        NukeResidualPosition {
            instrument: self.inst.id().to_string(),
            side: format!("{:?}", self.side).to_lowercase(),
            quantity: self.qty,
            unattributed: false,
        }
    }
}

pub(crate) struct CloseSnapshot {
    pub(crate) net: HashMap<InstrumentId, Decimal>,
    pub(crate) orders: Vec<nautilus_model::reports::OrderStatusReport>,
}

// A failed live read can never yield executable targets from Cache. The same
// account-wide read also verifies cancellations for an emergency sweep only.
pub(crate) async fn read_close_snapshot(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    generation: AccountGeneration,
    deadline: Instant,
    require_cancelled: bool,
) -> Result<Option<CloseSnapshot>, String> {
    read_close_snapshot_including(ctx, scope, generation, deadline, require_cancelled, &[]).await
}

async fn read_close_snapshot_including(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    generation: AccountGeneration,
    deadline: Instant,
    require_cancelled: bool,
    builders: &[String],
) -> Result<Option<CloseSnapshot>, String> {
    generation.current(ctx).map_err(|e| e.to_string())?;
    if !ctx.venue.live_execution_enabled || ctx.venue.adapter.is_none() {
        return Ok(None); // Paper or offline test node.
    }
    let handle = ctx
        .venue
        .adapter
        .as_ref()
        .and_then(|a| a.execution_handle())
        .ok_or("missing execution client")?;
    let revision = handle.gates.private_revision();
    let client_id = ClientId::from(ctx.primary_venue.as_str());
    let read = async {
        if let Some(id) = scope {
            let (dex, spot) = {
                let cache = ctx.node.cache.borrow();
                let inst = cache
                    .instrument(&id)
                    .ok_or_else(|| format!("missing instrument {id}"))?;
                velo_venues::hyperliquid::scoped_market(inst)
            };
            let scoped =
                Box::pin(handle.verify_scoped_execution_snapshot(client_id, dex.as_deref(), spot))
                    .await
                    .map_err(|e| e.to_string())?;
            validate_close_mass(ctx, scope, &scoped.mass, require_cancelled)
        } else {
            let touched: Vec<_> = handle.ws_client.touched_dexes().into_iter().collect();
            let snapshot =
                Box::pin(handle.verify_execution_snapshot(client_id, builders, &touched))
                    .await
                    .map_err(|e| e.to_string())?;
            validate_close_snapshot(ctx, scope, &snapshot, require_cancelled)
        }
    };
    let snapshot = HyperliquidWebSocketClient::snapshot_until(deadline, Box::pin(read))
        .await
        .map_err(|detail| format!("venue_positions_timeout: {detail}"))?
        .map_err(|e| format!("venue_positions_incomplete: {e}"))?;
    generation.current(ctx).map_err(|e| e.to_string())?;
    if revision != handle.gates.private_revision() {
        return Err("account_generation: private stream changed during verification".into());
    }
    Ok(Some(snapshot))
}

fn validate_close_snapshot(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    snapshot: &AccountSnapshot,
    require_cancelled: bool,
) -> Result<CloseSnapshot, String> {
    if snapshot.account.account_id != ctx.account_id {
        return Err("venue_positions_incomplete: invalid account snapshot".into());
    }
    validate_close_mass(ctx, scope, &snapshot.mass, require_cancelled)
}

fn validate_close_mass(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    mass: &nautilus_model::reports::ExecutionMassStatus,
    require_cancelled: bool,
) -> Result<CloseSnapshot, String> {
    if mass.venue != ctx.primary_venue
        || mass.account_id != ctx.account_id
        || !mass.reports_complete()
        || mass.lookback_start() != Some(mass.ts_init)
    {
        return Err("venue_positions_incomplete: invalid account snapshot".into());
    }
    let orders: Vec<_> = mass
        .order_reports()
        .into_values()
        .filter(|row| scope.is_none_or(|s| s == row.instrument_id) && !row.order_status.is_closed())
        .collect();
    if require_cancelled && !orders.is_empty() {
        return Err("unconfirmed venue cancellation".into());
    }
    let mut net = HashMap::new();
    for (id, rows) in mass.position_reports() {
        if scope.is_none_or(|s| s == id) {
            for row in rows {
                if row.account_id != ctx.account_id || row.instrument_id != id {
                    return Err("venue_positions_incomplete: mismatched position".into());
                }
                *net.entry(id).or_default() += row.signed_decimal_qty;
            }
        }
    }
    Ok(CloseSnapshot { net, orders })
}

// A reconstructed trade may route to the manual desk without being owned
// by it. Prove every opening/fill against local orders before spending net.
pub(crate) fn allocate_close_target(
    cache: &nautilus_common::cache::Cache,
    p: &nautilus_model::position::Position,
    remaining: &mut Decimal,
) -> Result<CloseTarget, String> {
    allocate_verified_close_target(
        cache,
        p,
        remaining,
        velo_live_core::risk_supervisor::verified_position_owner(cache, p),
    )
}

pub(crate) fn allocate_verified_close_target(
    cache: &nautilus_common::cache::Cache,
    p: &nautilus_model::position::Position,
    remaining: &mut Decimal,
    owner_verified: bool,
) -> Result<CloseTarget, String> {
    let signed = p.signed_decimal_qty();
    if !owner_verified
        || signed.is_zero()
        || signed.is_sign_positive() != remaining.is_sign_positive()
        || signed.abs() > remaining.abs()
    {
        return Err(format!(
            "unverified position owner or quantity on {}",
            p.instrument_id
        ));
    }
    let inst = cache
        .instrument(&p.instrument_id)
        .cloned()
        .ok_or_else(|| format!("missing instrument {}", p.instrument_id))?;
    *remaining -= signed;
    Ok(CloseTarget {
        inst,
        side: if signed.is_sign_positive() {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        },
        qty: signed.abs(),
        owner: p.strategy_id,
        position_id: p.id,
        opening_order_id: p.opening_order_id,
    })
}

enum CloseCheck<'a> {
    Initial(&'a mut CancelSweep),
    Final(&'a [SubmittedClose], &'a [String]),
}

async fn collect_close_targets(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    generation: AccountGeneration,
    deadline: Instant,
    mut check: CloseCheck<'_>,
    failures: &mut Vec<String>,
    residuals: &mut Vec<NukeResidualPosition>,
) -> (Vec<CloseTarget>, bool) {
    // An aborted cancellation must stay unverified. Still read the account
    // independently after the write, but never retry a failed TWAP window
    // as part of the same sweep. Submitted closes always need new progress.
    let aborted_before_close = matches!(&check, CloseCheck::Final([], _)) && !failures.is_empty();
    let covered = match &check {
        CloseCheck::Initial(sweep)
            if sweep.orders.is_empty()
                && sweep.stamp.is_some_and(|stamp| stamp.current(ctx))
                && ctx.settled_twaps() =>
        {
            // Scoped discovery just completed a full history + child
            // scan. Global reuse is restricted to a proved flat image.
            scope.is_some()
                || sweep.reusable(ctx).is_some_and(|(_, image)| {
                    image.position_reports().is_empty() && ctx.quiet_twap_stream().is_some()
                })
        }
        _ => false,
    };
    let mut concurrent_image = None;
    if covered {
        ctx.guard_unclaimed_twaps();
    } else if !aborted_before_close
        && ctx.venue.live_execution_enabled
        && let Some(adapter) = &ctx.venue.adapter
    {
        let progress = timeout_at(deadline, Box::pin(ctx.read_twap_progress(adapter, false)));
        let progress = if let CloseCheck::Final(_, builders) = &check
            && scope.is_some()
            && ctx.settled_twaps()
        {
            // Both requests start after the write. A new TWAP boundary
            // requires a position read strictly after that boundary.
            let before = SweepStamp::capture(ctx);
            let (progress, image) = tokio::join!(
                progress,
                Box::pin(read_close_snapshot_including(
                    ctx, scope, generation, deadline, true, builders
                ))
            );
            if matches!(&progress, Ok(Ok(rows)) if !rows.iter().any(VenueTwap::is_active))
                && before.is_some_and(|stamp| stamp.current(ctx))
                && ctx.settled_twaps()
            {
                concurrent_image = Some(image);
            }
            progress
        } else {
            progress.await
        };
        let progress = progress
            .map_err(|_| "TWAP progress timed out".to_owned())
            .and_then(|result| result.map_err(|e| format!("TWAP progress unavailable: {e}")));
        match progress {
            Ok(rows) => {
                // An older activation can replay after a confirmed terminal.
                // Force a fresh image, then let the TWAP ledger distinguish
                // replay from an active plan or contradictory evidence.
                if let CloseCheck::Initial(sweep) = &mut check
                    && rows.iter().any(VenueTwap::is_active)
                {
                    sweep.stamp = None;
                }
            }
            Err(error) => {
                failures.push(error);
                // Still check the post-write account within the original
                // deadline. It cannot certify a failed TWAP read.
                if let CloseCheck::Final(_, builders) = &check
                    && scope.is_some()
                    && let Err(reason) = Box::pin(read_close_snapshot_including(
                        ctx, scope, generation, deadline, true, builders,
                    ))
                    .await
                {
                    failures.push(reason);
                }
                return (Vec::new(), false);
            }
        }
    }
    let observation = ctx.twap_observation();
    let (image, builders) = match &check {
        CloseCheck::Initial(sweep) => (sweep.reusable(ctx), sweep.builders.as_slice()),
        CloseCheck::Final(_, builders) => (None, *builders),
    };
    let read = match (image, concurrent_image) {
        (Some((_, image)), _) => validate_close_mass(ctx, scope, image, true).map(Some),
        (_, Some(read)) => read,
        _ => read_close_snapshot_including(ctx, scope, generation, deadline, true, builders).await,
    };
    let venue = match read {
        Ok(snapshot) => snapshot,
        Err(reason) => {
            failures.push(reason);
            return (Vec::new(), false);
        }
    };
    let net = venue.as_ref().map(|v| &v.net);
    if let Some(net) = net {
        let verified = match check {
            CloseCheck::Initial(_) => ctx.verify_nuke_twaps(net, scope, observation),
            CloseCheck::Final(sent, _) => {
                ctx.verify_nuke_with_submissions(net, scope, observation, sent)
            }
        };
        if let Err(reason) = verified {
            failures.push(reason);
            return (Vec::new(), false);
        }
    }
    if net.is_none() && !ctx.uncovered_twaps(scope).is_empty() {
        failures.push("No venue image to verify TWAP execution".into());
        return (Vec::new(), false);
    }
    residuals.clear();
    let mut targets = Vec::new();
    for (id, group) in ctx.close_targets(scope, net, true) {
        match group {
            Ok(legs) => targets.extend(legs),
            Err(err) => {
                let reason = format!("unattributed venue position on {id}: {}", err.message);
                if !failures.contains(&reason) {
                    failures.push(reason);
                }
                // A partial sweep revisits rejected markets during final
                // verification. Report their latest net only once.
                let instrument = id.to_string();
                residuals.retain(|r| r.instrument != instrument);
                let cache = ctx.node.cache.borrow();
                let local = cache.positions_open_refs(
                    Some(&ctx.primary_venue),
                    Some(&id),
                    None,
                    Some(&ctx.account_id),
                    None,
                );
                let signed = net.map_or_else(
                    || local.iter().map(|p| p.signed_decimal_qty()).sum(),
                    |n| n.get(&id).copied().unwrap_or_default(),
                );
                let mut record = |qty: Decimal| {
                    residuals.push(NukeResidualPosition {
                        instrument: id.to_string(),
                        side: if qty.is_sign_positive() {
                            "buy"
                        } else {
                            "sell"
                        }
                        .into(),
                        quantity: qty.abs(),
                        unattributed: true,
                    })
                };
                if signed.is_zero() {
                    for p in local {
                        record(p.signed_decimal_qty());
                    }
                } else {
                    record(signed);
                }
            }
        }
    }
    (targets, !aborted_before_close)
}

fn submit_reduce_only_close(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    pos_side: OrderSide,
    qty: Decimal,
    owner: StrategyId,
    position_id: PositionId,
) -> Result<ClientOrderId, CommandError> {
    let quote = ctx.current_top(inst.id());
    let cmd = Command::Close {
        amount: None,
        symbol: Some(inst.id().to_string()),
        all: false,
        ttl_ms: None,
    };
    let planned = OrderPlanner::plan_command(
        &cmd,
        &PlanContext {
            trader_id: ctx.trader_id,
            strategy_id: owner,
            instrument: inst,
            quote,
            mark_price: None,
            available_quote_balance: None,
            open_position_qty: Some((pos_side, qty)),
            ts_init: get_atomic_clock_realtime().get_time_ns(),
        },
    )?;
    let (order, params) = match planned {
        PlannedSubmission::Single { order, params, .. } => (order, params),
        PlannedSubmission::List { orders, params, .. } => (
            orders
                .into_iter()
                .next()
                .ok_or_else(|| CommandError::new("close_failed", "empty close plan"))?,
            params,
        ),
    };
    let cid = order.client_order_id();
    ctx.seed_market_quote(std::slice::from_ref(&order))?;
    ctx.submit_emergency_close_order(order, position_id, params)?;
    Ok(cid)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nuke_requires_a_matching_terminal_twap_and_preserves_late_fills() {
        let active = VenueTwap {
            twap_id: 17,
            coin: "BTC".into(),
            side: OrderSide::Buy,
            quantity: Decimal::ONE,
            executed_quantity: Decimal::new(1, 1),
            executed_notional: Decimal::from(10),
            reduce_only: false,
            minutes: 5,
            randomize: false,
            started_at_ms: 1_100,
            updated_at_ms: 2_000,
            status: "activated".into(),
            slices: Vec::new(),
            slices_truncated: false,
        };
        let terminal = VenueTwap {
            executed_quantity: Decimal::new(2, 1),
            executed_notional: Decimal::from(20),
            status: "terminated".into(),
            ..active.clone()
        };
        assert!(confirmed_twap(&active, &[]).is_none());
        let history = std::slice::from_ref(&terminal);
        assert_eq!(missing_twap([17], &[], None), Some(17));
        assert_eq!(missing_twap([17], history, Some("ETH")), Some(17));
        assert_eq!(missing_twap([17], history, Some("BTC")), None);
        assert_eq!(missing_twap([17, 18], history, None), Some(18));
        let unrelated = [
            active.clone(),
            VenueTwap {
                twap_id: 18,
                ..terminal.clone()
            },
            VenueTwap {
                coin: "ETH".into(),
                ..terminal.clone()
            },
            VenueTwap {
                updated_at_ms: 1_000,
                ..terminal.clone()
            },
            VenueTwap {
                executed_quantity: Decimal::ZERO,
                ..terminal.clone()
            },
            VenueTwap {
                status: "unknown".into(),
                ..terminal.clone()
            },
        ];
        assert!(confirmed_twap(&active, &unrelated).is_none());
        // Activation and termination events may occur in the same second.
        assert_eq!(
            confirmed_twap(&active, std::slice::from_ref(&terminal)),
            Some(&terminal)
        );
    }
}
