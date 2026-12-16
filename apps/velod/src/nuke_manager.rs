//! Stateless emergency Kill-Switch (`execute_kill_switch`, ≤ 280 LOC).
//!
//! Synchronously latches `RiskGate` + `opening_gate`, freezes strategy participants, batch-cancels
//! all cached + venue open orders, optionally submits `reduce_only` closes, and appends an audit record.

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
    enums::{OrderSide, PositionSide},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
};
use rust_decimal::Decimal;
use tokio::time::{Instant, sleep, timeout};
use velo_command::{
    command::Command,
    protocol::{
        CommandError, NukeCloseAttempt, NukeOrderSummary, NukeParticipantSummary, NukeReport,
        NukeResidualPosition, NukeScope, NukeStatusSummary, NukeTaskState,
    },
};
use velo_engine_core::{
    manual_desk::MANUAL_DESK_STRATEGY_ID,
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
};
use velo_storage::{AuditEvent, AuditRecord};

use crate::live_host::LiveNodeContext;

pub use velo_command::protocol::NUKE_INLINE_WAIT;

const MAX_BATCH_CANCEL: usize = 100;
const CANCEL_CONFIRM_WAIT: Duration = Duration::from_secs(3);
const VENUE_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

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
    in_progress: Cell<bool>,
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
        self.in_progress.get()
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
        let cache = ctx.cache.borrow();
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
        let scope = report.instrument_scope.as_deref().map(InstrumentId::from);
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

pub async fn execute_kill_switch(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    force_close: bool,
) -> Result<NukeReport, CommandError> {
    let _guard = ctx.nuke_state.run_lock.lock().await;
    struct Reset<'a>(&'a Cell<bool>);
    impl Drop for Reset<'_> {
        fn drop(&mut self) {
            self.0.set(false);
        }
    }
    ctx.nuke_state.in_progress.set(true);
    let _reset = Reset(&ctx.nuke_state.in_progress);
    run_kill_switch_inner(ctx, scope, force_close).await
}

#[derive(Default)]
struct CancelSweep {
    seen_venue_ids: HashSet<(InstrumentId, VenueOrderId)>,
    sent_without_venue_id: HashSet<ClientOrderId>,
    orders: Vec<NukeOrderSummary>,
}
impl CancelSweep {
    fn dispatch(&mut self, ctx: &LiveNodeContext, scope: Option<InstrumentId>) -> bool {
        let Self {
            seen_venue_ids,
            sent_without_venue_id,
            orders: canceled_orders,
        } = self;
        let mut by_inst = HashMap::<InstrumentId, Vec<CancelOrder>>::new();
        let ts_now = get_atomic_clock_realtime().get_time_ns();
        let cache = ctx.cache.borrow();
        let open = cache.orders_open(None, scope.as_ref(), None, None, None);
        let unresolved = !open.is_empty()
            || !cache
                .orders_inflight(None, scope.as_ref(), None, None, None)
                .is_empty();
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
}

async fn run_kill_switch_inner(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    force_close: bool,
) -> Result<NukeReport, CommandError> {
    let started_ms = now_ms();
    let mut failure_reasons = Vec::new();

    ctx.risk_gate
        .set_paused_in_memory(true, Some(&ctx.risk_engine));

    let participants = ctx.nuke_state.live_participants();
    let frozen_participants: Vec<NukeParticipantSummary> = join_all(
        participants
            .iter()
            .map(|p| async { NukeParticipantSummary::from(p.freeze_and_cancel_pending().await) }),
    )
    .await;
    let mut sweep = CancelSweep::default();
    sweep.dispatch(ctx, scope);
    if ctx.live_execution_enabled
        && let Some(adapter) = &ctx.adapter
    {
        let instruments: Vec<InstrumentAny> = {
            let c = ctx.cache.borrow();
            match scope {
                Some(id) => c.instrument(&id).cloned().into_iter().collect(),
                None => c
                    .instruments(&ctx.primary_venue, None)
                    .into_iter()
                    .cloned()
                    .collect(),
            }
        };
        match timeout(VENUE_QUERY_TIMEOUT, adapter.query_open_orders(&instruments)).await {
            Ok(Ok(venue_orders)) => {
                let inst_map: HashMap<_, _> =
                    instruments.into_iter().map(|i| (i.id(), i)).collect();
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
                            && sweep.seen_venue_ids.insert((
                                o.instrument_id,
                                VenueOrderId::from(o.venue_order_id.as_str()),
                            ))
                    })
                    .filter_map(|o| {
                        inst_map
                            .get(&o.instrument_id)
                            .cloned()
                            .map(|inst| (o, inst, Arc::clone(adapter)))
                    })
                    .map(|(o, inst, ad)| async move {
                        (
                            o.clone(),
                            timeout(
                                VENUE_QUERY_TIMEOUT,
                                ad.cancel_venue_order(&inst, &o.venue_order_id),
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
                    sweep.orders.push(NukeOrderSummary {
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
            Err(_) => failure_reasons.push("venue_open_orders_timeout".to_owned()),
        }
    }

    let (mut close_attempts, mut residual_positions) = (Vec::new(), Vec::new());
    let deadline = Instant::now()
        + if force_close {
            CANCEL_CONFIRM_WAIT
        } else {
            Duration::from_millis(100)
        };
    // A Submitted order is not in orders_open yet. Re-scan after every yield;
    // a replacement with a new venue ID must receive a new cancel too.
    let unresolved = loop {
        if !sweep.dispatch(ctx, scope) {
            break false;
        }
        if Instant::now() >= deadline {
            break true;
        }
        sleep(Duration::from_millis(10)).await;
    };
    if unresolved && force_close {
        failure_reasons.push("cancel confirmation timed out".into());
    }
    if force_close && failure_reasons.is_empty() {
        let mut submitted_closes = Vec::new();
        for (idx, (inst, side, qty)) in collect_close_targets(ctx, scope, &mut failure_reasons)
            .await
            .into_iter()
            .enumerate()
        {
            let (inst_id, side_s) = (inst.id(), format!("{side:?}").to_lowercase());
            match submit_reduce_only_close(ctx, &inst, side, qty) {
                Ok(cid) => {
                    submitted_closes.push((
                        close_attempts.len(),
                        cid,
                        inst_id,
                        side_s.clone(),
                        qty.normalize(),
                    ));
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
                && submitted_closes.iter().any(|(_, cid, ..)| {
                    ctx.cache.borrow().order(cid).is_none_or(|o| !o.is_closed())
                })
            {
                sleep(Duration::from_millis(25)).await;
            }
            let cache = ctx.cache.borrow();
            for (pos, cid, inst_id, side_s, req_qty) in submitted_closes {
                let attempt = &mut close_attempts[pos];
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

    if force_close && failure_reasons.is_empty() {
        for (inst, side, quantity) in collect_close_targets(ctx, scope, &mut failure_reasons).await
        {
            failure_reasons.push(format!("residual position on {}", inst.id()));
            residual_positions.push(NukeResidualPosition {
                instrument: inst.id().to_string(),
                side: format!("{side:?}").to_lowercase(),
                quantity,
                unattributed: false,
            });
        }
    }
    sweep.dispatch(ctx, scope);
    let mut canceled_orders = sweep.orders;
    let cache = ctx.cache.borrow();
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
    ctx.audit_log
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
    *ctx.nuke_state.latest_report.borrow_mut() = Some(report.clone());
    Ok(report)
}

async fn collect_close_targets(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    failure_reasons: &mut Vec<String>,
) -> Vec<(InstrumentAny, OrderSide, Decimal)> {
    let mut net: HashMap<InstrumentId, Decimal> = HashMap::new();
    let instruments: Vec<InstrumentAny> = {
        let cache = ctx.cache.borrow();
        for pos in cache.positions_open(None, scope.as_ref(), None, None, None) {
            let signed = match pos.side {
                PositionSide::Long => pos.quantity.as_decimal().abs(),
                PositionSide::Short => -pos.quantity.as_decimal().abs(),
                _ => Decimal::ZERO,
            };
            *net.entry(pos.instrument_id).or_default() += signed;
        }
        match scope {
            Some(id) => cache.instrument(&id).cloned().into_iter().collect(),
            None => cache
                .instruments(&ctx.primary_venue, None)
                .into_iter()
                .cloned()
                .collect(),
        }
    };
    if ctx.live_execution_enabled
        && let Some(adapter) = &ctx.adapter
    {
        match timeout(
            VENUE_QUERY_TIMEOUT,
            adapter.query_all_position_snapshots(&instruments),
        )
        .await
        {
            Ok(Ok(snap)) => {
                if !snap.failed_clearinghouses.is_empty() {
                    failure_reasons.push(format!(
                        "venue_positions_incomplete: {}",
                        snap.failed_clearinghouses.join(", ")
                    ));
                }
                for id in snap.covered_instruments {
                    net.remove(&id);
                }
                for d in snap.positions {
                    if scope.is_none_or(|s| s == d.position.instrument_id) {
                        net.insert(d.position.instrument_id, d.position.signed_decimal_qty);
                    }
                }
            }
            Ok(Err(e)) => failure_reasons.push(format!("venue_positions_failed: {e}")),
            Err(_) => failure_reasons.push("venue_positions_timeout".to_owned()),
        }
    }
    let cache = ctx.cache.borrow();
    net.into_iter()
        .filter(|(_, q)| !q.is_zero())
        .filter_map(|(id, signed)| {
            Some((
                cache.instrument(&id)?.clone(),
                if signed.is_sign_positive() {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                },
                signed.abs(),
            ))
        })
        .collect()
}

fn submit_reduce_only_close(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    pos_side: OrderSide,
    qty: Decimal,
) -> Result<ClientOrderId, CommandError> {
    let quote = ctx.cache.borrow().quote(&inst.id()).copied();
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
            strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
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
    ctx.submit_emergency_close_order(order, params)?;
    Ok(cid)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
