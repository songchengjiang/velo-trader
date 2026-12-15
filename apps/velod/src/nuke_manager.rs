//! Stateless emergency Kill-Switch (`execute_kill_switch`) and composable
//! [`EmergencyStopParticipant`] hook.
//!
//! 1. Synchronously latches `RiskGate` (`paused = true`) and closes `opening_gate`.
//! 2. Concurrently freezes all running strategy participants.
//! 3. Collects resting open orders from `Cache` plus one exchange `openOrders` snapshot and
//!    cancels them via concurrent `BatchCancelOrders` (up to 100 orders per batch).
//! 4. When `force_close == true`, waits up to 3s for cancel confirmation, concurrently submits
//!    `reduce_only` market close orders for net positions, logs [`AuditEvent::KillSwitch`], and
//!    returns a concise [`NukeReport`].
//! 5. If the process crashes mid-flight, Hyperliquid's armed `scheduleCancel` DMS cancels open
//!    orders automatically on the venue side.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap, HashSet},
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
use velo_command::protocol::{
    CommandError, NukeCloseAttempt, NukeOrderSummary, NukeParticipantSummary, NukeReport,
    NukeResidualPosition, NukeScope, NukeStatusSummary, NukeTaskState,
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

/// Summary returned by an [`EmergencyStopParticipant`] after freezing dispatch.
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

/// Composable local participant hook invoked during Kill-Switch freeze.
#[async_trait(?Send)]
pub trait EmergencyStopParticipant {
    fn participant_name(&self) -> &'static str;
    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary;
}

/// Lightweight in-memory kill-switch state attached to [`LiveNodeContext`].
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

    pub(crate) fn status_summary(&self, currently_latched: bool) -> Option<NukeStatusSummary> {
        self.latest_report
            .borrow()
            .as_ref()
            .map(|r| r.to_status_summary(currently_latched))
    }

    pub(crate) fn sync_latched_flag(&self, latched: bool) {
        if let Some(report) = self.latest_report.borrow_mut().as_mut() {
            report.latched = latched;
        }
    }

    fn live_participants(&self) -> Vec<Rc<dyn EmergencyStopParticipant>> {
        let mut list = self.participants.borrow_mut();
        let mut live = Vec::with_capacity(list.len());
        list.retain(|w| match w.upgrade() {
            Some(rc) => {
                live.push(rc);
                true
            }
            None => false,
        });
        live
    }
}

/// Thin stateless Kill-Switch handle bound to a [`LiveNodeContext`].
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
        let effective_scope = if all { None } else { scope };
        execute_kill_switch(self.ctx, effective_scope, force_close_all).await
    }
}

/// Executes the stateless emergency Kill-Switch on `ctx`.
pub async fn execute_kill_switch(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    force_close: bool,
) -> Result<NukeReport, CommandError> {
    let _guard = ctx.nuke_state.run_lock.lock().await;
    ctx.nuke_state.in_progress.set(true);
    let result = run_kill_switch_inner(ctx, scope, force_close).await;
    ctx.nuke_state.in_progress.set(false);
    result
}

async fn run_kill_switch_inner(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
    force_close: bool,
) -> Result<NukeReport, CommandError> {
    let started_ms = now_ms();
    let mut failure_reasons = Vec::new();

    // 1. Synchronously latch risk gate and close opening_gate.
    if let Err(err) = ctx.set_risk_paused_async(true).await {
        failure_reasons.push(format!("risk_pause_failed: {}", err.message));
    }

    // 2. Concurrently freeze all active strategy/runtime participants.
    let participants = ctx.nuke_state.live_participants();
    let frozen_participants: Vec<NukeParticipantSummary> = join_all(
        participants
            .iter()
            .map(|p| async { NukeParticipantSummary::from(p.freeze_and_cancel_pending().await) }),
    )
    .await;

    // 3. Collect open orders from Cache + single venue openOrders snapshot and batch-cancel.
    let mut canceled_orders = Vec::new();
    let mut seen_venue_ids: HashSet<(InstrumentId, VenueOrderId)> = HashSet::new();
    let mut by_inst: HashMap<
        InstrumentId,
        Vec<(
            StrategyId,
            ClientOrderId,
            Option<VenueOrderId>,
            OrderSide,
            Decimal,
            Decimal,
        )>,
    > = HashMap::new();
    {
        let cache = ctx.cache.borrow();
        for order in cache.orders_open(None, scope.as_ref(), None, None, None) {
            if let Some(vid) = order.venue_order_id() {
                seen_venue_ids.insert((order.instrument_id(), vid));
            }
            by_inst.entry(order.instrument_id()).or_default().push((
                order.strategy_id(),
                order.client_order_id(),
                order.venue_order_id(),
                order.order_side(),
                order.quantity().as_decimal(),
                order.filled_qty().as_decimal(),
            ));
        }
    }

    let ts_now = get_atomic_clock_realtime().get_time_ns();
    for (inst_id, orders) in &by_inst {
        for chunk in orders.chunks(MAX_BATCH_CANCEL) {
            let mut cancels = Vec::with_capacity(chunk.len());
            for &(strategy_id, client_order_id, venue_order_id, side, quantity, filled_qty) in chunk
            {
                cancels.push(CancelOrder::new(
                    ctx.trader_id,
                    None,
                    strategy_id,
                    *inst_id,
                    client_order_id,
                    venue_order_id,
                    UUID4::new(),
                    ts_now,
                    None,
                    None,
                ));
                canceled_orders.push(NukeOrderSummary {
                    instrument: inst_id.to_string(),
                    client_order_id: Some(client_order_id.to_string()),
                    venue_order_id: venue_order_id.map(|v| v.to_string()),
                    cloid: None,
                    side: format!("{side:?}").to_lowercase(),
                    quantity,
                    filled_qty,
                    status: "cancel_sent".to_owned(),
                    message: None,
                });
            }
            let batch = BatchCancelOrders::new(
                ctx.trader_id,
                None,
                StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                *inst_id,
                cancels,
                UUID4::new(),
                ts_now,
                None,
                None,
            );
            msgbus::send_trading_command(
                MessagingSwitchboard::exec_engine_queue_execute(),
                TradingCommand::CancelOrders(batch),
            );
        }
    }

    // Best-effort single exchange openOrders sweep for any orders not yet in Cache.
    if ctx.live_execution_enabled
        && let Some(ext) = ctx.extension(None)
    {
        let instruments: Vec<InstrumentAny> = {
            let cache = ctx.cache.borrow();
            match scope {
                Some(id) => cache.instrument(&id).cloned().into_iter().collect(),
                None => cache
                    .instruments(&ctx.primary_venue, None)
                    .into_iter()
                    .cloned()
                    .collect(),
            }
        };
        match timeout(VENUE_QUERY_TIMEOUT, ext.query_open_orders(&instruments)).await {
            Ok(Ok(venue_orders)) => {
                let inst_map: HashMap<InstrumentId, InstrumentAny> =
                    instruments.into_iter().map(|i| (i.id(), i)).collect();
                let external_futs: Vec<_> = venue_orders
                    .into_iter()
                    .filter(|o| scope.is_none_or(|id| o.instrument_id == id))
                    .filter(|o| !seen_venue_ids.contains(&(o.instrument_id, VenueOrderId::from(o.venue_order_id.as_str()))))
                    .filter_map(|o| {
                        inst_map
                            .get(&o.instrument_id)
                            .cloned()
                            .map(|inst| (o, inst, Arc::clone(&ext)))
                    })
                    .map(|(o, inst, ext)| async move {
                        let vid_str = o.venue_order_id.clone();
                        let res = timeout(
                            VENUE_QUERY_TIMEOUT,
                            ext.cancel_venue_order(&inst, &vid_str),
                        )
                        .await;
                        (o, res)
                    })
                    .collect();
                for (o, res) in join_all(external_futs).await {
                    let (status, msg) = match res {
                        Ok(Ok(())) => ("canceled".to_owned(), None),
                        Ok(Err(e)) => ("failed".to_owned(), Some(e.to_string())),
                        Err(_) => ("timeout".to_owned(), Some("cancel timed out".to_owned())),
                    };
                    if let Some(m) = &msg {
                        failure_reasons.push(format!("cancel {} failed: {m}", o.venue_order_id));
                    }
                    canceled_orders.push(NukeOrderSummary {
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

    // 4. Optional force-close: wait up to 3s for cancel confirmation, then close net positions.
    let mut close_attempts = Vec::new();
    let mut residual_positions = Vec::new();
    if force_close {
        if !by_inst.is_empty() {
            let deadline = Instant::now() + CANCEL_CONFIRM_WAIT;
            while Instant::now() < deadline {
                let open_left = ctx
                    .cache
                    .borrow()
                    .orders_open(None, scope.as_ref(), None, None, None)
                    .len();
                if open_left == 0 {
                    break;
                }
                sleep(Duration::from_millis(25)).await;
            }
        }
        let targets = collect_close_targets(ctx, scope).await;
        let close_futs = targets.into_iter().map(|(inst, side, qty)| async move {
            let res = submit_reduce_only_close(ctx, &inst, side, qty).await;
            (inst.id(), side, qty, res)
        });
        for (idx, (inst_id, side, qty, res)) in join_all(close_futs).await.into_iter().enumerate() {
            match res {
                Ok(cid) => close_attempts.push(NukeCloseAttempt {
                    instrument: inst_id.to_string(),
                    action_id: format!("close-{idx}-{cid}"),
                    side: format!("{side:?}").to_lowercase(),
                    requested_qty: qty.normalize(),
                    filled_qty: Decimal::ZERO,
                    status: "submitted".to_owned(),
                    venue_order_id: None,
                    message: None,
                }),
                Err(err) => {
                    failure_reasons.push(format!("close {inst_id} failed: {}", err.message));
                    close_attempts.push(NukeCloseAttempt {
                        instrument: inst_id.to_string(),
                        action_id: format!("close-{idx}"),
                        side: format!("{side:?}").to_lowercase(),
                        requested_qty: qty.normalize(),
                        filled_qty: Decimal::ZERO,
                        status: "failed".to_owned(),
                        venue_order_id: None,
                        message: Some(err.message),
                    });
                    residual_positions.push(NukeResidualPosition {
                        instrument: inst_id.to_string(),
                        side: format!("{side:?}").to_lowercase(),
                        quantity: qty.normalize(),
                        unattributed: false,
                    });
                }
            }
        }
    }

    ctx.audit_log.record(AuditRecord::now(AuditEvent::KillSwitch {
        scope: scope.map(|id| id.to_string()),
        force_close,
        canceled: canceled_orders.len(),
        closed: close_attempts.iter().filter(|a| a.status == "submitted").count(),
    }));

    let finished_ms = now_ms();
    let state = if failure_reasons.is_empty() {
        NukeTaskState::CompletedLatched
    } else {
        NukeTaskState::HaltedForManualReview
    };
    let report = NukeReport {
        task_id: format!("nuke-{started_ms}"),
        account_id: ctx.account_id.to_string(),
        state,
        force_close_all: force_close,
        latched: true,
        owner_epoch: ctx.owner_epoch(),
        created_at_ms: started_ms,
        updated_at_ms: finished_ms,
        verified_at_ms: failure_reasons.is_empty().then_some(finished_ms),
        scope: match scope {
            Some(id) => NukeScope::Instrument {
                instrument: id.to_string(),
            },
            None => NukeScope::All,
        },
        instrument_scope: scope.map(|id| id.to_string()),
        attributed_instruments: Vec::new(),
        attributed_positions: BTreeMap::new(),
        frozen_participants,
        canceled_orders,
        reconciled_fills: Vec::new(),
        close_attempts,
        external_orders_untouched: Vec::new(),
        residual_positions,
        pending_intents: Vec::new(),
        failure_reasons,
    };
    *ctx.nuke_state.latest_report.borrow_mut() = Some(report.clone());
    Ok(report)
}

async fn collect_close_targets(
    ctx: &LiveNodeContext,
    scope: Option<InstrumentId>,
) -> Vec<(InstrumentAny, OrderSide, Decimal)> {
    let mut net: HashMap<InstrumentId, Decimal> = HashMap::new();
    {
        let cache = ctx.cache.borrow();
        for pos in cache.positions_open(None, scope.as_ref(), None, None, None) {
            let signed = match pos.side {
                PositionSide::Long => pos.quantity.as_decimal().abs(),
                PositionSide::Short => -pos.quantity.as_decimal().abs(),
                _ => Decimal::ZERO,
            };
            *net.entry(pos.instrument_id).or_default() += signed;
        }
    }
    let cache = ctx.cache.borrow();
    net.into_iter()
        .filter(|(_, qty)| !qty.is_zero())
        .filter_map(|(id, signed)| {
            let inst = cache.instrument(&id)?.clone();
            let pos_side = if signed.is_sign_positive() {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            Some((inst, pos_side, signed.abs()))
        })
        .collect()
}

async fn submit_reduce_only_close(
    ctx: &LiveNodeContext,
    inst: &InstrumentAny,
    pos_side: OrderSide,
    qty: Decimal,
) -> Result<String, CommandError> {
    let quote = ctx.cache.borrow().quote(&inst.id()).copied();
    let cmd = velo_command::dsl::compile(&format!("close {}", inst.id().symbol))
        .map_err(|err| CommandError::new("close_plan_failed", err.to_string()))?;
    let planned = OrderPlanner::plan(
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
    match planned {
        PlannedSubmission::Single { order, params, .. } => {
            let cid = order.client_order_id().to_string();
            let _ = ctx.submit_emergency_close_order(order, params)?;
            Ok(cid)
        }
        PlannedSubmission::List { orders, params, .. } => {
            let first = orders
                .into_iter()
                .next()
                .ok_or_else(|| CommandError::new("close_failed", "empty close plan"))?;
            let cid = first.client_order_id().to_string();
            let _ = ctx.submit_emergency_close_order(first, params)?;
            Ok(cid)
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
