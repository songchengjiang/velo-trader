// SPDX-License-Identifier: LGPL-3.0-or-later
//! Project native positions and orders into risk aggregates. Both fill refreshes
//! and complete rebuilds use the same ownership proof and exposure arithmetic.
use super::*;
use ahash::AHashMap;
use nautilus_model::{
    enums::OmsType, events::OrderEventAny, identifiers::TradeId, position::Position,
    types::Quantity,
};

mod fills;

/// Keep only a verified prefix of native events. No position quantities are
/// accumulated from order events. A cold rebuild verifies the entire prefix.
#[derive(Default)]
pub struct OwnerProof {
    prefix: Option<(ClientOrderId, usize, TradeId, bool)>,
    quantity: Decimal,
    change: Decimal,
}
impl OwnerProof {
    pub fn verify(&mut self, cache: &Cache, p: &Position, cold: bool) -> bool {
        // External positions also need a quantity witness. A replay on a
        // different position can match the aggregate market delta exactly.
        let qty = p.signed_decimal_qty();
        self.change = qty - self.quantity;
        self.quantity = qty;
        let Some(first) = p.events.first() else {
            return false;
        };
        if p.strategy_id.is_external() || first.client_order_id != p.opening_order_id {
            return false;
        }
        let (start, valid) = self
            .prefix
            .filter(|(cid, n, trade, _)| {
                *cid == p.opening_order_id
                    && p.events.get(*n - 1).is_some_and(|e| e.trade_id == *trade)
            })
            .map_or((0, true), |(_, n, _, ok)| (n, ok));
        // Never chase an unbounded suffix inside a fill callback. Only a
        // full ownership rebuild checks pre-existing open positions.
        let ok = valid
            && (cold || p.events.len() - start <= 1)
            && p.events[start..].iter().all(|e| {
                e.strategy_id == p.strategy_id
                    && e.account_id == p.account_id
                    && e.instrument_id == p.instrument_id
                    && cache.order(&e.client_order_id).is_some_and(|order| {
                        order.account_id() == Some(p.account_id)
                            && order.strategy_id() == p.strategy_id
                            && order.instrument_id() == p.instrument_id
                            && local_order(&order)
                    })
            });
        self.prefix = Some((
            p.opening_order_id,
            p.events.len(),
            p.events.last().unwrap().trade_id,
            ok,
        ));
        ok
    }
}

/// The last observed UTC close, kept only for the running session.
pub struct DayClose {
    pub day: u64,
    pub start: Option<Decimal>,
    // Today's watermarks can be reset independently of yesterday's result.
    pub end: Decimal,
    pub account_sample_ms: u64,
    pub prices: HashMap<InstrumentId, Decimal>,
    pub max_daily_loss: Option<Decimal>,
    pub strategies: HashMap<String, StrategyClose>,
}

// The manual reset belongs to this session, even without a recorded close.
// Only a complete published image can consume a pending batch.
pub struct ResetBasis {
    pub reset_day: u64,
    pub pending: bool,
    pub crossed_midnight: bool,
    pub affected: HashMap<(StrategyId, InstrumentId), ReviewTrades>,
}

type InferredIds = fn(&OrderAny) -> anyhow::Result<Vec<TradeId>>;

// Order::events and Order::trade_ids allocate vectors. Borrow the
// native slice instead, including when checking the initial order.
fn order_events(order: &OrderAny) -> &[OrderEventAny] {
    use OrderAny::*;
    let core: &nautilus_model::orders::OrderCore = match order {
        Limit(o) => o,
        LimitIfTouched(o) => o,
        Market(o) => o,
        MarketIfTouched(o) => o,
        MarketToLimit(o) => o,
        StopLimit(o) => o,
        StopMarket(o) => o,
        TrailingStopLimit(o) => o,
        TrailingStopMarket(o) => o,
    };
    core.events()
}
fn local_order(order: &OrderAny) -> bool {
    matches!(order_events(order).first(),Some(OrderEventAny::Initialized(e)) if !e.reconciliation)
}

#[derive(PartialEq)]
enum ExecutionStatus {
    Seen,
    Valued,
    // Account covered, strategy still owes this single execution at
    // the published mark. The notification still has to prove its source.
    Published(Decimal, usize),
}

// Only today's signed executions enter PnL. The old fills identify who
// must review, never the cost or quantity of a hypothetical overnight lot.
pub struct ReviewTrades {
    pub reference: Option<Decimal>,
    pub quantity: Decimal,
    pub proceeds: Decimal,
}

pub struct StrategyClose {
    pub pnl: Decimal,
    pub max_daily_loss: Option<Decimal>,
    // A later crossing today can replace the displayed reason. It cannot
    // change which close the operator acknowledges when resuming.
    pub tripped: bool,
}

impl DayClose {
    pub(super) fn still_breached(&self, sid: &str, day: u64) -> bool {
        self.day == day
            && self
                .strategies
                .get(sid)
                .is_some_and(|s| s.max_daily_loss.is_some_and(|max| s.pnl <= -max))
    }

    // A successful clear retires policy, never the basis for a late trade.
    pub fn clear_limits(&mut self, strategy: Option<&str>) {
        if let Some(sid) = strategy {
            if let Some(state) = self.strategies.get_mut(sid) {
                state.max_daily_loss = None;
            }
        } else {
            self.max_daily_loss = None;
            for state in self.strategies.values_mut() {
                state.max_daily_loss = None;
            }
        }
    }
}

// During recovery only a matched account can replace published equity.
// Keep the execution-derived close and high-water mark until that sample.
#[derive(Clone, Copy)]
pub struct RecoveryEquity {
    pub latest: Decimal,
    pub peak: Decimal,
}

impl RecoveryEquity {
    pub(super) fn new(latest: Decimal, peak: Option<Decimal>) -> Self {
        Self {
            latest,
            peak: peak.unwrap_or(latest),
        }
    }
}

// Valuation and attribution belong to the same image. Neither can be
// applied ahead of the balance used to settle subsequent executions.
// Only the native tail is needed. A verified batch retires all of
// its callbacks together, including a flat position with no mark.
type Coverage = (PositionId, usize, OrderFilled, Option<u64>);
#[derive(Clone, Copy, Default)]
struct NativeCursor {
    len: usize,
    reviewed: bool,
}
pub struct PositionOwnership {
    pub verified_ms: Option<u64>,
    pub owners: HashMap<InstrumentId, HashMap<PositionId, OwnerProof>>,
    pub known: HashMap<(StrategyId, InstrumentId), Decimal>,
    pub cached: bool,
    // Only a verified image can commit these native position prefixes.
    pub covered: Vec<Coverage>,
    // Settlement only. Never install a closed market in the live projection.
    pub settlement_marks: HashMap<InstrumentId, Decimal>,
}

impl PositionOwnership {
    pub fn install(
        self,
        gate: &VeloRiskGuard,
        inner: &mut GateInner,
        positions: &[(InstrumentId, Decimal, Decimal)],
        recovery_day: Option<u64>,
    ) {
        // Only install advances the native cursor for a verified image.
        for (pid, n, f, gap) in self.covered {
            let v = &mut inner.ledger;
            v.cursors.insert(
                pid,
                NativeCursor {
                    len: n,
                    reviewed: gap.is_some(),
                },
            );
            let key = ExposureView::execution_id(&f);
            if let Some(day) = gap {
                v.queue_review(&f, day);
                v.executions.insert(key, ExecutionStatus::Valued);
            } else if !v.before_reset(f.ts_event.as_millis() / 1000 / SECS_PER_DAY)
                && !v.executions.contains_key(&key)
            {
                let status = if inner
                    .config
                    .per_strategy
                    .contains_key(f.strategy_id.as_str())
                {
                    let px = positions
                        .iter()
                        .find(|p| p.0 == f.instrument_id)
                        .map(|p| p.2)
                        .or_else(|| v.position_mark_px.get(&f.instrument_id).copied())
                        .unwrap_or_else(|| f.last_px.as_decimal());
                    // Retain the native prefix we proved at publication. Both
                    // the order and the position can advance before delivery.
                    ExecutionStatus::Published(px, n)
                } else {
                    ExecutionStatus::Valued
                };
                v.executions.insert(key, status);
            }
        }
        if let Some(ms) = self.verified_ms {
            inner.ledger.verified_ms = ms;
            gate.finish_batch(inner, ms / 1000 / SECS_PER_DAY);
        }
        if let Some(day) = recovery_day
            && (!inner.strategy_state.is_empty() || inner.ledger.has_unsettled_trades())
        {
            let mut marks = self.settlement_marks;
            marks.extend(positions.iter().map(|&(id, _, px)| (id, px)));
            gate.value_strategy_snapshot(inner, day, &marks, Some(&self.known));
        }
        let view = &mut inner.ledger;
        view.clear_positions();
        view.owners = self.owners;
        for &(id, qty, px) in positions {
            view.update_position_qty(id, qty, px);
        }
        for ((sid, id), qty) in self.known {
            if view.net_position_qty.contains_key(&id)
                || (self.cached && view.owners.contains_key(&id))
            {
                view.update_strategy_position_qty(sid, id, qty, Decimal::ZERO);
            }
        }
        for &(id, _, _) in positions {
            view.refresh_ownership(id);
        }
    }
}

type ExecutionId = (AccountId, InstrumentId, ClientOrderId, TradeId);

/// Rebuildable projection of Cache, plus the session's equity watermarks.
#[derive(Default)]
pub struct ExposureView {
    pub reserve: OpenOrderReserve,
    owners: HashMap<InstrumentId, HashMap<PositionId, OwnerProof>>,
    pub unattributed: HashSet<InstrumentId>,
    pub net_position_qty: HashMap<InstrumentId, Decimal>,
    attributed_qty: HashMap<InstrumentId, Decimal>,
    pub holders: HashMap<InstrumentId, HashSet<StrategyId>>,
    // The fill path seeds this valuation clock from its first usable BBO.
    // Admission may move exposure ahead of it, never the equity basis.
    last_price_ns: AHashMap<InstrumentId, u64>,
    last_exposure_price_ns: AHashMap<InstrumentId, u64>,
    admission_px: AHashMap<InstrumentId, Decimal>,
    pub position_mark_px: HashMap<InstrumentId, Decimal>,
    // Only the last observed close can be amended by a late execution.
    // Keep its prices separate from the continuously repriced projection.
    pub prior_close: Option<DayClose>,
    // Retain native identities across resets and projection rebuilds. The
    // event can predate even the most recent amendable UTC close.
    executions: HashMap<ExecutionId, ExecutionStatus>,
    cursors: HashMap<PositionId, NativeCursor>,
    pub(super) batches: HashMap<(StrategyId, InstrumentId), u64>,
    pub reset: Option<ResetBasis>,
    pub reset_candidate: Option<Box<dyn std::any::Any + Send + Sync>>,
    // Identify the loss actually being acknowledged, even after a rebound.
    // Like the amendable close these records only exist within a session.
    pub account_loss_day: Option<u64>,
    pub strategy_loss_days: HashMap<String, u64>,
    // A current-day crossing can replace the displayed reason, but not
    // acknowledge a closed day's continuing loss for this strategy.
    pub outstanding_losses: HashMap<String, u64>,
    // Once a close is no longer amendable only its unacknowledged veto
    // matters. Keep a single bit per strategy, not a history of days.
    pub older_losses: HashSet<String>,
    position_notional: AHashMap<InstrumentId, Decimal>,
    total_position_notional: Decimal,
    pub strategy_pos_qty: HashMap<(StrategyId, InstrumentId), Decimal>,
    strategy_pos_notional: HashMap<(StrategyId, InstrumentId), Decimal>,
    strategy_total_pos_notional: HashMap<StrategyId, Decimal>,
    pub account_sample_ms: u64,
    // A portfolio valuation or full rebuild fences even net-flat markets.
    pub(super) portfolio_sample_ms: u64,
    // Balance-only updates cannot prove whether a late opening was
    // included. Only a verified quantity image accepts a new initial mark.
    pub(super) verified_ms: u64,
    // Unlike a market tick, a later execution changes the cash/position basis.
    pub last_fill_ms: u64,
    pub market_fill_ms: HashMap<InstrumentId, u64>,
    pub last_valuation_ms: u64,
    pub day_start_equity: Option<Decimal>,
    pub day_utc_index: Option<u64>,
    pub peak_equity: Option<Decimal>,
    pub current_equity: Option<Decimal>,
    pub recovery_equity: Option<RecoveryEquity>,
}

impl ExposureView {
    pub(super) fn record_recovery_fill(
        &mut self,
        config: &PersistedRiskConfig,
        ts: u64,
        pnl: Decimal,
    ) -> Option<(&'static str, String)> {
        let equity = self.current_equity?;
        let pending = self
            .recovery_equity
            .get_or_insert_with(|| RecoveryEquity::new(equity, self.peak_equity));
        pending.latest += pnl;
        self.last_valuation_ms = self.last_valuation_ms.max(ts);
        // Only today's proven fills affect this running estimate. An
        // unmatched prior-day leg is neither a mark nor a realized loss.
        pending.peak = pending
            .peak
            .max(self.peak_equity.unwrap_or(equity))
            .max(pending.latest);
        // Apply the normal policy to proven fills without publishing an
        // intermediate balance or releasing the recovery gate.
        let proposed = Self {
            current_equity: Some(pending.latest),
            peak_equity: Some(pending.peak),
            day_start_equity: self.day_start_equity,
            ..Self::default()
        };
        policy::check_drawdown_breach(config, &proposed)
    }

    // Nautilus publishes the whole order fill after replacing a NETTING
    // position with just its opening leg. Reproduce the native split, including
    // fee rounding, from the previous signed position and the original order.
    pub(super) fn confirms_flip(
        cache: &Cache,
        pos: &Position,
        fill: &OrderFilled,
        change: Decimal,
    ) -> bool {
        let [open] = pos.events.as_slice() else {
            return false;
        };
        let after = pos.signed_decimal_qty();
        let before = after - change;
        if fill.position_id != Some(pos.id)
            || cache.oms_type(&pos.id) != Some(OmsType::Netting)
            || open.causation_id != Some(fill.event_id)
            || open.event_id == fill.event_id
            || before.is_zero()
            || after.is_zero()
            || (before > Decimal::ZERO) == (after > Decimal::ZERO)
            || (after > Decimal::ZERO) != (fill.order_side == OrderSide::Buy)
            || after.abs() != open.last_qty.as_decimal()
            || change.abs() != fill.last_qty.as_decimal()
            || !cache
                .order(&fill.client_order_id)
                .is_some_and(|order| !order.is_reduce_only() && Self::order_confirms(&order, fill))
        {
            return false;
        }
        let Ok(closing) = Quantity::from_decimal_dp(before.abs(), open.last_qty.precision) else {
            return false;
        };
        fill.split_for_position_flip(closing, Some(pos.id), open.event_id)
            .is_ok_and(|(_, expected)| &expected == open)
    }

    // A repeated callback can coincide with another execution of the same
    // size. The position must identify the execution whose P&L we split.
    fn confirms_execution(
        &self,
        cache: &Cache,
        fill: &OrderFilled,
        change: Decimal,
        owned: &HashMap<StrategyId, Decimal>,
        removed: &HashMap<PositionId, OwnerProof>,
    ) -> bool {
        let id = fill.instrument_id;
        let sid = fill.strategy_id;
        let prev = self
            .strategy_pos_qty
            .get(&(sid, id))
            .copied()
            .unwrap_or_default();
        // A manual trade can extend a reconciled position whose earlier
        // fills have no local order. Its ownership stays unknown, but the
        // native position and trade still prove the execution and leaves.
        let unowned = self.unattributed.contains(&id)
            && prev.is_zero()
            && !owned.contains_key(&sid)
            && cache.order(&fill.client_order_id).is_some_and(|o| {
                local_order(&o)
                    && o.account_id() == Some(fill.account_id)
                    && o.instrument_id() == id
                    && o.strategy_id() == sid
            });
        if !sid.is_external()
            && !unowned
            && owned.get(&sid).copied().unwrap_or_default() - prev != change
        {
            return false;
        }
        let Some(pos) = fill
            .position_id
            .as_ref()
            .and_then(|pos| cache.position(pos))
            .or_else(|| cache.position_for_order_ref(&fill.client_order_id))
        else {
            return false;
        };
        let position_change = self
            .owners
            .get(&id)
            .and_then(|positions| positions.get(&pos.id))
            .map(|proof| proof.change)
            .or_else(|| removed.get(&pos.id).map(|proof| -proof.quantity));
        position_change == Some(change)
            && pos.events.last().is_some_and(|event| {
                event.trade_id == fill.trade_id
                    && event.client_order_id == fill.client_order_id
                    && event.instrument_id == id
                    && event.account_id == fill.account_id
                    && event.strategy_id == sid
                    && event.order_side == fill.order_side
                    && event.last_px == fill.last_px
                    && event.ts_event == fill.ts_event
                    && (event.last_qty == fill.last_qty
                        || Self::confirms_flip(cache, &pos, fill, change))
            })
    }

    // The Cache scan has already refreshed ownership proofs. Defer the
    // quantity change to its own callback or the verified rebuild. Reusing
    // the verified event prefix is safe, but it cannot advance quantity.
    fn defer_change(&mut self, id: InstrumentId, mut removed: HashMap<PositionId, OwnerProof>) {
        self.reset_candidate = None;
        if let Some(current) = self.owners.remove(&id) {
            for (position, mut owner) in current {
                owner.quantity -= owner.change;
                if !owner.quantity.is_zero() {
                    removed.insert(position, owner);
                }
            }
        }
        if !removed.is_empty() {
            self.owners.insert(id, removed);
        }
    }

    fn same_local_order(order: &OrderAny, fill: &OrderFilled) -> bool {
        !fill.strategy_id.is_external()
            && local_order(order)
            && order.account_id() == Some(fill.account_id)
            && order.instrument_id() == fill.instrument_id
            && order.strategy_id() == fill.strategy_id
    }

    pub(super) fn local_execution(cache: &Cache, fill: &OrderFilled) -> bool {
        cache.order(&fill.client_order_id).is_some_and(|order| {
            Self::same_local_order(&order, fill)
                && (Self::order_confirms(&order, fill)
                    // A cancel or amendment preserves the last trade ID.
                    // The position must also confirm the complete fill.
                    || (!matches!(order_events(&order).last(), Some(OrderEventAny::Filled(_) | OrderEventAny::FillVoided(_)))
                        && order.last_trade_id() == Some(fill.trade_id)
                        && order.position_id() == fill.position_id
                        && order.order_side() == fill.order_side
                        && Self::matches_position(cache, fill)))
        })
    }

    // A later partial can supersede both native tails. Membership in the
    // current position proves a gap, never the economics of the callback.
    fn earlier_partial(cache: &Cache, fill: &OrderFilled) -> bool {
        let Some(order) = cache.order(&fill.client_order_id) else {
            return false;
        };
        Self::same_local_order(&order, fill)
            && order.last_trade_id().is_some()
            && !matches!(order_events(&order).last(), Some(OrderEventAny::Filled(e)) if e.trade_id == fill.trade_id)
            && order.order_side() == fill.order_side
            && order.position_id() == fill.position_id
            && fill
                .position_id
                .as_ref()
                .and_then(|id| cache.position(id))
                .is_some_and(|p| {
                    p.account_id == fill.account_id
                        && p.instrument_id == fill.instrument_id
                        && p.strategy_id == fill.strategy_id
                        && p.trade_ids.contains(&fill.trade_id)
                })
    }

    fn pending_owner(&self, cache: &Cache, sid: StrategyId, fill: &OrderFilled) -> bool {
        sid == fill.strategy_id
            && self
                .reset
                .as_ref()
                .is_some_and(|reset| reset.affected.contains_key(&(sid, fill.instrument_id)))
            && Self::local_execution(cache, fill)
    }

    // A notification may only explain one new native event. Do not
    // reconstruct intervening executions, even if the net delta fits.
    fn gap(&self, p: &Position) -> Option<u64> {
        use nautilus_model::position::PositionReplayEvent::Filled;
        let start = self.cursors.get(&p.id).map_or(0, |cursor| cursor.len);
        // A position inherited without a local order keeps its unknown
        // ownership. Its earlier external fills are not a new local batch.
        if p.replay_events.len() <= start + 1
            || (start == 0
                && self.unattributed.contains(&p.instrument_id)
                && self
                    .owners
                    .get(&p.instrument_id)
                    .is_some_and(|proofs| proofs.contains_key(&p.id)))
        {
            return None;
        }
        match p.replay_events.get(start) {
            Some(Filled(first)) => Some(first.ts_event.as_millis() / 1000 / SECS_PER_DAY),
            _ => Some(u64::MAX),
        }
    }

    fn queue_review(&mut self, f: &OrderFilled, day: u64) {
        if self.batches.is_empty() {
            self.reset_candidate = None;
        }
        let since = self
            .batches
            .entry((f.strategy_id, f.instrument_id))
            .or_insert(day);
        if day != *since
            || f.ts_event.as_millis() / 1000 / SECS_PER_DAY != day
            || self.day_utc_index.is_some_and(|d| d != day)
        {
            *since = u64::MAX;
        }
    }

    pub fn stage_prefix(&self, cache: &Cache, p: &Position, covered: &mut Vec<Coverage>) {
        let n = p.replay_events.len();
        if self
            .cursors
            .get(&p.id)
            .is_some_and(|cursor| cursor.len == n)
        {
            return;
        }
        if let Some(f) = p.events.last()
            && Self::local_execution(cache, f)
        {
            covered.push((p.id, n, f.clone(), self.gap(p)));
        }
    }

    pub(super) fn before_reset(&self, day: u64) -> bool {
        self.reset
            .as_ref()
            .is_some_and(|reset| day < reset.reset_day)
    }

    // A NETTING reopen can discard the former position's events. The
    // original order still identifies the execution, but cannot by itself
    // prove that this one fill explains the entire position change.
    fn order_confirms(order: &OrderAny, fill: &OrderFilled) -> bool {
        matches!(order_events(order).last(),Some(OrderEventAny::Filled(e)) if e==fill)
    }

    fn execution_id(fill: &OrderFilled) -> ExecutionId {
        (
            fill.account_id,
            fill.instrument_id,
            fill.client_order_id,
            fill.trade_id,
        )
    }

    fn inferred(
        cache: &Cache,
        fill: &OrderFilled,
        inferred_ids: Option<InferredIds>,
        linked: bool,
    ) -> Option<bool> {
        if !fill.reconciliation {
            return None;
        }
        let query = inferred_ids?;
        let order = cache.order(&fill.client_order_id)?;
        if !linked && !Self::order_confirms(&order, fill) {
            return None;
        }
        Some(query(&order).ok()?.contains(&fill.trade_id))
    }

    fn valued(&self, fill: &OrderFilled) -> bool {
        matches!(
            self.executions.get(&Self::execution_id(fill)),
            Some(ExecutionStatus::Valued | ExecutionStatus::Published(..))
        )
    }

    fn mark_valued(&mut self, fill: &OrderFilled) {
        if let Some(status) = self.executions.get_mut(&Self::execution_id(fill)) {
            *status = ExecutionStatus::Valued;
        }
    }

    fn observe_execution(
        &mut self,
        cache: &Cache,
        fill: &OrderFilled,
        reported: bool,
        earlier: bool,
    ) -> bool {
        let confirmed = if fill.reconciliation {
            reported
        } else {
            fill.position_id
                .as_ref()
                .and_then(|pid| cache.position(pid))
                .or_else(|| cache.position_for_order_ref(&fill.client_order_id))
                .is_some_and(|p| {
                    p.events.last().is_some_and(|e| {
                        Self::execution_id(e) == Self::execution_id(fill)
                            && e.strategy_id == fill.strategy_id
                            && e.ts_event == fill.ts_event
                            && e.order_side == fill.order_side
                            && e.last_px == fill.last_px
                            && (e.last_qty == fill.last_qty
                                || e.causation_id == Some(fill.event_id))
                    })
                })
                || cache
                    .order(&fill.client_order_id)
                    .is_some_and(|o| Self::order_confirms(&o, fill))
                || earlier
        };
        if !confirmed {
            return false;
        }
        let std::collections::hash_map::Entry::Vacant(entry) =
            self.executions.entry(Self::execution_id(fill))
        else {
            return false;
        };
        entry.insert(ExecutionStatus::Seen);
        // Even a round trip changes the account image. A duplicate receipt
        // must not revoke a newer candidate for the same executions.
        self.reset_candidate = None;
        true
    }

    pub(super) fn signed_size(fill: &OrderFilled) -> Decimal {
        if fill.order_side == OrderSide::Buy {
            fill.last_qty.as_decimal()
        } else {
            -fill.last_qty.as_decimal()
        }
    }

    pub(super) fn matches_position(cache: &Cache, fill: &OrderFilled) -> bool {
        fill.position_id
            .as_ref()
            .and_then(|id| cache.position(id))
            .or_else(|| cache.position_for_order_ref(&fill.client_order_id))
            .is_some_and(|p| p.events.last() == Some(fill))
    }

    fn begin_review(&mut self, cache: &Cache, fill: &OrderFilled) -> bool {
        let reset = self.reset.as_mut().expect("late execution in reset window");
        reset.pending = true;
        self.reset_candidate = None;
        let key = (fill.strategy_id, fill.instrument_id);
        reset.affected.entry(key).or_insert_with(|| ReviewTrades {
            reference: self
                .position_mark_px
                .get(&fill.instrument_id)
                .copied()
                .filter(|_| self.strategy_pos_qty.contains_key(&key)),
            quantity: Decimal::ZERO,
            proceeds: Decimal::ZERO,
        });
        Self::local_execution(cache, fill) && Self::matches_position(cache, fill)
    }
}

impl VeloRiskGuard {
    fn review_late_trade(&self, inner: &mut GateInner, cache: &Cache, fill: &OrderFilled) {
        if !inner.ledger.begin_review(cache, fill)
            && self.unverified_strategy_pnl(inner, fill.strategy_id)
        {
            self.checkpoint_changed(inner);
        }
        inner.awaiting_equity = true;
        self.require_fill_verification(inner);
    }
}

impl ExposureView {
    pub fn remember_close_before(&mut self, day: u64) {
        if let Some(prev) = self.day_utc_index
            && prev < day
            && !self.pending_reset()
            && let Some(equity) = self.current_equity
            && self
                .prior_close
                .as_ref()
                .is_none_or(|close| close.day != prev)
        {
            let end = self
                .recovery_equity
                .map_or(equity, |pending| pending.latest);
            self.older_losses
                .extend(self.outstanding_losses.drain().map(|(sid, _)| sid));
            self.reset = None;
            self.prior_close = Some(DayClose {
                day: prev,
                start: self.day_start_equity,
                end,
                account_sample_ms: self.account_sample_ms,
                prices: self.position_mark_px.clone(),
                // The shared day transition captures the limits together
                // with the PnL, even if a fill saved the prices earlier.
                max_daily_loss: None,
                strategies: HashMap::new(),
            });
        }
    }

    pub(super) fn closing_price(
        &mut self,
        day: u64,
        id: InstrumentId,
        opening_price: Decimal,
    ) -> Option<Decimal> {
        let close = self.prior_close.as_mut().filter(|c| c.day == day)?;
        Some(*close.prices.entry(id).or_insert(opening_price))
    }

    fn retire_close(&mut self, event: &OrderFilled) {
        // A close today cannot erase the previous day's price evidence.
        if let Some(close) = &mut self.prior_close
            && close.day == event.ts_event.as_millis() / 1000 / SECS_PER_DAY
        {
            close.prices.remove(&event.instrument_id);
        }
    }

    pub(super) fn for_simulation(initial_equity: Decimal, day: u64) -> Self {
        Self {
            day_start_equity: Some(initial_equity),
            peak_equity: Some(initial_equity),
            current_equity: Some(initial_equity),
            day_utc_index: Some(day),
            ..Self::default()
        }
    }

    fn refresh_ownership(&mut self, id: InstrumentId) {
        // Only the completed projection can tell a true close from two
        // strategies offsetting one another in the same instrument.
        if !self.net_position_qty.contains_key(&id) && !self.holders.contains_key(&id) {
            self.position_mark_px.remove(&id);
            self.admission_px.remove(&id);
            self.last_exposure_price_ns.remove(&id);
        }
        if self.net_position_qty.get(&id).copied().unwrap_or_default()
            == self.attributed_qty.get(&id).copied().unwrap_or_default()
        {
            self.unattributed.remove(&id);
        } else {
            self.unattributed.insert(id);
        }
    }
    fn update_position_qty(&mut self, id: InstrumentId, new_signed_qty: Decimal, ref_px: Decimal) {
        // A quantity repair can arrive without a valued execution.
        if self.reset_candidate.is_some()
            && self.net_position_qty.get(&id).copied().unwrap_or_default() != new_signed_qty
        {
            self.reset_candidate = None;
        }
        let prev = self.position_notional.remove(&id).unwrap_or(Decimal::ZERO);
        self.total_position_notional = (self.total_position_notional - prev).max(Decimal::ZERO);
        let px = if ref_px > Decimal::ZERO {
            self.position_mark_px.insert(id, ref_px);
            ref_px
        } else {
            self.position_mark_px
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
        };
        if new_signed_qty.is_zero() {
            self.net_position_qty.remove(&id);
            return;
        }
        self.net_position_qty.insert(id, new_signed_qty);
        let ntl = new_signed_qty.abs() * self.admission_px.get(&id).copied().unwrap_or(px);
        if ntl > Decimal::ZERO {
            self.position_notional.insert(id, ntl);
            self.total_position_notional += ntl;
        }
    }

    fn update_strategy_position_qty(
        &mut self,
        sid: StrategyId,
        id: InstrumentId,
        new_signed: Decimal,
        ref_px: Decimal,
    ) {
        let key = (sid, id);
        if let Some(prev) = self.strategy_pos_notional.remove(&key) {
            sub_decimal(&mut self.strategy_total_pos_notional, &sid, prev);
        }
        let old = self.strategy_pos_qty.get(&key).copied().unwrap_or_default();
        let total = self.attributed_qty.entry(id).or_default();
        *total += new_signed - old;
        if total.is_zero() {
            self.attributed_qty.remove(&id);
        }
        if new_signed.is_zero() {
            if let Some(holders) = self.holders.get_mut(&id) {
                holders.remove(&sid);
                if holders.is_empty() {
                    self.holders.remove(&id);
                }
            }
            self.strategy_pos_qty.remove(&key);
            return;
        }
        if old.is_zero() {
            self.holders.entry(id).or_default().insert(sid);
        }
        self.strategy_pos_qty.insert(key, new_signed);
        let px = if ref_px > Decimal::ZERO {
            ref_px
        } else {
            self.position_mark_px
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
        };
        let ntl = new_signed.abs() * self.admission_px.get(&id).copied().unwrap_or(px);
        if ntl > Decimal::ZERO {
            self.strategy_pos_notional.insert(key, ntl);
            *self
                .strategy_total_pos_notional
                .entry(sid)
                .or_insert(Decimal::ZERO) += ntl;
        }
    }

    pub fn last_valuation_price_ns(&self, id: &InstrumentId) -> Option<u64> {
        self.last_price_ns.get(id).copied()
    }

    pub fn record_sample_time(&mut self, event_ms: u64) {
        self.account_sample_ms = event_ms;
        self.last_valuation_ms = self.last_valuation_ms.max(event_ms);
    }

    // Both price sources reprice every holder of this instrument. In
    // particular an account-wide TWAP has no submitting strategy ID.
    fn mark_exposure(&mut self, id: InstrumentId, px: Decimal, ts: u64) -> bool {
        if px <= Decimal::ZERO
            || self
                .last_valuation_price_ns(&id)
                .is_some_and(|last| ts < last)
            || self
                .last_exposure_price_ns
                .get(&id)
                .is_some_and(|last| ts < *last)
        {
            return false;
        }
        let qty = self.net_position_qty.get(&id).copied();
        if qty.is_none() && !self.holders.contains_key(&id) {
            return false;
        }
        self.last_exposure_price_ns.insert(id, ts);
        // Repeated admissions at the same price need no holder scan. New
        // fills already inherit this price in update_strategy_position_qty.
        if self.admission_px.get(&id) == Some(&px) {
            return true;
        }
        if let Some(owners) = self.holders.get(&id) {
            for &sid in owners {
                let key = (sid, id);
                let value = self.strategy_pos_qty[&key].abs() * px;
                let prev = self
                    .strategy_pos_notional
                    .insert(key, value)
                    .unwrap_or_default();
                *self.strategy_total_pos_notional.entry(sid).or_default() += value - prev;
            }
        }
        if let Some(qty) = qty {
            let value = qty.abs() * px;
            let prev = self.position_notional.insert(id, value).unwrap_or_default();
            self.total_position_notional += value - prev;
        }
        true
    }

    pub fn accepts_mark(&self, id: InstrumentId, px: Decimal, ts: u64) -> bool {
        px > Decimal::ZERO
            && self
                .last_valuation_price_ns(&id)
                .is_none_or(|last| ts >= last)
            && (self.net_position_qty.contains_key(&id) || self.holders.contains_key(&id))
    }

    // Commit only after valuing the holders against the prior mark.
    pub fn mark_market(&mut self, id: InstrumentId, px: Decimal, ts: u64) {
        self.last_price_ns.insert(id, ts);
        self.position_mark_px.insert(id, px);
        // A market event between two clocks still revalues P&L. Keep the
        // newer exposure quote for both this projection and subsequent fills.
        if self.mark_exposure(id, px, ts) {
            self.admission_px.remove(&id);
        }
    }

    // A REST quote can be newer than the last market callback.
    pub(super) fn mark_for_admission(&mut self, quote: QuoteTick, midpoint: Option<Decimal>) {
        let id = quote.instrument_id;
        if self.net_position_qty.is_empty() && self.holders.is_empty() {
            return;
        }
        let px = midpoint.unwrap_or_else(|| {
            (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO
        });
        if self.mark_exposure(id, px, quote.ts_event.as_u64()) {
            self.admission_px.insert(id, px);
        }
    }

    pub fn strategy_exposure(&self, sid: StrategyId) -> Decimal {
        self.strategy_total_pos_notional
            .get(&sid)
            .copied()
            .unwrap_or(Decimal::ZERO)
            + self
                .reserve
                .strategy_open_notional
                .get(&sid)
                .copied()
                .unwrap_or(Decimal::ZERO)
    }

    pub fn market_exposure(&self, id: InstrumentId) -> Decimal {
        self.position_notional
            .get(&id)
            .copied()
            .unwrap_or(Decimal::ZERO)
            + self
                .reserve
                .market_open_notional
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
    }
    pub fn account_exposure(&self) -> Decimal {
        self.total_position_notional + self.reserve.total_open_notional
    }
    fn clear_positions(&mut self) {
        *self = Self {
            reserve: std::mem::take(&mut self.reserve),
            executions: std::mem::take(&mut self.executions),
            cursors: std::mem::take(&mut self.cursors),
            batches: std::mem::take(&mut self.batches),
            reset: self.reset.take(),
            older_losses: std::mem::take(&mut self.older_losses),
            prior_close: self.prior_close.take(),
            account_loss_day: self.account_loss_day,
            strategy_loss_days: std::mem::take(&mut self.strategy_loss_days),
            outstanding_losses: std::mem::take(&mut self.outstanding_losses),
            account_sample_ms: self.account_sample_ms,
            portfolio_sample_ms: self.account_sample_ms,
            verified_ms: self.verified_ms,
            day_start_equity: self.day_start_equity,
            day_utc_index: self.day_utc_index,
            peak_equity: self.peak_equity,
            current_equity: self.current_equity,
            recovery_equity: self.recovery_equity,
            ..Self::default()
        };
    }
}
