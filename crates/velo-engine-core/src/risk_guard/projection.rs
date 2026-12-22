//! Project native positions and orders into risk aggregates. Both fill refreshes
//! and complete rebuilds use the same ownership proof and exposure arithmetic.
use super::*;
use nautilus_model::{
    enums::OmsType, events::OrderEventAny, identifiers::TradeId, position::Position,
    types::Quantity,
};

mod fills;
mod reconcile;
pub use reconcile::OpenOrderSnapshot;

/// Keep only a verified prefix of native events. No position quantities are
/// accumulated from order events. A cold rebuild verifies the entire prefix.
#[derive(Default)]
struct OwnerProof {
    prefix: Option<(ClientOrderId, usize, TradeId, bool)>,
    quantity: Decimal,
    change: Decimal,
}
impl OwnerProof {
    fn verify(&mut self, cache: &Cache, p: &Position) -> bool {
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
        let ok = valid
            && p.events[start..].iter().all(|e| {
                e.strategy_id == p.strategy_id
                    && e.account_id == p.account_id
                    && e.instrument_id == p.instrument_id
                    && cache.order(&e.client_order_id).is_some_and(|order| {
                        order.account_id() == Some(p.account_id)
                            && order.strategy_id() == p.strategy_id
                            && order.instrument_id() == p.instrument_id
                            && !order.init_event().reconciliation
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

pub fn verified_position_owner(cache: &Cache, p: &Position) -> bool {
    OwnerProof::default().verify(cache, p)
}

/// The last observed UTC close, kept only for the running session.
pub(super) struct DayClose {
    pub(super) day: u64,
    pub(super) start: Option<Decimal>,
    // Today's watermarks can be reset independently of yesterday's result.
    pub(super) end: Decimal,
    pub(super) account_sample_ms: u64,
    pub(super) prices: HashMap<InstrumentId, Decimal>,
    pub(super) max_daily_loss: Option<Decimal>,
    pub(super) strategies: HashMap<String, StrategyClose>,
}

// The manual reset belongs to this session, even without a recorded close.
// Only a complete published image can consume a pending batch.
pub(super) struct ResetBasis {
    pub(super) reset_day: u64,
    pub(super) pending: bool,
    pub(super) crossed_midnight: bool,
    pub(super) strategies: HashMap<(StrategyId, InstrumentId), StrategyBasis>,
}

type InferredIds = fn(&OrderAny) -> anyhow::Result<Vec<TradeId>>;

#[derive(PartialEq)]
enum ExecutionStatus {
    Seen,
    Valued,
}

// Keep the last confirmed basis until the batch publishes. When old
// reductions are incomplete, isolate today's result without the disputed lot.
// Neither basis supplies market prices to the account projection.
#[derive(Clone, Copy, Default)]
pub(super) struct ExecutionCost {
    pub(super) quantity: Decimal,
    pub(super) cost: Decimal,
}

pub(super) struct StrategyBasis {
    pub(super) reference: Option<Decimal>,
    pub(super) expected: Decimal,
    pub(super) overnight: Decimal,
    pub(super) priced: ExecutionCost,
    pub(super) corrected: Option<ExecutionCost>,
    pub(super) correction: Decimal,
    pub(super) proven: bool,
    pub(super) started: bool,
}

pub(super) struct StrategyClose {
    pub(super) pnl: Decimal,
    pub(super) max_daily_loss: Option<Decimal>,
    // A later crossing today can replace the displayed reason. It cannot
    // change which close the operator acknowledges when resuming.
    pub(super) tripped: bool,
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
    pub(super) fn clear_limits(&mut self, strategy: Option<&str>) {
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
pub(super) struct RecoveryEquity {
    pub(super) latest: Decimal,
    pub(super) peak: Decimal,
}

impl RecoveryEquity {
    pub(super) fn new(latest: Decimal, peak: Option<Decimal>) -> Self {
        Self {
            latest,
            peak: peak.unwrap_or(latest),
        }
    }
}

// The venue can still revoke an image after the risk callback returns.
// A new rebuild drops this candidate, but preserves the unsettled ResetBasis.
pub(super) struct ResetCandidate {
    pub(super) sample_ms: u64,
    pub(super) equity: Decimal,
    pub(super) epoch: u64,
    pub(super) positions: Vec<(InstrumentId, Decimal, Decimal)>,
    pub(super) ownership: PositionOwnership,
    pub(super) liquidation: liquidation::LiquidationGuard,
}

// Valuation and attribution belong to the same image. Neither can be
// applied ahead of the balance used to settle subsequent executions.
pub(super) struct PositionOwnership {
    owners: HashMap<InstrumentId, HashMap<PositionId, OwnerProof>>,
    known: HashMap<(StrategyId, InstrumentId), Decimal>,
    cached: bool,
}

impl PositionOwnership {
    pub(super) fn install(
        self,
        gate: &VeloRiskGuard,
        inner: &mut GateInner,
        positions: &[(InstrumentId, Decimal, Decimal)],
        recovery_day: Option<u64>,
    ) {
        if let Some(day) = recovery_day
            && !inner.strategy_state.is_empty()
        {
            let marks = positions.iter().map(|&(id, _, px)| (id, px)).collect();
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
pub(super) struct ExposureView {
    pub(super) reserve: OpenOrderReserve,
    owners: HashMap<InstrumentId, HashMap<PositionId, OwnerProof>>,
    pub(super) unattributed: HashSet<InstrumentId>,
    pub(super) net_position_qty: HashMap<InstrumentId, Decimal>,
    attributed_qty: HashMap<InstrumentId, Decimal>,
    pub(super) holders: HashMap<InstrumentId, HashSet<StrategyId>>,
    // The fill path seeds this valuation clock from its first usable BBO.
    // Admission may move exposure ahead of it, never the equity basis.
    last_price_ns: HashMap<InstrumentId, u64>,
    last_exposure_price_ns: HashMap<InstrumentId, u64>,
    admission_px: HashMap<InstrumentId, Decimal>,
    pub(super) position_mark_px: HashMap<InstrumentId, Decimal>,
    // Only the last observed close can be amended by a late execution.
    // Keep its prices separate from the continuously repriced projection.
    pub(super) prior_close: Option<DayClose>,
    // Retain native identities across resets and projection rebuilds. The
    // event can predate even the most recent amendable UTC close.
    executions: HashMap<ExecutionId, ExecutionStatus>,
    pub(super) reset: Option<ResetBasis>,
    pub(super) reset_candidate: Option<ResetCandidate>,
    // Identify the loss actually being acknowledged, even after a rebound.
    // Like the amendable close these records only exist within a session.
    pub(super) account_loss_day: Option<u64>,
    pub(super) strategy_loss_days: HashMap<String, u64>,
    // A current-day crossing can replace the displayed reason, but not
    // acknowledge a closed day's continuing loss for this strategy.
    pub(super) outstanding_losses: HashMap<String, u64>,
    // Once a close is no longer amendable only its unacknowledged veto
    // matters. Keep a single bit per strategy, not a history of days.
    pub(super) older_losses: HashSet<String>,
    position_notional: HashMap<InstrumentId, Decimal>,
    total_position_notional: Decimal,
    pub(super) strategy_pos_qty: HashMap<(StrategyId, InstrumentId), Decimal>,
    strategy_pos_notional: HashMap<(StrategyId, InstrumentId), Decimal>,
    strategy_total_pos_notional: HashMap<StrategyId, Decimal>,
    pub(super) account_sample_ms: u64,
    // A portfolio valuation or full rebuild fences even net-flat markets.
    pub(super) portfolio_sample_ms: u64,
    // Unlike a market tick, a later execution changes the cash/position basis.
    pub(super) last_fill_ms: u64,
    pub(super) market_fill_ms: HashMap<InstrumentId, u64>,
    pub(super) last_valuation_ms: u64,
    pub(super) day_start_equity: Option<Decimal>,
    pub(super) day_utc_index: Option<u64>,
    pub(super) peak_equity: Option<Decimal>,
    pub(super) current_equity: Option<Decimal>,
    pub(super) recovery_equity: Option<RecoveryEquity>,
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
            || !cache.order(&fill.client_order_id).is_some_and(|order| {
                !order.is_reduce_only()
                    && matches!(order.last_event(), OrderEventAny::Filled(original) if original == fill)
            })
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
                !o.init_event().reconciliation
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

    pub(super) fn local_execution(cache: &Cache, fill: &OrderFilled) -> bool {
        !fill.strategy_id.is_external()
            && cache.order(&fill.client_order_id).is_some_and(|order| {
                !order.init_event().reconciliation
                    && order.account_id() == Some(fill.account_id)
                    && order.instrument_id() == fill.instrument_id
                    && order.strategy_id() == fill.strategy_id
                    && Self::order_confirms(&order, fill)
            })
    }

    fn pending_owner(&self, cache: &Cache, sid: StrategyId, fill: &OrderFilled) -> bool {
        sid == fill.strategy_id
            && self
                .reset
                .as_ref()
                .is_some_and(|reset| reset.strategies.contains_key(&(sid, fill.instrument_id)))
            && Self::local_execution(cache, fill)
    }

    // A position may already contain multiple fills. Only an entirely
    // proven local batch can account for a larger change than the callback.
    fn proven_opening_batch(
        &self,
        cache: &Cache,
        fill: &OrderFilled,
        owned: &HashMap<StrategyId, Decimal>,
        change: Decimal,
    ) -> bool {
        let sid = fill.strategy_id;
        let id = fill.instrument_id;
        let Some(today) = self.day_utc_index else {
            return false;
        };
        if self.strategy_pos_qty.contains_key(&(sid, id))
            || owned.get(&sid) != Some(&change)
            || self.unattributed.contains(&id)
        {
            return false;
        }
        fill.position_id
            .as_ref()
            .and_then(|id| cache.position(id))
            .or_else(|| cache.position_for_order_ref(&fill.client_order_id))
            .is_some_and(|p| {
                p.signed_decimal_qty() == change
                    && p.events.len() > 1
                    && p.events.contains(fill)
                    && p.events.iter().all(|e| {
                        e.strategy_id == sid
                            && e.account_id == fill.account_id
                            && e.instrument_id == id
                            && !e.reconciliation
                            && e.ts_event.as_millis() / 1000 / SECS_PER_DAY <= today
                            && Self::local_execution(cache, e)
                    })
                    && p.events.iter().map(Self::signed_size).sum::<Decimal>() == change
            })
    }

    // Original position order determines the basis, independently of
    // notification order. Never reconstruct missing legs from a net delta.
    fn opening_batch(&self, cache: &Cache, fill: &OrderFilled) -> Option<Vec<OrderFilled>> {
        let position = fill
            .position_id
            .as_ref()
            .and_then(|id| cache.position(id))
            .or_else(|| cache.position_for_order_ref(&fill.client_order_id))?;
        let today = self.day_utc_index?;
        if !position.events.iter().all(|e| {
            let day = e.ts_event.as_millis() / 1000 / SECS_PER_DAY;
            e.order_side == fill.order_side
                && (day == today
                    || (day + 1 == today
                        && self
                            .prior_close
                            .as_ref()
                            .is_some_and(|close| close.day == day)))
                && !self.valued(e)
        }) {
            return None;
        }
        // A native callback can be out of order across midnight. Keep
        // native order on ties and settle each fee on the execution day.
        let mut events = position.events.clone();
        events.sort_by_key(|e| e.ts_event);
        Some(events)
    }

    // Cache can already contain the whole batch (including a flat round
    // trip). A zero position delta alone neither proves nor refutes a fill.
    fn confirms_native_trade(cache: &Cache, fill: &OrderFilled) -> bool {
        let Some(position) = fill
            .position_id
            .as_ref()
            .and_then(|id| cache.position(id))
            .or_else(|| cache.position_for_order_ref(&fill.client_order_id))
        else {
            return false;
        };
        position.events.iter().rev().any(|event| {
            event.account_id == fill.account_id
                && event.instrument_id == fill.instrument_id
                && event.strategy_id == fill.strategy_id
                && event.trade_id == fill.trade_id
                && event.client_order_id == fill.client_order_id
                && event.ts_event == fill.ts_event
                && event.order_side == fill.order_side
                && event.last_px == fill.last_px
                && (event.last_qty == fill.last_qty || event.causation_id == Some(fill.event_id))
        })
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
        order.trade_ids().contains(&&fill.trade_id)
            && order
                .events()
                .into_iter()
                .rev()
                .any(|event| matches!(event, OrderEventAny::Filled(e) if e == fill))
    }

    fn execution_id(fill: &OrderFilled) -> ExecutionId {
        (
            fill.account_id,
            fill.instrument_id,
            fill.client_order_id,
            fill.trade_id,
        )
    }

    fn reported(cache: &Cache, fill: &OrderFilled, inferred_ids: Option<InferredIds>) -> bool {
        fill.reconciliation
            && inferred_ids.is_some_and(|query| {
                cache.order(&fill.client_order_id).is_some_and(|o| {
                    Self::order_confirms(&o, fill)
                        && query(&o).is_ok_and(|ids| !ids.contains(&fill.trade_id))
                })
            })
    }

    fn valued(&self, fill: &OrderFilled) -> bool {
        self.executions.get(&Self::execution_id(fill)) == Some(&ExecutionStatus::Valued)
    }

    fn mark_valued(&mut self, fill: &OrderFilled) {
        if let Some(status) = self.executions.get_mut(&Self::execution_id(fill)) {
            *status = ExecutionStatus::Valued;
        }
    }

    fn observe_execution(&mut self, cache: &Cache, fill: &OrderFilled, reported: bool) -> bool {
        let confirmed = if fill.reconciliation {
            reported
        } else {
            Self::confirms_native_trade(cache, fill)
                || cache
                    .order(&fill.client_order_id)
                    .is_some_and(|o| Self::order_confirms(&o, fill))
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

    pub(super) fn strategy_basis(&mut self, fill: &OrderFilled) -> &mut StrategyBasis {
        let reset = self.reset.as_mut().expect("execution in reset window");
        let key = (fill.strategy_id, fill.instrument_id);
        reset.strategies.entry(key).or_insert_with(|| {
            let quantity = self.strategy_pos_qty.get(&key).copied().unwrap_or_default();
            let reference = self
                .position_mark_px
                .get(&fill.instrument_id)
                .copied()
                .filter(|_| !quantity.is_zero());
            StrategyBasis {
                reference,
                expected: quantity,
                overnight: quantity,
                priced: ExecutionCost {
                    quantity: reference.map_or(Decimal::ZERO, |_| quantity),
                    cost: quantity * reference.unwrap_or_default(),
                },
                corrected: None,
                correction: Decimal::ZERO,
                proven: true,
                started: false,
            }
        })
    }

    fn in_position_history(cache: &Cache, fill: &OrderFilled) -> bool {
        use nautilus_model::position::PositionReplayEvent::Filled;
        fill.position_id
            .as_ref()
            .and_then(|id| cache.position(id))
            .or_else(|| cache.position_for_order_ref(&fill.client_order_id))
            .is_some_and(|p| {
                p.replay_events
                    .iter()
                    .rev()
                    .any(|e| matches!(e, Filled(f) if f == fill))
            })
    }

    fn begin_review(&mut self, cache: &Cache, fill: &OrderFilled, tracked: bool) {
        self.reset
            .as_mut()
            .expect("late execution in reset window")
            .pending = true;
        self.reset_candidate = None;
        if tracked && Self::local_execution(cache, fill) {
            let proven = Self::in_position_history(cache, fill);
            let basis = self.strategy_basis(fill);
            basis.proven &= proven;
            basis.expected += Self::signed_size(fill);
            basis.overnight += Self::signed_size(fill);
        }
    }
}

// A later callback can arrive first. Consume any unobserved, proven local
// trades preceding it in the native position, in native order. Never infer
// a report's source from its identifier or use a provisional price as a mark.
impl VeloRiskGuard {
    fn recovery_strategy_trade(
        &self,
        inner: &mut GateInner,
        cache: &Cache,
        fill: &OrderFilled,
        day: u64,
        inferred_ids: Option<InferredIds>,
    ) {
        let p = fill
            .position_id
            .as_ref()
            .and_then(|id| cache.position(id))
            .or_else(|| cache.position_for_order_ref(&fill.client_order_id));
        use nautilus_model::position::PositionReplayEvent::Filled;
        // events starts over on a NETTING reopen. The native replay stream
        // still owns the closing trade of the previous cycle.
        if let Some(p) = p
            && let Some(index) = p
                .replay_events
                .iter()
                .rposition(|e| matches!(e, Filled(f) if f == fill))
        {
            let mut predecessors = Vec::new();
            for event in p.replay_events[..index].iter().rev() {
                let Filled(f) = event else { break };
                if f.strategy_id != fill.strategy_id
                    || f.instrument_id != fill.instrument_id
                    || f.account_id != fill.account_id
                    || f.ts_event.as_millis() / 1000 / SECS_PER_DAY > day
                    || inner
                        .ledger
                        .executions
                        .contains_key(&ExposureView::execution_id(f))
                {
                    break;
                }
                if !ExposureView::local_execution(cache, f)
                    || (f.reconciliation && !ExposureView::reported(cache, f, inferred_ids))
                {
                    // A gap may hide the close of a previous cycle. Never
                    // price it from the next open or assume report origin.
                    if self.unverified_strategy_pnl(inner, fill.strategy_id) {
                        self.checkpoint_changed(inner);
                    }
                    break;
                }
                predecessors.push(f);
            }
            for f in predecessors.into_iter().rev() {
                if !inner.ledger.observe_execution(cache, f, f.reconciliation) {
                    continue;
                }
                if f.ts_event.as_millis() / 1000 / SECS_PER_DAY < day {
                    inner.ledger.begin_review(cache, f, true);
                    inner.awaiting_equity = true;
                    self.require_fill_verification(inner);
                } else {
                    self.post_recovery_trade(inner, f, day, f.reconciliation);
                }
            }
        }
        self.post_recovery_trade(inner, fill, day, fill.reconciliation);
    }
}

impl ExposureView {
    pub(super) fn remember_close_before(&mut self, day: u64) {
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
        let basis = *close.prices.entry(id).or_insert(opening_price);
        // Use the old basis for this close, then retire it. A net of zero
        // can still have open positions, including external hedge legs.
        if !self.owners.contains_key(&id) {
            close.prices.remove(&id);
        }
        Some(basis)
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

    pub(super) fn last_valuation_price_ns(&self, id: &InstrumentId) -> Option<u64> {
        self.last_price_ns.get(id).copied()
    }

    pub(super) fn record_sample_time(&mut self, event_ms: u64) {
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

    pub(super) fn accepts_mark(&self, id: InstrumentId, px: Decimal, ts: u64) -> bool {
        px > Decimal::ZERO
            && self
                .last_valuation_price_ns(&id)
                .is_none_or(|last| ts >= last)
            && (self.net_position_qty.contains_key(&id) || self.holders.contains_key(&id))
    }

    // Commit only after valuing the holders against the prior mark.
    pub(super) fn mark_market(&mut self, id: InstrumentId, px: Decimal, ts: u64) {
        self.last_price_ns.insert(id, ts);
        self.position_mark_px.insert(id, px);
        // A market event between two clocks still revalues P&L. Keep the
        // newer exposure quote for both this projection and subsequent fills.
        if self.mark_exposure(id, px, ts) {
            self.admission_px.remove(&id);
        }
    }

    // A REST quote can be newer than the last market callback.
    pub(super) fn mark_for_admission(
        &mut self,
        quote: QuoteTick,
        _sids: impl Iterator<Item = StrategyId>,
    ) {
        let id = quote.instrument_id;
        if self.net_position_qty.is_empty() && self.holders.is_empty() {
            return;
        }
        let px = (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO;
        if self.mark_exposure(id, px, quote.ts_event.as_u64()) {
            self.admission_px.insert(id, px);
        }
    }

    pub(super) fn strategy_exposure(&self, sid: StrategyId) -> Decimal {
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

    pub(super) fn market_exposure(&self, id: InstrumentId) -> Decimal {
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
    pub(super) fn account_exposure(&self) -> Decimal {
        self.total_position_notional + self.reserve.total_open_notional
    }
    fn clear_positions(&mut self) {
        *self = Self {
            reserve: std::mem::take(&mut self.reserve),
            executions: std::mem::take(&mut self.executions),
            reset: self.reset.take(),
            older_losses: std::mem::take(&mut self.older_losses),
            prior_close: self.prior_close.take(),
            account_loss_day: self.account_loss_day,
            strategy_loss_days: std::mem::take(&mut self.strategy_loss_days),
            outstanding_losses: std::mem::take(&mut self.outstanding_losses),
            account_sample_ms: self.account_sample_ms,
            portfolio_sample_ms: self.account_sample_ms,
            day_start_equity: self.day_start_equity,
            day_utc_index: self.day_utc_index,
            peak_equity: self.peak_equity,
            current_equity: self.current_equity,
            recovery_equity: self.recovery_equity,
            ..Self::default()
        };
    }
}

#[test]
fn admission_refreshes_exposure_without_consuming_intermediate_marks_or_account_samples() {
    let gate = VeloRiskGuard::in_memory();
    let market = "BTC-USD-PERP.HYPERLIQUID";
    let id = InstrumentId::from(market);
    gate.sync_from_snapshot(&[(id, Decimal::ONE, 100.into())], &[]);
    gate.on_equity_at(1000.into(), 0);
    gate.on_mark(id, 100.into(), 10);
    let twap = ProposedRiskOrder {
        client_order_id: ClientOrderId::from("TWAP-1"),
        instrument_id: id,
        strategy_id: None,
        side: OrderSide::Buy,
        price: Price::from("120"),
        quantity: Decimal::ONE,
        reduce_only: false,
        notional: None,
        is_resting_limit: false,
    };
    let check = OpeningPriceCheck {
        instrument_id: id,
        side: twap.side,
        quantity: twap.quantity,
        reduce_only: false,
        worst_exec_price: 120.into(),
    };
    let qty = nautilus_model::types::Quantity::from("1");
    let quote = QuoteTick::new(id, twap.price, twap.price, qty, qty, 100.into(), 100.into());
    let book = OrderBookFreshness::healthy(Some(quote), 100);
    gate.admit_with_price_guard(&[twap], &[check], Some(&book), 1)
        .unwrap();
    let exposure = || gate.inner.lock().unwrap().ledger.market_exposure(id);
    assert_eq!(exposure(), Decimal::from(240));
    assert_eq!(gate.status().current_equity, Some(1000.into()));
    gate.on_mark(id, 80.into(), 50);
    gate.on_mark(id, 90.into(), 40);
    assert_eq!(gate.status().current_equity, Some(980.into()));
    assert_eq!(exposure(), Decimal::from(240));
    assert!(gate.on_account_valuation(975.into(), 60, &HashMap::from([(id, 75.into())])));
    assert_eq!(gate.status().current_equity, Some(975.into()));
    assert_eq!(exposure(), Decimal::from(240));
    gate.on_mark(id, 90.into(), 101);
    assert_eq!(gate.status().current_equity, Some(990.into()));
    assert_eq!(exposure(), Decimal::from(210));
}

#[test]
fn twap_quote_marks_holder_and_account_before_stale_strategy_admission() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let sid = StrategyId::from("STRAT-1");
    let mut cfg = PersistedRiskConfig::default();
    cfg.per_strategy.insert(
        sid.to_string(),
        velo_storage::StrategyRiskLimit {
            max_market_exposure: Some(50450.into()),
            ..Default::default()
        },
    );
    let gate = VeloRiskGuard::in_memory_with_config(cfg).unwrap();
    let order = ProposedRiskOrder {
        client_order_id: ClientOrderId::from("OPEN"),
        instrument_id: id,
        strategy_id: Some(sid),
        side: OrderSide::Buy,
        price: Price::from("50000"),
        quantity: Decimal::ONE,
        reduce_only: false,
        notional: None,
        is_resting_limit: true,
    };
    gate.admit(std::slice::from_ref(&order)).unwrap();
    gate.on_order_filled(
        &order.client_order_id,
        id,
        order.side,
        Decimal::ONE,
        50000.into(),
        true,
    );
    gate.on_equity_at(100000.into(), 0);
    gate.on_mark(id, 50000.into(), 10);
    let admit = |o: ProposedRiskOrder, ts: u64| {
        let size = nautilus_model::types::Quantity::from("1");
        let q = QuoteTick::new(id, o.price, o.price, size, size, ts.into(), ts.into());
        let check = OpeningPriceCheck {
            instrument_id: id,
            side: o.side,
            quantity: o.quantity,
            reduce_only: false,
            worst_exec_price: o.price.as_decimal(),
        };
        gate.admit_with_price_guard(
            &[o],
            &[check],
            Some(&OrderBookFreshness::healthy(Some(q), 30)),
            1,
        )
    };
    let cid = ClientOrderId::from("TWAP");
    admit(
        ProposedRiskOrder {
            client_order_id: cid,
            strategy_id: None,
            price: Price::from("50200"),
            quantity: Decimal::new(2, 3),
            is_resting_limit: false,
            ..order
        },
        30,
    )
    .unwrap();
    gate.on_mark(id, 50100.into(), 20);
    assert_eq!(gate.status().current_equity, Some(100100.into()));
    gate.release(&cid);
    let (owner, account) = {
        let guard = gate.inner.lock().unwrap();
        (
            guard.ledger.strategy_exposure(sid),
            guard.ledger.account_exposure(),
        )
    };
    let decision = admit(
        ProposedRiskOrder {
            client_order_id: ClientOrderId::from("MORE"),
            quantity: Decimal::new(8, 3),
            ..order
        },
        10,
    );
    eprintln!("holder={owner} account={account} plus 400: {decision:?}");
    assert_eq!((owner, account), (50200.into(), 50200.into()));
    let err = decision.unwrap_err();
    assert_eq!(err.code, "risk_limit_exceeded");
    assert!(err.message.contains("50600"), "{err}");
}
