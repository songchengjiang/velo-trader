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
    // Last close minus marked inventory, carried forward by verified trades.
    pub(super) execution_cash: Option<Decimal>,
    pub(super) reset: Option<ResetBasis>,
    pub(super) account_sample_ms: u64,
    pub(super) prices: HashMap<InstrumentId, Decimal>,
    pub(super) max_daily_loss: Option<Decimal>,
    pub(super) strategies: HashMap<String, StrategyClose>,
}

// A matched report can already include the cash of two late executions
// whose signed sizes cancel. Keep the reset's cash component independent of
// subsequent price moves until a fresh image confirms the whole change.
pub(super) struct ResetBasis {
    pub(super) account_ms: u64,
    pub(super) cash: Decimal,
    pub(super) unexplained: Option<Decimal>,
    // Only evidence of a later day, never a valuation or a sample timestamp.
    pub(super) observed_day: u64,
    seen: HashSet<(AccountId, InstrumentId, ClientOrderId, TradeId)>,
    pub(super) pending: HashMap<InstrumentId, LateExecutions>,
    pub(super) round_trips: Vec<LateExecutions>,
    path: Option<ResetPath<Arc<ResetPoint>>>,
}

impl ResetBasis {
    pub(super) fn new(
        account_ms: u64,
        cash: Decimal,
        projected: Option<Decimal>,
        equity: Decimal,
        marks: &HashMap<InstrumentId, Decimal>,
    ) -> Self {
        Self {
            account_ms,
            cash,
            unexplained: projected.map(|p| cash - p),
            observed_day: account_ms / 1000 / SECS_PER_DAY,
            seen: HashSet::new(),
            pending: HashMap::new(),
            round_trips: Vec::new(),
            path: Some(ResetPath::new(equity, marks, equity)),
        }
    }

    // Old executions can arrive even after the entire recovery trade sequence.
    // The path therefore starts at the reset itself.
    pub(super) fn record(
        &mut self,
        equity: Decimal,
        marks: &HashMap<InstrumentId, Decimal>,
        peak: Option<Decimal>,
        limit: Option<Decimal>,
    ) {
        if let Some(path) = &mut self.path {
            path.record(equity, marks, limit);
        } else {
            self.path = Some(ResetPath::new(equity, marks, peak.unwrap_or(equity)));
        }
    }

    pub(super) fn confirmed(&mut self) {
        if !self.round_trips.is_empty() {
            self.unexplained = Some(Decimal::ZERO);
            self.round_trips.clear();
        }
        self.pending.clear();
        // Re-anchor at the published sample. Its cash includes this correction.
        self.path = None;
    }

    // Before a matching image, an unmatched leg can still belong to an
    // already paid round trip. Only use a cost-neutral increment on an
    // existing marked position with no unresolved reset cash.
    fn projected_adjustment(&self) -> Option<ResetAdjustment> {
        let first = &self.path.as_ref()?.first;
        for (id, group) in &self.pending {
            if !group.quantity.is_zero()
                && (!group.pnl.is_zero()
                    || self.unexplained != Some(Decimal::ZERO)
                    || !first.marks.contains_key(id))
            {
                return None;
            }
        }
        self.adjustment()
    }

    // Derive the expected cash independently of the next report. A signed
    // inventory change was absent from the matched reset. A complete round
    // trip, on the other hand, may already have settled in its balance.
    pub(super) fn adjustment(&self) -> Option<ResetAdjustment> {
        let mut cash = self.cash;
        let mut opening = Decimal::ZERO;
        let mut overnight = Decimal::ZERO;
        for group in self.pending.values() {
            cash += group.cash;
            opening += group.pnl;
            overnight += group.overnight;
        }
        if !self.round_trips.is_empty() {
            let before = self.unexplained?;
            let trips = &self.round_trips;
            let after = trips.iter().map(|t| t.cash).sum::<Decimal>() - before;
            cash += after;
            if before.is_zero() {
                opening += trips.iter().map(|t| t.pnl).sum::<Decimal>();
            } else if !after.is_zero() {
                // Partial coverage needs a complete group on one side and
                // the same PnL for every possible allocation.
                if trips.iter().any(|t| t.cash != t.pnl)
                    || !trips.iter().any(|t| t.cash == before || t.cash == after)
                {
                    return None;
                }
                opening += after;
            }
        }
        let path = self.path.as_ref()?.corrected(opening, &self.pending);
        Some(ResetAdjustment {
            cash,
            opening,
            overnight,
            path,
        })
    }
}

pub(super) struct ResetAdjustment {
    pub(super) cash: Decimal,
    pub(super) opening: Decimal,
    overnight: Decimal,
    path: ResetPath<Decimal>,
}

#[derive(Default)]
pub(super) struct LateExecutions {
    pub(super) quantity: Decimal,
    pub(super) cash: Decimal,
    pub(super) pnl: Decimal,
    pub(super) overnight: Decimal,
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

// Only the reset, extremes and one ordered peak/trough pair survive. Keep
// the marks at these observations so a late signed lot can be valued at
// the first price even after a later tick or account image replaced it.
struct ResetPoint {
    equity: Decimal,
    marks: HashMap<InstrumentId, Decimal>,
}

struct ResetPath<T> {
    prior_peak: Decimal,
    first: T,
    high: T,
    low: T,
    drawdown: Option<(T, T)>,
}

impl ResetPath<Arc<ResetPoint>> {
    fn new(equity: Decimal, marks: &HashMap<InstrumentId, Decimal>, prior_peak: Decimal) -> Self {
        let first = Arc::new(ResetPoint {
            equity,
            marks: marks.clone(),
        });
        Self {
            prior_peak,
            high: first.clone(),
            low: first.clone(),
            first,
            drawdown: None,
        }
    }

    fn record(
        &mut self,
        equity: Decimal,
        marks: &HashMap<InstrumentId, Decimal>,
        limit: Option<Decimal>,
    ) {
        let high = self.high.equity.max(equity);
        let worse = limit.is_some_and(|limit| {
            // A constant cash shift changes every margin by the same amount.
            let margin =
                |peak: Decimal, low: Decimal| (peak - low) * Decimal::from(100) - peak * limit;
            self.drawdown
                .as_ref()
                .is_none_or(|(peak, low)| margin(high, equity) > margin(peak.equity, low.equity))
        });
        if !worse && equity <= self.high.equity && equity >= self.low.equity {
            return;
        }
        let point = Arc::new(ResetPoint {
            equity,
            marks: marks.clone(),
        });
        if equity > self.high.equity {
            self.high = point.clone();
        }
        if equity < self.low.equity {
            self.low = point.clone();
        }
        if worse {
            self.drawdown = Some((self.high.clone(), point));
        }
    }

    fn corrected(
        &self,
        opening: Decimal,
        pending: &HashMap<InstrumentId, LateExecutions>,
    ) -> ResetPath<Decimal> {
        let value = |point: &ResetPoint| {
            pending
                .iter()
                .fold(point.equity + opening, |v, (id, group)| {
                    // Cash minus closing PnL is the signed cost at yesterday's
                    // close. A market absent at reset has only its proven delta.
                    v + point.marks.get(id).map_or(group.overnight, |px| {
                        group.quantity * *px + group.cash - group.pnl
                    })
                })
        };
        ResetPath {
            prior_peak: self.prior_peak,
            first: value(&self.first),
            high: value(&self.high),
            low: value(&self.low),
            drawdown: self.drawdown.as_ref().map(|(h, l)| (value(h), value(l))),
        }
    }
}

impl ResetPath<Decimal> {
    fn breach(
        &self,
        config: &PersistedRiskConfig,
        start: Option<Decimal>,
    ) -> Option<(&'static str, String)> {
        let check = |peak, current| {
            policy::check_drawdown_breach(
                config,
                &ExposureView {
                    current_equity: Some(current),
                    peak_equity: Some(peak),
                    day_start_equity: start,
                    ..ExposureView::default()
                },
            )
        };
        // The published peak precedes this whole suffix. Internal peaks
        // only apply to subsequent lows.
        let peak = self.prior_peak.max(start.unwrap_or(self.prior_peak));
        check(peak, self.first)
            .or_else(|| check(peak.max(self.first), self.low.min(self.high)))
            .or_else(|| {
                let (high, low) = self.drawdown?;
                check(high, low)
            })
    }
}

impl RecoveryEquity {
    pub(super) fn new(latest: Decimal, peak: Option<Decimal>) -> Self {
        Self {
            latest,
            peak: peak.unwrap_or(latest),
        }
    }

    pub(super) fn confirm_reset(
        &mut self,
        config: &PersistedRiskConfig,
        start: Option<Decimal>,
        change: &ResetAdjustment,
    ) -> Option<(&'static str, String)> {
        self.latest += change.opening + change.overnight;
        // Discard the provisional high, which may still include a missing
        // fee. The high entering the path is already committed.
        let path = &change.path;
        self.peak = path
            .prior_peak
            .max(path.first)
            .max(path.high)
            .max(path.low)
            .max(self.latest);
        path.breach(config, start)
    }
}

// The venue can still revoke an image after the risk callback returns.
// A new rebuild drops this candidate, but preserves the unsettled ResetBasis.
pub(super) struct ResetCandidate {
    pub(super) sample_ms: u64,
    pub(super) equity: Decimal,
    pub(super) epoch: u64,
    pub(super) cash: Decimal,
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
        if let Some(reset) = self
            .prior_close
            .as_mut()
            .and_then(|close| close.reset.as_mut())
        {
            reset.record(
                pending.latest,
                &self.position_mark_px,
                self.peak_equity,
                config.max_drawdown_pct,
            );
            if !reset.pending.is_empty() {
                let change = reset.projected_adjustment()?;
                let start = self.day_start_equity.map(|v| v + change.opening);
                return change.path.breach(config, start);
            }
        }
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

    fn first_reset_execution(&mut self, fill: &OrderFilled) -> bool {
        self.prior_close
            .as_mut()
            .and_then(|close| close.reset.as_mut())
            .is_none_or(|basis| {
                basis.seen.insert((
                    fill.account_id,
                    fill.instrument_id,
                    fill.client_order_id,
                    fill.trade_id,
                ))
            })
    }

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
            self.prior_close = Some(DayClose {
                day: prev,
                start: self.day_start_equity,
                end,
                execution_cash: self.cash_at(end, &self.position_mark_px),
                reset: None,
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
