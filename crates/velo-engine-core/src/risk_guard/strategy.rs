//! Strategy circuits only close new risk for their own strategy. Position
//! ownership comes from the validated cache projection, never from a net
//! account balance or another strategy's equity.
use super::*;
use velo_storage::StrategyRiskLimit;

#[derive(PartialEq)]
enum PnlChange {
    Unchanged,
    Updated,
    CrossedLimit,
}

impl GateInner {
    pub(super) fn strategy_counter(&mut self, strategy: Option<&str>) -> &Arc<AtomicU64> {
        match strategy {
            Some(sid) => self.strategy_halt_epochs.entry(sid.to_owned()).or_default(),
            None => &self.strategy_halt_epoch,
        }
    }

    pub(super) fn bump_strategy_halt(&mut self, sid: &str) {
        self.strategy_counter(Some(sid))
            .fetch_add(1, Ordering::Release);
        self.strategy_halt_epoch.fetch_add(1, Ordering::Release);
    }

    pub(super) fn sync_strategy_gate(&self, sid: &str) {
        for gate in &self.opening_gates {
            gate.set_strategy_paused(sid, self.strategy_paused(sid));
        }
    }

    pub(super) fn strategy_paused(&self, sid: &str) -> bool {
        self.config.per_strategy.get(sid).is_some_and(|s| s.paused)
            || self
                .strategy_state
                .get(sid)
                .is_some_and(|s| s.breach.is_some())
    }

    pub(super) fn check_strategy_resume(&self, sid: &str) -> Result<(), CommandError> {
        if let Some(limit) = self
            .config
            .per_strategy
            .get(sid)
            .and_then(|s| s.max_daily_loss)
            && self
                .strategy_state
                .get(sid)
                .is_some_and(|s| s.daily_pnl <= -limit)
        {
            return Err(rerr(
                "strategy_halted",
                format!("Strategy {sid} still exceeds its daily loss limit"),
            ));
        }
        Ok(())
    }

    pub(super) fn roll_strategy_day(&mut self, day: u64) {
        for state in self.strategy_state.values_mut() {
            if state.day_utc_index.is_none_or(|d| d < day) {
                state.day_utc_index = Some(day);
                state.daily_pnl = Decimal::ZERO;
            }
        }
    }
}

impl VeloRiskGuard {
    fn latch_strategy_breach(&self, sid: &str, state: &mut StrategyRiskState, reason: String) {
        self.audit_breach(
            &rerr("strategy_halted", reason.clone()),
            StrategyId::new_checked(sid).ok(),
        );
        state.breach = Some(reason);
    }

    fn check_strategy_circuit(
        &self,
        sid: &str,
        state: &mut StrategyRiskState,
        limit: &StrategyRiskLimit,
    ) {
        if state.breach.is_some() {
            return;
        }
        let reason = if let Some(max) = limit.max_daily_loss
            && state.daily_pnl <= -max
        {
            format!(
                "Strategy {sid} daily PnL {} breached loss limit {max}",
                state.daily_pnl
            )
        } else if let Some(max) = limit.max_consecutive_rejections
            && state.consecutive_rejections >= max
        {
            format!("Strategy {sid} reached {max} consecutive order rejections")
        } else {
            return;
        };
        self.latch_strategy_breach(sid, state, reason);
    }

    pub(super) fn refresh_strategy_limits(&self, inner: &mut GateInner, resume: Option<&str>) {
        inner
            .strategy_state
            .retain(|sid, _| inner.config.per_strategy.contains_key(sid));
        let mut halted = Vec::new();
        for (sid, limit) in &inner.config.per_strategy {
            if limit.max_daily_loss.is_none() && limit.max_consecutive_rejections.is_none() {
                continue;
            }
            let state = inner.strategy_state.entry(sid.clone()).or_default();
            if resume == Some(sid.as_str()) {
                state.breach = None;
                state.consecutive_rejections = 0;
            }
            let was_halted = state.breach.is_some();
            self.check_strategy_circuit(sid, state, limit);
            if !was_halted && state.breach.is_some() {
                halted.push(sid.clone());
            }
        }
        for sid in halted {
            inner.bump_strategy_halt(&sid);
        }
    }

    fn add_strategy_pnl(
        &self,
        state: &mut StrategyRiskState,
        sid: StrategyId,
        limit: &StrategyRiskLimit,
        day: u64,
        delta: Decimal,
    ) -> PnlChange {
        let Some(max) = limit.max_daily_loss else {
            return PnlChange::Unchanged;
        };
        if state.day_utc_index.is_some_and(|d| d > day) {
            return PnlChange::Unchanged;
        }
        if state.day_utc_index != Some(day) {
            state.day_utc_index = Some(day);
            state.daily_pnl = Decimal::ZERO;
        } else if delta.is_zero() {
            return PnlChange::Unchanged;
        }
        let previous = state.daily_pnl;
        state.daily_pnl += delta;
        // A rejection may already have closed the gate. Each *crossing*
        // still invalidates decisions, even if prices recover before commit.
        if previous > -max && state.daily_pnl <= -max {
            let reason = format!(
                "Strategy {sid} daily PnL {} breached loss limit {max}",
                state.daily_pnl
            );
            self.latch_strategy_breach(sid.as_str(), state, reason);
            PnlChange::CrossedLimit
        } else {
            PnlChange::Updated
        }
    }

    pub(super) fn mark_strategies(
        &self,
        inner: &mut GateInner,
        id: InstrumentId,
        day: u64,
        movement: Decimal,
    ) {
        if inner.strategy_state.is_empty() || inner.ledger.day_utc_index.is_some_and(|d| d > day) {
            return;
        }
        let Some(holders) = inner.ledger.holders.get(&id) else {
            return;
        };
        let mut changed = false;
        let mut halted = Vec::new();
        for &sid in holders {
            if let Some(state) = inner.strategy_state.get_mut(sid.as_str()) {
                let qty = inner.ledger.strategy_pos_qty[&(sid, id)];
                let limit = &inner.config.per_strategy[sid.as_str()];
                let change = self.add_strategy_pnl(state, sid, limit, day, qty * movement);
                changed |= change != PnlChange::Unchanged;
                if change == PnlChange::CrossedLimit {
                    halted.push(sid);
                }
            }
        }
        for sid in halted {
            inner.bump_strategy_halt(sid.as_str());
            inner.sync_strategy_gate(sid.as_str());
        }
        if changed {
            self.checkpoint_changed(inner);
            self.publish_change();
        }
    }

    pub(super) fn unverified_strategy_pnl(&self, inner: &mut GateInner, sid: StrategyId) -> bool {
        let Some(state) = inner.strategy_state.get_mut(sid.as_str()) else {
            return false;
        };
        if inner.config.per_strategy[sid.as_str()]
            .max_daily_loss
            .is_none()
        {
            return false;
        }
        let reason = format!("Strategy {sid} PnL cannot be verified after recovery");
        // The caller compares ownership proofs before replacing the old
        // projection. A repeated read of the same image has no lost owner.
        self.latch_strategy_breach(sid.as_str(), state, reason);
        inner.bump_strategy_halt(sid.as_str());
        inner.sync_strategy_gate(sid.as_str());
        true
    }

    // A single account image moves all instruments together. Evaluate each
    // strategy once, before the old prices and ownership proofs are replaced.
    pub(super) fn value_strategy_snapshot(
        &self,
        inner: &mut GateInner,
        day: u64,
        marks: &HashMap<InstrumentId, Decimal>,
        recovered: Option<&HashMap<(StrategyId, InstrumentId), Decimal>>,
    ) {
        if inner.strategy_state.is_empty() || inner.ledger.day_utc_index != Some(day) {
            return;
        }
        let mut movements = HashMap::<StrategyId, Option<Decimal>>::new();
        for (&(sid, id), &qty) in &inner.ledger.strategy_pos_qty {
            if !inner
                .config
                .per_strategy
                .get(sid.as_str())
                .is_some_and(|l| l.max_daily_loss.is_some())
            {
                continue;
            }
            let total = movements.entry(sid).or_insert(Some(Decimal::ZERO));
            if let (Some(old), Some(new), Some(delta)) = (
                inner.ledger.position_mark_px.get(&id),
                marks.get(&id),
                total.as_mut(),
            ) && *new > Decimal::ZERO
                && recovered.is_none_or(|known| known.get(&(sid, id)) == Some(&qty))
            {
                *delta += qty * (*new - *old);
            } else if recovered.is_some() {
                // With a different quantity or owner the price difference
                // alone is not a PnL. Require operator review for that run.
                *total = None;
            }
        }
        let mut changed = false;
        for (sid, movement) in movements {
            let Some(delta) = movement else {
                changed |= self.unverified_strategy_pnl(inner, sid);
                continue;
            };
            let Some(state) = inner.strategy_state.get_mut(sid.as_str()) else {
                continue;
            };
            let limit = &inner.config.per_strategy[sid.as_str()];
            let change = self.add_strategy_pnl(state, sid, limit, day, delta);
            changed |= change != PnlChange::Unchanged;
            if change == PnlChange::CrossedLimit {
                inner.bump_strategy_halt(sid.as_str());
                inner.sync_strategy_gate(sid.as_str());
            }
        }
        if changed {
            self.checkpoint_changed(inner);
            self.publish_change();
        }
    }

    // On a confirmed linear fill, signed size * (mark - execution price)
    // settles the gap to the current mark. The size change test filters
    // notifications already included in the cache projection.
    pub(super) fn strategy_fill(
        &self,
        inner: &mut GateInner,
        fill: &OrderFilled,
        change: Decimal,
        mark: Decimal,
    ) {
        let sid = fill.strategy_id;
        let day = fill.ts_event.as_millis() / 1000 / SECS_PER_DAY;
        if change.is_zero()
            || change.abs() != fill.last_qty.as_decimal()
            || (change > Decimal::ZERO) != (fill.order_side == OrderSide::Buy)
            || inner.ledger.day_utc_index.is_some_and(|d| d > day)
            || fill.reconciliation
            || sid.is_external()
        {
            return;
        }
        let Some(state) = inner.strategy_state.get_mut(sid.as_str()) else {
            return;
        };
        let fee = fill
            .commission
            .filter(|f| f.currency == nautilus_model::types::Currency::USDC())
            .map_or(Decimal::ZERO, |f| f.as_decimal());
        let limit = &inner.config.per_strategy[sid.as_str()];
        let pnl = self.add_strategy_pnl(
            state,
            sid,
            limit,
            day,
            change * (mark - fill.last_px.as_decimal()) - fee,
        );
        if pnl != PnlChange::Unchanged {
            if pnl == PnlChange::CrossedLimit {
                inner.bump_strategy_halt(sid.as_str());
                inner.sync_strategy_gate(sid.as_str());
            }
            self.checkpoint_changed(inner);
        }
    }

    pub fn on_order_accepted(&self, cid: &ClientOrderId) {
        self.record_decision(&mut self.inner.lock().unwrap(), cid, false);
    }

    pub(super) fn record_rejection(&self, cid: &ClientOrderId) {
        let mut inner = self.inner.lock().unwrap();
        self.record_decision(&mut inner, cid, true);
        inner.amendments.remove(cid);
        if inner.ledger.reserve.remove_open_order(cid).is_some() {
            self.publish_change();
        }
    }

    pub(super) fn record_decision(
        &self,
        inner: &mut GateInner,
        cid: &ClientOrderId,
        rejected: bool,
    ) {
        // A second ACK, a duplicate terminal notification or an external
        // order must never reset or increment a local strategy's counter.
        let Some(sid) = inner.pending_decisions.remove(cid) else {
            return;
        };
        let Some(state) = inner.strategy_state.get_mut(sid.as_str()) else {
            return;
        };
        if rejected {
            state.consecutive_rejections = state.consecutive_rejections.saturating_add(1);
            let limit = &inner.config.per_strategy[sid.as_str()];
            let was_halted = state.breach.is_some();
            self.check_strategy_circuit(sid.as_str(), state, limit);
            if state.breach.is_some() {
                // Each distinct rejection over the threshold is new evidence,
                // even when an earlier one has already latched the circuit.
                if !was_halted
                    || limit
                        .max_consecutive_rejections
                        .is_some_and(|max| state.consecutive_rejections >= max)
                {
                    inner.bump_strategy_halt(sid.as_str());
                }
                inner.sync_strategy_gate(sid.as_str());
            }
        } else if state.consecutive_rejections != 0 {
            state.consecutive_rejections = 0;
        } else {
            return;
        }
        self.checkpoint_changed(inner);
        self.publish_change();
    }
}
