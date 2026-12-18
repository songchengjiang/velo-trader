//! Strategy circuits only close new risk for their own strategy. Position
//! ownership comes from the validated cache projection, never from a net
//! account balance or another strategy's equity.
use super::*;
use velo_storage::StrategyRiskLimit;

impl GateInner {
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
        self.audit_breach(
            &rerr("strategy_halted", reason.clone()),
            StrategyId::new_checked(sid).ok(),
        );
        state.breach = Some(reason);
    }

    pub(super) fn refresh_strategy_limits(&self, inner: &mut GateInner, resume: Option<&str>) {
        inner
            .strategy_state
            .retain(|sid, _| inner.config.per_strategy.contains_key(sid));
        for (sid, limit) in &inner.config.per_strategy {
            if limit.max_daily_loss.is_none() && limit.max_consecutive_rejections.is_none() {
                continue;
            }
            let state = inner.strategy_state.entry(sid.clone()).or_default();
            if resume == Some(sid.as_str()) {
                state.breach = None;
                state.consecutive_rejections = 0;
            }
            self.check_strategy_circuit(sid, state, limit);
        }
    }

    fn add_strategy_pnl(
        &self,
        state: &mut StrategyRiskState,
        sid: StrategyId,
        limit: &StrategyRiskLimit,
        day: u64,
        delta: Decimal,
    ) -> bool {
        if limit.max_daily_loss.is_none() || state.day_utc_index.is_some_and(|d| d > day) {
            return false;
        }
        if state.day_utc_index != Some(day) {
            state.day_utc_index = Some(day);
            state.daily_pnl = Decimal::ZERO;
        } else if delta.is_zero() {
            return false;
        }
        state.daily_pnl += delta;
        self.check_strategy_circuit(sid.as_str(), state, limit);
        true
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
        for &sid in holders {
            if let Some(state) = inner.strategy_state.get_mut(sid.as_str()) {
                let qty = inner.ledger.strategy_pos_qty[&(sid, id)];
                let limit = &inner.config.per_strategy[sid.as_str()];
                changed |= self.add_strategy_pnl(state, sid, limit, day, qty * movement);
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
        if self.add_strategy_pnl(
            state,
            sid,
            limit,
            day,
            change * (mark - fill.last_px.as_decimal()) - fee,
        ) {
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
            self.check_strategy_circuit(
                sid.as_str(),
                state,
                &inner.config.per_strategy[sid.as_str()],
            );
        } else if state.consecutive_rejections != 0 {
            state.consecutive_rejections = 0;
        } else {
            return;
        }
        self.checkpoint_changed(inner);
        self.publish_change();
    }
}
