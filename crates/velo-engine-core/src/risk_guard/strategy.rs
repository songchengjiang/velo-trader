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

fn breached_loss(pnl: Decimal, limit: &StrategyRiskLimit) -> Option<Decimal> {
    limit.max_daily_loss.filter(|max| pnl <= -*max)
}

fn breached_rejections(count: u32, limit: &StrategyRiskLimit) -> Option<u32> {
    limit.max_consecutive_rejections.filter(|max| count >= *max)
}

impl ExposureView {
    pub(super) fn continuing_loss(&self, sid: &str) -> bool {
        self.outstanding_losses.contains_key(sid) || self.older_losses.contains(sid)
    }

    pub(super) fn resume_loss_day(&self, sid: &str, close: u64) -> Option<u64> {
        if self
            .prior_close
            .as_ref()
            .filter(|last| last.day == close)
            .and_then(|last| last.strategies.get(sid))
            .is_some_and(|loss| loss.tripped && loss.max_daily_loss.is_some())
        {
            return Some(close);
        }
        self.outstanding_losses
            .get(sid)
            .or_else(|| self.strategy_loss_days.get(sid))
            .copied()
            .filter(|&day| day <= close)
    }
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

    // A retried Clear may have no policy left to remove. Only its successful
    // receipt acknowledges the old losses latched while that policy was absent.
    pub(super) fn clear_unconfigured_losses(&mut self, scope: Option<&str>) {
        let mut released = HashSet::new();
        let today = self.ledger.day_utc_index;
        for losses in [
            &mut self.ledger.strategy_loss_days,
            &mut self.ledger.outstanding_losses,
        ] {
            losses.retain(|sid, day| {
                if scope.is_none_or(|id| id == sid)
                    && !self.config.per_strategy.contains_key(sid)
                    && today.is_some_and(|today| *day < today)
                {
                    self.strategy_state.remove(sid);
                    released.insert(sid.clone());
                    return false;
                }
                true
            });
        }
        self.ledger.older_losses.retain(|sid| {
            if scope.is_none_or(|id| id == sid) && !self.config.per_strategy.contains_key(sid) {
                released.insert(sid.clone());
                return false;
            }
            true
        });
        for sid in released {
            self.sync_strategy_gate(&sid);
        }
    }

    pub(super) fn strategy_paused(&self, sid: &str) -> bool {
        self.config.per_strategy.get(sid).is_some_and(|s| s.paused)
            // A committed Clear or Resume can have removed the configured
            // circuit while its receipt still owes the previous day's veto.
            || self.ledger.strategy_loss_days.contains_key(sid)
            || self.ledger.continuing_loss(sid)
            || self
                .strategy_state
                .get(sid)
                .is_some_and(|s| s.breach.is_some())
    }

    pub(super) fn check_strategy_resume(
        &self,
        sid: &str,
        candidate: &PersistedRiskConfig,
    ) -> Result<(), CommandError> {
        let Some(state) = self.strategy_state.get(sid) else {
            return Ok(());
        };
        let current = self.config.per_strategy.get(sid);
        let proposed = candidate.per_strategy.get(sid);
        // PnL survives resume, so it must satisfy both policies.
        let loss = |limit: &StrategyRiskLimit| breached_loss(state.daily_pnl, limit).is_some();
        if current.is_some_and(loss) {
            return Err(rerr(
                "strategy_halted",
                format!("Strategy {sid} still exceeds its daily loss limit"),
            ));
        }
        if proposed.is_some_and(loss) {
            return Err(rerr(
                "strategy_halted",
                format!("Strategy {sid} already meets the proposed daily loss limit"),
            ));
        }
        // An operator may acknowledge an existing streak, but a mixed Set
        // cannot erase the evidence that would first trip its new threshold.
        let reached = |limit: &StrategyRiskLimit| {
            breached_rejections(state.consecutive_rejections, limit).is_some()
        };
        if proposed.is_some_and(reached) && !current.is_some_and(reached) {
            return Err(rerr(
                "strategy_halted",
                format!("Strategy {sid} already meets the proposed consecutive rejection limit"),
            ));
        }
        Ok(())
    }

    pub(super) fn roll_strategy_day(&mut self, day: u64) {
        for (sid, state) in &mut self.strategy_state {
            if state.day_utc_index.is_none_or(|d| d < day) {
                // Rejection tracking alone does not establish a daily PnL.
                if let Some(close) = &mut self.ledger.prior_close
                    && state.day_utc_index == Some(close.day)
                    && let Some(max) = self
                        .config
                        .per_strategy
                        .get(sid)
                        .and_then(|limit| limit.max_daily_loss)
                {
                    close.strategies.insert(
                        sid.clone(),
                        projection::StrategyClose {
                            pnl: state.daily_pnl,
                            max_daily_loss: Some(max),
                            tripped: self.ledger.strategy_loss_days.get(sid) == Some(&close.day),
                        },
                    );
                    if self.ledger.strategy_loss_days.get(sid) == Some(&close.day)
                        && close.still_breached(sid, close.day)
                    {
                        self.ledger
                            .outstanding_losses
                            .insert(sid.clone(), close.day);
                    }
                }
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
        loss_days: &mut HashMap<String, u64>,
        limit: &StrategyRiskLimit,
        previous: Option<&StrategyRiskLimit>,
    ) -> bool {
        // An existing latch can have a different cause. Evaluate both
        // policies against the same live state at configuration commit.
        let first = state.breach.is_none();
        let reason = if let Some(max) = breached_loss(state.daily_pnl, limit)
            && (first || previous.is_some_and(|old| breached_loss(state.daily_pnl, old).is_none()))
        {
            if let Some(day) = state.day_utc_index {
                loss_days.insert(sid.to_owned(), day);
            }
            format!(
                "Strategy {sid} daily PnL {} breached loss limit {max}",
                state.daily_pnl
            )
        } else if let Some(max) = breached_rejections(state.consecutive_rejections, limit)
            && (first
                || state.breach.as_deref() == Some(Self::POSITION_HOLD)
                || previous.is_some_and(|old| {
                    breached_rejections(state.consecutive_rejections, old).is_none()
                }))
        {
            // A new display reason does not acknowledge a daily loss.
            format!("Strategy {sid} reached {max} consecutive order rejections")
        } else {
            return false;
        };
        self.latch_strategy_breach(sid, state, reason);
        true
    }

    pub(super) fn refresh_strategy_limits(
        &self,
        inner: &mut GateInner,
        previous: Option<&PersistedRiskConfig>,
        resume: Option<&str>,
    ) {
        // A late execution can latch an unacknowledged loss while the
        // strategy is absent. An edit to another scope must not erase it.
        inner.strategy_state.retain(|sid, state| {
            inner.config.per_strategy.contains_key(sid)
                || (state.breach.is_some()
                    && previous.is_some_and(|old| !old.per_strategy.contains_key(sid)))
        });
        inner.ledger.strategy_loss_days.retain(|sid, _| {
            inner.strategy_state.contains_key(sid)
                || previous.is_some_and(|old| !old.per_strategy.contains_key(sid))
        });
        let mut halted = Vec::new();
        let unlimited = StrategyRiskLimit::default();
        for (sid, limit) in &inner.config.per_strategy {
            if limit.max_daily_loss.is_none()
                && limit.max_consecutive_rejections.is_none()
                && !inner.strategy_state.contains_key(sid)
            {
                continue;
            }
            let state = inner.strategy_state.entry(sid.clone()).or_default();
            // A limit enabled mid-day starts tracking even if its first
            // nonzero PnL arrives after rollover. Preserve any existing run.
            if limit.max_daily_loss.is_some() {
                state.day_utc_index = state.day_utc_index.or(inner.ledger.day_utc_index);
            }
            if resume == Some(sid.as_str()) {
                // The independent closed-day veto survives publication
                // until the matching recovery receipt is confirmed.
                inner.ledger.strategy_loss_days.remove(sid);
                state.breach = None;
                state.consecutive_rejections = 0;
            }
            let old = previous.map(|config| config.per_strategy.get(sid).unwrap_or(&unlimited));
            if self.check_strategy_circuit(
                sid,
                state,
                &mut inner.ledger.strategy_loss_days,
                limit,
                old,
            ) {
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
        loss_days: &mut HashMap<String, u64>,
        sid: StrategyId,
        limit: &StrategyRiskLimit,
        day: u64,
        delta: Decimal,
    ) -> PnlChange {
        // A strategy may be enabled partway through the current ledger day.
        // Only the shared valuation step resets an existing daily PnL.
        if limit.max_daily_loss.is_none()
            || delta.is_zero()
            || *state.day_utc_index.get_or_insert(day) != day
        {
            return PnlChange::Unchanged;
        }
        let previous = state.daily_pnl;
        state.daily_pnl += delta;
        // A rejection may already have closed the gate. Each *crossing*
        // still invalidates decisions, even if prices recover before commit.
        if let Some(max) = breached_loss(state.daily_pnl, limit)
            && breached_loss(previous, limit).is_none()
        {
            let reason = format!(
                "Strategy {sid} daily PnL {} breached loss limit {max}",
                state.daily_pnl
            );
            loss_days.insert(sid.to_string(), day);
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
        if inner.strategy_state.is_empty() || movement.is_zero() {
            return;
        }
        let Some(holders) = inner.ledger.holders.get(&id) else {
            return;
        };
        let mut changed = false;
        let mut halted = Vec::new();
        for &sid in holders {
            if let Some(state) = inner.strategy_state.get_mut(sid.as_str())
                && let Some(limit) = inner.config.per_strategy.get(sid.as_str())
            {
                let qty = inner.ledger.strategy_pos_qty[&(sid, id)];
                let change = self.add_strategy_pnl(
                    state,
                    &mut inner.ledger.strategy_loss_days,
                    sid,
                    limit,
                    day,
                    qty * movement,
                );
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
        if inner
            .config
            .per_strategy
            .get(sid.as_str())
            .is_none_or(|limit| limit.max_daily_loss.is_none())
        {
            return false;
        }
        let reason = format!("Strategy {sid} PnL cannot be verified after recovery");
        // The caller compares ownership proofs before replacing the old
        // projection. A repeated read of the same image has no lost owner.
        // Losing ownership proof cannot invalidate an already proven loss.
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
        // The next UTC day retires the reset window. A published image
        // can resolve the pending cause before rollover, never replay PnL.
        if let Some(reset) = inner.ledger.reset.as_mut()
            && !reset.pending
            && reset.reset_day < day
            && recovered.is_some()
        {
            let previous = reset.reset_day;
            let mut positions = std::mem::take(&mut reset.strategies);
            self.settle_position_holds(inner, &mut positions, recovered, previous, false);
        }
        self.apply_valuation_step(inner, day, None, |inner| {
            self.mark_strategy_snapshot(inner, day, marks, recovered, None);
        });
    }

    pub(super) fn mark_strategy_snapshot(
        &self,
        inner: &mut GateInner,
        day: u64,
        marks: &HashMap<InstrumentId, Decimal>,
        recovered: Option<&HashMap<(StrategyId, InstrumentId), Decimal>>,
        event_ns: Option<u64>,
    ) {
        if inner.strategy_state.is_empty() {
            return;
        }
        let mut movements = HashMap::new();
        let mut settled = inner
            .ledger
            .reset
            .as_mut()
            .filter(|reset| !reset.pending && reset.reset_day == day)
            .map(|reset| std::mem::take(&mut reset.strategies))
            .unwrap_or_default();
        self.settle_position_holds(inner, &mut settled, recovered, day, true);
        for (&(sid, id), position) in &settled {
            if !inner
                .config
                .per_strategy
                .get(sid.as_str())
                .is_some_and(|l| l.max_daily_loss.is_some())
            {
                continue;
            }
            let known = recovered.unwrap_or(&inner.ledger.strategy_pos_qty);
            let total = movements.entry(sid).or_insert(Some(Decimal::ZERO));
            let qty = known.get(&(sid, id)).copied().unwrap_or_default();
            if qty != position.expected {
                *total = None;
                continue;
            }
            // Realized PnL and fees were posted per execution. Only the
            // remaining cost and any verified overnight movement are due.
            let endpoint = marks.get(&id).copied().filter(|&px| {
                px > Decimal::ZERO
                    && event_ns.is_none_or(|ts| inner.ledger.accepts_mark(id, px, ts))
            });
            if let Some(delta) = total {
                if let Some(mark) = position.reference {
                    *delta += position.priced.quantity * mark - position.priced.cost;
                    if !qty.is_zero() {
                        if let Some(px) = endpoint {
                            *delta += qty * (px - mark);
                        } else {
                            *total = None;
                        }
                    }
                } else if let Some(px) = endpoint {
                    *delta += position.priced.quantity * px - position.priced.cost;
                }
            }
        }
        for (&(sid, id), &qty) in &inner.ledger.strategy_pos_qty {
            if settled.contains_key(&(sid, id)) {
                continue;
            }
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
                && event_ns.is_none_or(|ts| inner.ledger.accepts_mark(id, *new, ts))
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
            let change = self.add_strategy_pnl(
                state,
                &mut inner.ledger.strategy_loss_days,
                sid,
                limit,
                day,
                delta,
            );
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

    // This hold is visible immediately, but is not an independently proven
    // loss. Only this cause can expire at complete publication.
    const POSITION_HOLD: &str = "Strategy daily loss pending prior UTC position verification";

    pub(super) fn post_recovery_trade(
        &self,
        inner: &mut GateInner,
        fill: &OrderFilled,
        day: u64,
        reported: bool,
    ) {
        let sid = fill.strategy_id;
        let position = inner.ledger.strategy_basis(fill);
        let before = position.correction;
        let mut value = position.execute(fill, day);
        let adjustment = position.correction - before;
        value.daily_pnl += adjustment;
        // Keep the independent circuit on the realized result including
        // all other markets, even while the visible estimate is below limit.
        let correction: Decimal = inner
            .ledger
            .reset
            .iter()
            .flat_map(|reset| &reset.strategies)
            .filter(|((owner, _), _)| *owner == sid)
            .map(|(_, basis)| basis.correction)
            .sum();
        if let Some(state) = inner.strategy_state.get_mut(sid.as_str()) {
            state.daily_pnl += correction - adjustment;
        }
        self.strategy_fill(inner, fill, value, reported);
        if let Some(state) = inner.strategy_state.get_mut(sid.as_str()) {
            state.daily_pnl -= correction;
            if state.breach.is_none()
                && correction > Decimal::ZERO
                && breached_loss(state.daily_pnl, &inner.config.per_strategy[sid.as_str()])
                    .is_some()
            {
                self.latch_strategy_breach(sid.as_str(), state, Self::POSITION_HOLD.to_owned());
                inner.bump_strategy_halt(sid.as_str());
                inner.sync_strategy_gate(sid.as_str());
                self.publish_change();
            }
        }
    }

    fn settle_position_holds(
        &self,
        inner: &mut GateInner,
        settled: &mut HashMap<(StrategyId, InstrumentId), projection::StrategyBasis>,
        recovered: Option<&HashMap<(StrategyId, InstrumentId), Decimal>>,
        day: u64,
        same_day: bool,
    ) {
        let mut holds = HashMap::new();
        for (&(sid, id), basis) in settled {
            let Some(state) = inner.strategy_state.get_mut(sid.as_str()) else {
                continue;
            };
            let Some(corrected) = basis.corrected else {
                continue;
            };
            let known = recovered.unwrap_or(&inner.ledger.strategy_pos_qty);
            if !basis.proven || known.get(&(sid, id)).copied().unwrap_or_default() != basis.expected
            {
                // Even an apparent zero is inconclusive without the
                // original execution and a matching ownership image.
                if self.unverified_strategy_pnl(inner, sid) {
                    self.checkpoint_changed(inner);
                }
                continue;
            }
            let flat = basis.overnight.is_zero();
            if flat && same_day {
                // Move the displayed estimate to the confirmed cost before
                // testing the final mark. It may cross the limit in its own right.
                state.daily_pnl += basis.correction;
                basis.priced = corrected;
            }
            if state.breach.as_deref() == Some(Self::POSITION_HOLD) {
                *holds.entry(sid).or_insert(true) &= flat;
            }
        }
        for (sid, corrected) in holds {
            let state = inner.strategy_state.get_mut(sid.as_str()).unwrap();
            if corrected {
                state.breach = None;
            } else {
                // A matching late opening has restored the original basis.
                // The close crossed its limit even if it has since rebounded.
                inner.ledger.strategy_loss_days.insert(sid.to_string(), day);
                self.latch_strategy_breach(
                    sid.as_str(),
                    state,
                    format!("Strategy {sid} daily PnL breached loss limit on a verified close"),
                );
            }
            inner.sync_strategy_gate(sid.as_str());
            self.checkpoint_changed(inner);
            self.publish_change();
        }
    }

    // Account and strategy share the same split at the UTC boundary.
    pub(super) fn strategy_fill(
        &self,
        inner: &mut GateInner,
        fill: &OrderFilled,
        value: valuation::FillValuation,
        reported: bool,
    ) {
        let sid = fill.strategy_id;
        if (fill.reconciliation && !reported) || sid.is_external() {
            return;
        }
        self.apply_valuation_step(inner, value.day, None, |inner| {
            // A late fee can be the first proof that yesterday's loss
            // crossed the limit. Keep the latch, never carry the fee into
            // today's P&L or roll the published day backwards.
            let mut crossed = false;
            if !value.closing_pnl.is_zero()
                && let Some(close) = &mut inner.ledger.prior_close
                && let Some(previous) = close.strategies.get_mut(sid.as_str())
            {
                let before = previous.pnl;
                previous.pnl += value.closing_pnl;
                if previous
                    .max_daily_loss
                    .is_some_and(|max| previous.pnl > -max)
                    && inner.ledger.outstanding_losses.get(sid.as_str()) == Some(&close.day)
                {
                    // A rebound changes whether an in-flight receipt must
                    // preserve the veto. It never resumes the circuit itself.
                    inner.ledger.outstanding_losses.remove(sid.as_str());
                    inner
                        .ledger
                        .strategy_loss_days
                        .entry(sid.to_string())
                        .or_insert(close.day);
                }
                if let Some(max) = previous.max_daily_loss
                    && previous.pnl <= -max
                    && before > -max
                {
                    previous.tripped = true;
                    // The policy may already have been removed by a Clear
                    // whose final receipt failed. Preserve the circuit only,
                    // without installing a new policy or tracking today's PnL.
                    if !inner.config.per_strategy.contains_key(sid.as_str()) {
                        // Resume invalidates queued orders by enumerating the
                        // current policies. This strategy is missing from it.
                        inner.dispatch_epoch += 1;
                        inner
                            .strategy_resume_epoch
                            .insert(sid, inner.dispatch_epoch);
                    }
                    let state = inner.strategy_state.entry(sid.to_string()).or_default();
                    inner
                        .ledger
                        .outstanding_losses
                        .insert(sid.to_string(), close.day);
                    // The outstanding loss tracks this close independently.
                    // Its late crossing must not displace today's evidence.
                    inner
                        .ledger
                        .strategy_loss_days
                        .entry(sid.to_string())
                        .and_modify(|day| *day = (*day).max(close.day))
                        .or_insert(close.day);
                    self.latch_strategy_breach(
                        sid.as_str(),
                        state,
                        format!(
                            "Strategy {sid} previous UTC daily PnL {} breached loss limit {max}",
                            previous.pnl
                        ),
                    );
                    crossed = true;
                }
            }
            let pnl = if let Some(state) = inner.strategy_state.get_mut(sid.as_str())
                && let Some(limit) = inner.config.per_strategy.get(sid.as_str())
            {
                self.add_strategy_pnl(
                    state,
                    &mut inner.ledger.strategy_loss_days,
                    sid,
                    limit,
                    value.day,
                    value.daily_pnl,
                )
            } else {
                PnlChange::Unchanged
            };
            if crossed || pnl != PnlChange::Unchanged {
                if crossed || pnl == PnlChange::CrossedLimit {
                    inner.bump_strategy_halt(sid.as_str());
                    inner.sync_strategy_gate(sid.as_str());
                }
                self.checkpoint_changed(inner);
            }
        });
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
        let Some(limit) = inner.config.per_strategy.get(sid.as_str()) else {
            return;
        };
        let Some(state) = inner.strategy_state.get_mut(sid.as_str()) else {
            return;
        };
        if rejected {
            state.consecutive_rejections = state.consecutive_rejections.saturating_add(1);
            let triggered = self.check_strategy_circuit(
                sid.as_str(),
                state,
                &mut inner.ledger.strategy_loss_days,
                limit,
                None,
            );
            if state.breach.is_some() {
                // Each distinct rejection over the threshold is new evidence,
                // even when an earlier one has already latched the circuit.
                if triggered || breached_rejections(state.consecutive_rejections, limit).is_some() {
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
