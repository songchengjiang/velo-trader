//! Session equity for linear, USDC-settled positions. An account sample
//! replaces the estimate. Price moves and confirmed fills update it between
//! samples, using position quantities projected from Cache.
use super::*;

#[derive(Clone, Copy)]
pub(super) struct FillValuation {
    pub(super) day: u64,
    pub(super) daily_pnl: Decimal,
    pub(super) closing_pnl: Decimal,
    market: InstrumentId,
    quantity: Decimal,
    cash: Decimal,
}

// A nonzero, exact Cache delta proves the fill was not in the previous
// projection, even at the same millisecond as a matched account image.
fn fill_pnl(fill: &OrderFilled, change: Decimal, mark: Decimal) -> Option<Decimal> {
    if change.is_zero()
        || change.abs() != fill.last_qty.as_decimal()
        || (change > Decimal::ZERO) != (fill.order_side == OrderSide::Buy)
    {
        return None;
    }
    let fee = fill
        .commission
        .filter(|f| f.currency == nautilus_model::types::Currency::USDC())
        .map_or(Decimal::ZERO, |f| f.as_decimal());
    Some(change * (mark - fill.last_px.as_decimal()) - fee)
}

impl ExposureView {
    // For a linear perpetual, subtracting signed inventory at the marks
    // of this image removes price changes from the cash comparison.
    pub(super) fn cash_at(
        &self,
        equity: Decimal,
        marks: &HashMap<InstrumentId, Decimal>,
    ) -> Option<Decimal> {
        self.net_position_qty
            .iter()
            .try_fold(equity, |cash, (id, qty)| {
                Some(cash - *qty * *marks.get(id)?)
            })
    }

    pub(super) fn remember_reset_basis(&mut self) {
        if let Some(cash) = self
            .current_equity
            .and_then(|v| self.cash_at(v, &self.position_mark_px))
            && let Some(close) = self.prior_close.as_mut()
            && self.account_sample_ms / 1000 / SECS_PER_DAY > close.day
        {
            close.reset = Some(projection::ResetBasis::new(
                self.account_sample_ms,
                cash,
                close.execution_cash,
            ));
        }
    }

    pub(super) fn pending_reset(&self) -> bool {
        self.prior_close
            .as_ref()
            .and_then(|c| c.reset.as_ref())
            .is_some_and(|b| !b.pending.is_empty())
    }

    fn observe_reset_day(&mut self, day: u64) {
        if let Some(basis) = self.prior_close.as_mut().and_then(|c| c.reset.as_mut()) {
            basis.observed_day = basis.observed_day.max(day);
        }
    }

    // A single fill cannot establish coverage. Wait for the verified
    // position image, and never net quantities across instruments.
    fn settle_reset(&mut self, cash: Decimal, publish: bool) -> Option<Decimal> {
        let basis = self.prior_close.as_mut()?.reset.as_mut()?;
        let mut missing = Decimal::ZERO;
        let mut expected = basis.cash;
        for fills in basis.pending.values() {
            // A signed size change was absent from the matched reset.
            expected += fills.cash;
            missing += fills.pnl;
        }
        // Check both sides of the reset. An equal debit in a later balance
        // could belong to today's round trip, even on the same instrument.
        // Keep the evidence until confirmed executions reconcile both images.
        let after = cash - expected;
        if basis.round_trips.is_empty() {
            if !after.is_zero() {
                return None;
            }
        } else {
            let before = basis.unexplained?;
            let trips = &basis.round_trips;
            if before + after != trips.iter().map(|t| t.cash).sum::<Decimal>() {
                return None;
            }
            if before.is_zero() {
                missing += trips.iter().map(|t| t.pnl).sum::<Decimal>();
            } else if !after.is_zero() {
                // Partial coverage is identifiable if a complete group
                // explains one side and every allocation gives the same PnL.
                if trips.iter().any(|t| t.cash != t.pnl)
                    || !trips.iter().any(|t| t.cash == before || t.cash == after)
                {
                    return None;
                }
                missing += after;
            }
        }
        if publish {
            if !basis.round_trips.is_empty() {
                basis.unexplained = Some(Decimal::ZERO);
                basis.round_trips.clear();
            }
            basis.cash = cash;
            basis.pending.clear();
        }
        Some(missing)
    }

    fn adjust_start(&mut self, pnl: Decimal) {
        if let Some(start) = &mut self.day_start_equity {
            *start += pnl;
            self.peak_equity = Some(self.peak_equity.unwrap_or(*start).max(*start));
        }
    }

    pub(super) fn value_fill(
        &mut self,
        cache: &Cache,
        fill: &OrderFilled,
        change: Decimal,
        mark: Decimal,
        opening_price: Decimal,
    ) -> Option<FillValuation> {
        let total = fill_pnl(fill, change, mark)?;
        let day = fill.ts_event.as_millis() / 1000 / SECS_PER_DAY;
        if let Some(today) = self.day_utc_index
            && day < today
        {
            if fill.reconciliation {
                return None;
            }
            // The old size already participated in each new-day mark. Only
            // settle the additional signed size against that same close.
            // A flat market starts at its accepted execution-day top (or
            // execution price). The current mark may already be today's.
            let basis = self.closing_price(day, fill.instrument_id, opening_price)?;
            let overnight = change * (mark - basis);
            // Behind a matched balance the price delta is proven by the
            // position. A callback-only fee must not lower the verified
            // basis unless the same native trade corroborates the fee.
            let closing_pnl = if fill.ts_event.as_millis() < self.account_sample_ms
                && fill.commission.is_some()
                && !fill
                    .position_id
                    .as_ref()
                    .and_then(|id| cache.position(id))
                    .or_else(|| cache.position_for_order_ref(&fill.client_order_id))
                    .is_some_and(|p| {
                        p.events.last().is_some_and(|e| {
                            e.trade_id == fill.trade_id
                                && e.last_qty == fill.last_qty
                                && e.commission == fill.commission
                        }) || Self::confirms_flip(cache, &p, fill, change)
                    }) {
                change * (basis - fill.last_px.as_decimal())
            } else {
                total - overnight
            };
            return Some(FillValuation {
                day: today,
                daily_pnl: overnight,
                closing_pnl,
                market: fill.instrument_id,
                quantity: change,
                cash: closing_pnl - change * basis,
            });
        }
        Some(FillValuation {
            day,
            daily_pnl: total,
            closing_pnl: Decimal::ZERO,
            market: fill.instrument_id,
            quantity: change,
            cash: total - change * mark,
        })
    }
}

impl VeloRiskGuard {
    /// Avoid reading the managed L2 book when there is nothing to revalue.
    pub fn has_positions(&self) -> bool {
        self.signals.has_positions.load(Ordering::Acquire)
    }

    /// Returns true once, on the transition to a new risk halt.
    pub fn on_quote(&self, quote: &QuoteTick) -> bool {
        if !self.has_positions() || quote.bid_price.raw() <= 0 || quote.ask_price < quote.bid_price
        {
            return false;
        }
        self.on_price(
            quote.instrument_id,
            (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO,
            quote.ts_event.as_u64(),
            false,
        )
    }

    pub fn on_mark(&self, id: InstrumentId, price: Decimal, ts_ns: u64) -> bool {
        self.on_price(id, price, ts_ns, true)
    }

    /// A historical execution price can revalue positions, but it is not
    /// the venue's liquidation mark.
    pub fn on_historical_price(&self, id: InstrumentId, price: Decimal, ts_ns: u64) -> bool {
        self.on_price(id, price, ts_ns, false)
    }

    fn on_price(&self, id: InstrumentId, price: Decimal, ts_ns: u64, venue_mark: bool) -> bool {
        if !self.has_positions() {
            return false;
        }
        let mut inner = self.inner.lock().unwrap();
        self.apply_price(&mut inner, id, price, ts_ns, venue_mark)
    }

    pub(super) fn apply_price(
        &self,
        inner: &mut GateInner,
        id: InstrumentId,
        price: Decimal,
        ts_ns: u64,
        venue_mark: bool,
    ) -> bool {
        let event_ms = ts_ns / 1_000_000;
        let day = event_ms / 1000 / SECS_PER_DAY;
        // A net-flat market need not have a price in the account report.
        // Its holders still use the market clock (accepts_mark below), but
        // must not consume prices before a rebuild, fill or previous UTC day.
        let view = &inner.ledger;
        let before_sample = if view.net_position_qty.contains_key(&id) {
            event_ms < view.account_sample_ms
        } else {
            event_ms < view.portfolio_sample_ms
                || view
                    .market_fill_ms
                    .get(&id)
                    .is_some_and(|&ts| event_ms < ts)
        };
        if before_sample || view.day_utc_index.is_some_and(|d| d > day) {
            return false;
        }
        if inner.recovering() {
            // A valid tick can witness midnight while prices are frozen.
            if view.accepts_mark(id, price, ts_ns) {
                inner.ledger.observe_reset_day(day);
            }
            return false;
        }
        if venue_mark {
            let clear = inner.liquidation.clear();
            inner.liquidation_mark(id, price, ts_ns);
            if clear != inner.liquidation.clear() {
                self.publish_change();
            }
        }
        let view = &inner.ledger;
        if !view.accepts_mark(id, price, ts_ns) {
            return false;
        }
        let movement = view.position_mark_px.get(&id).map(|last| price - last);
        // Backtest marks all instruments for one timestamp together, then
        // provides a single complete Portfolio valuation. Avoid interim peaks.
        let next = if self.signals.simulation_ns.load(Ordering::Relaxed) == 0 {
            movement.and_then(|delta| {
                Some(view.current_equity? + *view.net_position_qty.get(&id)? * delta)
            })
        } else {
            None
        };
        self.apply_valuation_step(inner, day, next, |inner| {
            if let Some(delta) = movement {
                self.mark_strategies(inner, id, day, delta);
            }
            let view = &mut inner.ledger;
            view.mark_market(id, price, ts_ns);
            if next.is_some() {
                view.last_valuation_ms = view.last_valuation_ms.max(event_ms);
            }
        })
    }

    pub(super) fn require_fill_verification(&self, inner: &mut GateInner) -> bool {
        inner.reconcile_blocking = true;
        inner.invalidate_openings();
        inner.close_opening_gates();
        self.publish_change();
        true
    }

    // Amend only the last observed close. A later account report can
    // supersede the cash projection without covering this earlier basis.
    fn amend_close(&self, inner: &mut GateInner, ts: u64, value: FillValuation) -> bool {
        let view = &mut inner.ledger;
        // An intervening execution requires a new matching image.
        view.reset_candidate = None;
        view.observe_reset_day(ts / 1000 / SECS_PER_DAY);
        let Some(close) = view.prior_close.as_mut() else {
            return false;
        };
        if view.day_start_equity.is_none() || ts < close.account_sample_ms {
            return false;
        }
        // Keep both legs, even one with zero marked PnL. Executions after
        // the reset image change the cash expected at the next verification.
        if let Some(cash) = &mut close.execution_cash {
            *cash += value.cash;
        }
        let deferred = if let Some(reset) = &mut close.reset {
            if ts >= reset.account_ms {
                reset.cash += value.cash;
                false
            } else if ts / 1000 / SECS_PER_DAY == close.day {
                let pending = reset.pending.entry(value.market).or_default();
                pending.quantity += value.quantity;
                pending.cash += value.cash;
                pending.pnl += value.closing_pnl;
                if pending.quantity.is_zero() {
                    reset.round_trips.push(std::mem::take(pending));
                }
                inner.awaiting_equity = true;
                true
            } else {
                if let Some(unexplained) = &mut reset.unexplained {
                    *unexplained -= value.cash;
                }
                false
            }
        } else {
            false
        };
        let pnl = value.closing_pnl;
        if pnl.is_zero() {
            return false;
        }
        close.end += pnl;
        let loss = close.start.map(|previous| previous - close.end);
        let day = close.day;
        let limit = close.max_daily_loss;
        if !deferred {
            view.adjust_start(pnl);
        }
        let halted = if let (Some(loss), Some(limit)) = (loss, limit)
            && loss >= limit
        {
            self.latch_account_loss(
                inner,
                Some(day),
                format!("Previous UTC daily loss {loss} breached max_daily_loss {limit}"),
            )
        } else {
            false
        };
        self.checkpoint_changed(inner);
        self.publish_change();
        halted
    }

    fn latch_account_loss(
        &self,
        inner: &mut GateInner,
        loss_day: Option<u64>,
        detail: String,
    ) -> bool {
        if inner.breach.is_some() {
            return false;
        }
        let err = rerr("risk_breach_halted", detail);
        inner.close_opening_gates();
        inner.invalidate_openings();
        self.audit_breach(&err, None);
        inner.ledger.account_loss_day = loss_day;
        inner.breach = Some(err);
        true
    }

    // The account can cross midnight either before or after a cached
    // execution. Amend a known close even behind a newer matched balance,
    // but carry forward only executions not yet covered by that balance.
    pub(super) fn revalue_recovery_fill(
        &self,
        inner: &mut GateInner,
        ts: u64,
        value: FillValuation,
    ) -> bool {
        let prior_halt = self.amend_close(inner, ts, value);
        if ts < inner.ledger.account_sample_ms || inner.ledger.current_equity.is_none() {
            return prior_halt;
        }
        self.apply_valuation_step(inner, value.day, None, |_| {});
        if let Some((rule, detail)) = inner.ledger.record_recovery_fill(
            &inner.config,
            ts,
            value.closing_pnl + value.daily_pnl,
        ) && self.latch_account_loss(
            inner,
            (rule == "max_daily_loss").then_some(value.day),
            detail,
        ) {
            self.checkpoint_changed(inner);
            self.publish_change();
            return true;
        }
        prior_halt
    }

    // On linear perpetuals a fill changes marked equity by the executed
    // signed quantity times (mark - fill), less the settlement-currency fee.
    // A repeated callback or a snapshot that already includes it is a no-op.
    pub(super) fn revalue_live_fill(
        &self,
        inner: &mut GateInner,
        fill: &OrderFilled,
        change: Decimal,
        value: FillValuation,
    ) -> bool {
        let ts = fill.ts_event.as_millis();
        let Some(equity) = inner.ledger.current_equity else {
            return false;
        };
        if inner.recovering() {
            return false;
        }
        let prior_halt = self.amend_close(inner, ts, value);
        let view = &mut inner.ledger;
        let market_ts = view.market_fill_ms.entry(fill.instrument_id).or_default();
        *market_ts = (*market_ts).max(ts);
        if ts < view.account_sample_ms {
            // A late reduction can be catching up with a position repair.
            // Opening or adding in the direction of the resulting position
            // contradicts the matched image. Never debit that image twice.
            let increases = view
                .net_position_qty
                .get(&fill.instrument_id)
                .is_some_and(|&net| (net > Decimal::ZERO) == (change > Decimal::ZERO));
            // Even a zero-fee opening can have its first overnight move
            // included in the newer balance before the fill callback.
            let overnight = value.day > ts / 1000 / SECS_PER_DAY;
            if fill.reconciliation || (!overnight && (!increases || value.daily_pnl.is_zero())) {
                return prior_halt;
            }
            return self.require_fill_verification(inner);
        }
        let next = equity + value.closing_pnl + value.daily_pnl;
        self.apply_valuation_step(inner, value.day, Some(next), |inner| {
            let view = &mut inner.ledger;
            view.last_fill_ms = view.last_fill_ms.max(ts);
            view.last_valuation_ms = view.last_valuation_ms.max(ts);
        }) || prior_halt
    }

    pub fn on_equity_update(&self, equity: Decimal) {
        let mut inner = self.inner.lock().unwrap();
        if !inner.ledger.pending_reset() {
            self.apply_valuation_step(&mut inner, utc_day_index(), Some(equity), |_| {});
        }
    }

    fn verify_reset(
        &self,
        inner: &mut GateInner,
        equity: Decimal,
        event_ms: u64,
        marks: Option<&HashMap<InstrumentId, Decimal>>,
    ) -> bool {
        let view = &mut inner.ledger;
        if !view.pending_reset() {
            return true;
        }
        let cash = view.cash_at(equity, marks.unwrap_or(&view.position_mark_px));
        self.verify_reset_cash(inner, cash, event_ms)
    }

    pub(super) fn verify_reset_cash(
        &self,
        inner: &mut GateInner,
        cash: Option<Decimal>,
        event_ms: u64,
    ) -> bool {
        self.check_reset_cash(inner, cash, event_ms, !inner.reconcile_blocking)
    }

    fn check_reset_cash(
        &self,
        inner: &mut GateInner,
        cash: Option<Decimal>,
        event_ms: u64,
        publish: bool,
    ) -> bool {
        let view = &mut inner.ledger;
        view.reset_candidate = None;
        // A balance predating a projected execution cannot settle the reset,
        // even if the cash amounts happen to be equal.
        if event_ms < view.last_valuation_ms {
            return false;
        }
        view.observe_reset_day(event_ms / 1000 / SECS_PER_DAY);
        if let Some(missing) = cash.and_then(|cash| view.settle_reset(cash, publish)) {
            if !publish {
                return true;
            }
            let crossed_midnight = view
                .prior_close
                .as_ref()
                .and_then(|c| c.reset.as_ref())
                .is_some_and(|b| b.observed_day > b.account_ms / 1000 / SECS_PER_DAY);
            if !missing.is_zero() {
                view.adjust_start(missing);
                self.checkpoint_changed(inner);
            }
            if crossed_midnight {
                // The verified balance can end recovery, but it cannot prove
                // a daily split. Close both gates before publishing the image.
                const REVIEW: &str = "Unverified reset cash crossed a UTC day boundary. Verify equity and explicitly resume trading.";
                if let Some(breach) = &mut inner.breach {
                    // Preserve the existing breach and its acknowledgement scope.
                    breach.message.push(' ');
                    breach.message.push_str(REVIEW);
                    self.audit_breach(breach, None);
                    inner.invalidate_openings();
                } else {
                    self.latch_account_loss(inner, None, REVIEW.to_owned());
                }
                self.checkpoint_changed(inner);
                self.publish_change();
            }
            return true;
        }
        // Keep the recovery veto until a fresh matched account confirms
        // the pending cash. Do not publish or later accept an older image.
        view.record_sample_time(event_ms);
        inner.awaiting_equity = true;
        inner.close_opening_gates();
        false
    }

    /// Called only after the live venue has published the complete image.
    /// Completion time is evidence for review, not the account event time.
    pub fn confirm_reset_publication(&self, sample_ms: u64, published_ms: u64) {
        let mut inner = self.inner.lock().unwrap();
        inner
            .ledger
            .observe_reset_day(published_ms / 1000 / SECS_PER_DAY);
        if let Some(candidate) = inner.ledger.reset_candidate.as_ref() {
            if candidate.sample_ms == sample_ms {
                self.publish_reset_candidate(&mut inner);
            } else {
                // A receipt for a different read cannot certify this candidate,
                // even if a later call releases an unrelated recovery gate.
                inner.ledger.reset_candidate = None;
            }
        }
    }

    // Synchronous callers use the end of the reconciliation as their receipt.
    // Never read a venue snapshot under the risk lock (publication takes
    // those locks in the opposite order).
    pub(super) fn finish_reset_before_open<'a>(
        &'a self,
        mut inner: std::sync::MutexGuard<'a, GateInner>,
    ) -> Option<std::sync::MutexGuard<'a, GateInner>> {
        if let Some(source) = inner.account_snapshot.clone() {
            let epoch = inner.signals.recovery_epoch.load(Ordering::Acquire);
            drop(inner);
            let current = (source.read)().is_some();
            inner = self.inner.lock().unwrap();
            if inner.signals.recovery_epoch.load(Ordering::Acquire) != epoch {
                return None;
            }
            if !current {
                inner.ledger.reset_candidate = None;
            }
        }
        self.publish_reset_candidate(&mut inner);
        Some(inner)
    }

    fn publish_reset_candidate(&self, inner: &mut GateInner) {
        let Some(candidate) = inner.ledger.reset_candidate.take() else {
            return;
        };
        if candidate.epoch != inner.signals.recovery_epoch.load(Ordering::Acquire) {
            return;
        }
        let view = &inner.ledger;
        let cash = view.cash_at(candidate.equity, &view.position_mark_px);
        if self.check_reset_cash(inner, cash, candidate.sample_ms, true) {
            self.replace_equity_sample(inner, candidate.equity, candidate.sample_ms);
        }
    }

    /// The adapter has verified these quantities against Cache. A later
    /// quote must not discard account-only changes such as funding debits.
    /// Carry the report forward to each newer mark without replaying fills.
    pub fn on_account_valuation(
        &self,
        equity: Decimal,
        event_ns: u64,
        marks: &HashMap<InstrumentId, Decimal>,
    ) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let event_ms = event_ns / 1_000_000;
        let day = event_ms / 1000 / SECS_PER_DAY;
        let view = &inner.ledger;
        if inner.reconcile_blocking
            || inner.shutting_down
            || (inner.awaiting_equity && !view.pending_reset())
            || event_ms < view.account_sample_ms.max(view.last_fill_ms)
            || view.day_utc_index.is_some_and(|d| d > day)
        {
            return false;
        }
        let mut adjusted = equity;
        for (id, qty) in &view.net_position_qty {
            let Some(&basis) = marks.get(id).filter(|&&p| p > Decimal::ZERO) else {
                return false;
            };
            if view
                .last_valuation_price_ns(id)
                .is_some_and(|t| t > event_ns)
            {
                let Some(&latest) = view.position_mark_px.get(id) else {
                    return false;
                };
                adjusted += *qty * (latest - basis);
            }
        }
        // Collateral can change without advancing the venue's position stamp.
        // On a tied stamp behind a newer valuation, apply debits but never
        // restore headroom from a possible replay of the earlier balance.
        if event_ms == view.account_sample_ms
            && event_ms < view.last_valuation_ms
            && view
                .current_equity
                .is_some_and(|current| adjusted >= current)
        {
            return false;
        }
        if !self.verify_reset(&mut inner, equity, event_ms, Some(marks)) {
            return false;
        }
        self.apply_valuation_step(&mut inner, day, Some(adjusted), |inner| {
            // Exclude stale marks for net-flat strategy pairs as well. An
            // older price must never settle PnL without moving its basis.
            self.mark_strategy_snapshot(inner, day, marks, None, Some(event_ns));
            let view = &mut inner.ledger;
            for (&id, &price) in marks {
                if view.accepts_mark(id, price, event_ns) {
                    view.mark_market(id, price, event_ns);
                }
            }
            view.record_sample_time(event_ms);
        });
        true
    }

    /// For a portfolio already marked by the caller (simulation). A live
    /// private report must use on_account_valuation.
    pub fn on_equity_at(&self, equity: Decimal, event_ms: u64) {
        let mut inner = self.inner.lock().unwrap();
        if (inner.reconcile_blocking && inner.ledger.pending_reset())
            || event_ms < inner.ledger.last_valuation_ms
            || event_ms < inner.ledger.account_sample_ms
        {
            return;
        }
        self.replace_equity_sample(&mut inner, equity, event_ms);
    }

    pub(super) fn replace_equity_sample(
        &self,
        inner: &mut GateInner,
        equity: Decimal,
        event_ms: u64,
    ) {
        if inner.reconcile_blocking && inner.ledger.pending_reset() {
            // A full rebuild validated the cash before replacing positions.
            // Keep the ordering fence but do not publish or consume it yet.
            inner.ledger.record_sample_time(event_ms);
            inner.ledger.reset_candidate = Some(projection::ResetCandidate {
                equity,
                sample_ms: event_ms,
                epoch: inner.signals.recovery_epoch.load(Ordering::Acquire),
            });
            return;
        }
        if !self.verify_reset(inner, equity, event_ms, None) {
            return;
        }
        self.apply_valuation_step(
            inner,
            event_ms / 1000 / SECS_PER_DAY,
            Some(equity),
            |inner| {
                inner.ledger.portfolio_sample_ms = event_ms;
                inner.ledger.record_sample_time(event_ms);
            },
        );
    }

    // All paths run under the projection lock. A strategy-only step (e.g.
    // a cached fill or recovery before rebuilding positions) can arrive
    // before the authoritative account sample for the very same instant.
    pub(super) fn apply_valuation_step(
        &self,
        inner: &mut GateInner,
        day: u64,
        equity: Option<Decimal>,
        update: impl FnOnce(&mut GateInner),
    ) -> bool {
        if inner
            .ledger
            .day_utc_index
            .is_some_and(|d| d > day || (day > d && inner.ledger.pending_reset()))
        {
            return false;
        }
        let new_day = inner.advance_utc_day(day, equity);
        update(inner);
        let Some(equity) = equity else {
            if new_day {
                self.checkpoint_changed(inner);
                self.publish_change();
            }
            return false;
        };
        let view = &mut inner.ledger;
        view.current_equity = Some(equity);
        self.publish_change();
        // A complete sample replaces pending cash, including its fees.
        let peak = view
            .recovery_equity
            .take()
            .map_or(equity, |p| p.peak.max(equity));
        let new_peak = view.peak_equity.is_none_or(|prev| peak > prev);
        if new_peak {
            view.peak_equity = Some(peak);
        }
        if new_day || new_peak {
            self.checkpoint_changed(inner);
        }
        let halted = inner.breach.is_none() && self.maybe_drawdown_halt(inner).is_err();
        if inner.awaiting_equity {
            inner.awaiting_equity = false;
            inner.sync_gates();
        }
        halted
    }
}

impl GateInner {
    fn advance_utc_day(&mut self, day: u64, sample: Option<Decimal>) -> bool {
        let view = &self.ledger;
        if view.day_utc_index == Some(day) && (view.day_start_equity.is_some() || sample.is_none())
        {
            return false;
        }
        // A restart has no current equity. Never substitute the previous
        // day's opening balance or peak for a missing closing observation.
        let start = view
            .recovery_equity
            .map(|p| p.latest)
            .or(view.current_equity)
            .or(sample);
        self.ledger.remember_close_before(day);
        if let Some(close) = &mut self.ledger.prior_close
            && Some(close.day) == self.ledger.day_utc_index
            && close.day < day
        {
            close.max_daily_loss = self.config.max_daily_loss;
        }
        self.roll_strategy_day(day);
        if start.is_none() && self.awaiting_equity {
            // Keep restored watermarks intact until a fresh account arrives.
            return false;
        }
        self.ledger.day_utc_index = Some(day);
        self.ledger.day_start_equity = start;
        true
    }
}
