//! Session equity for linear, USDC-settled positions. An account sample
//! replaces the estimate. Price moves and confirmed fills update it between
//! samples, using position quantities projected from Cache.
use super::*;

// A nonzero, exact Cache delta proves the fill was not in the previous
// projection, even at the same millisecond as a matched account image.
pub(super) fn fill_pnl(fill: &OrderFilled, change: Decimal, mark: Decimal) -> Option<Decimal> {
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
        let before_sample = event_ms < view.account_sample_ms
            && (view.net_position_qty.contains_key(&id)
                || event_ms < view.portfolio_sample_ms.max(view.last_fill_ms));
        if inner.recovering() || before_sample || view.day_utc_index.is_some_and(|d| d > day) {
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

    // On linear perpetuals a fill changes marked equity by the executed
    // signed quantity times (mark - fill), less the settlement-currency fee.
    // A repeated callback or a snapshot that already includes it is a no-op.
    pub(super) fn revalue_live_fill(
        &self,
        inner: &mut GateInner,
        fill: &OrderFilled,
        change: Decimal,
        mark: Decimal,
    ) -> bool {
        let ts = fill.ts_event.as_millis();
        let day = ts / 1000 / SECS_PER_DAY;
        let Some(equity) = inner.ledger.current_equity else {
            return false;
        };
        if inner.recovering() || inner.ledger.day_utc_index.is_some_and(|d| d > day) {
            return false;
        }
        let Some(delta) = fill_pnl(fill, change, mark) else {
            return false;
        };
        if ts < inner.ledger.account_sample_ms {
            // A late reduction can be catching up with a position repair.
            // A new opening from flat contradicts the matched flat image.
            // Verify any P&L on that opening instead of charging it twice.
            if fill.reconciliation
                || delta.is_zero()
                || inner.ledger.net_position_qty.get(&fill.instrument_id) != Some(&change)
            {
                return false;
            }
            inner.reconcile_blocking = true;
            inner.invalidate_openings();
            inner.close_opening_gates();
            self.publish_change();
            return true;
        }
        self.apply_valuation_step(inner, day, Some(equity + delta), |inner| {
            inner.ledger.last_fill_ms = inner.ledger.last_fill_ms.max(ts);
            inner.ledger.last_valuation_ms = inner.ledger.last_valuation_ms.max(ts);
        })
    }

    pub fn on_equity_update(&self, equity: Decimal) {
        self.apply_valuation_step(
            &mut self.inner.lock().unwrap(),
            utc_day_index(),
            Some(equity),
            |_| {},
        );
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
        if inner.recovering()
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
        if event_ms < inner.ledger.last_valuation_ms || event_ms < inner.ledger.account_sample_ms {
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
        if inner.ledger.day_utc_index.is_some_and(|d| d > day) {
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
        let new_peak = view.peak_equity.is_none_or(|prev| equity > prev);
        if new_peak {
            view.peak_equity = Some(equity);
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
        let start = view.current_equity.or(sample);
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
