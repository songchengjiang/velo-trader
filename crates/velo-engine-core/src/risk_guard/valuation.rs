//! Session equity for linear, USDC-settled positions. An account sample
//! replaces the estimate. Price moves and confirmed fills update it between
//! samples, using position quantities projected from Cache.
use super::*;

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
        let event_ms = ts_ns / 1_000_000;
        if inner.recovering() || event_ms < inner.ledger.account_sample_ms {
            return false;
        }
        if venue_mark {
            let clear = inner.liquidation.clear();
            inner.liquidation_mark(id, price, ts_ns);
            if clear != inner.liquidation.clear() {
                self.publish_change();
            }
        }
        let view = &mut inner.ledger;
        let prev = view.position_mark_px.get(&id).copied();
        if !view.mark_market(id, price, ts_ns) {
            return false;
        }
        let day = event_ms / 1000 / SECS_PER_DAY;
        if let Some(last) = prev {
            self.mark_strategies(&mut inner, id, day, price - last);
        }
        // Backtest marks all instruments for one timestamp together, then
        // provides a single complete Portfolio valuation. Avoid interim peaks.
        if self.signals.simulation_ns.load(Ordering::Relaxed) != 0 {
            return false;
        }
        let view = &mut inner.ledger;
        let (Some(last), Some(equity), Some(qty)) =
            (prev, view.current_equity, view.net_position_qty.get(&id))
        else {
            return false;
        };
        let equity = equity + *qty * (price - last);
        view.last_valuation_ms = view.last_valuation_ms.max(event_ms);
        self.record_equity(&mut inner, equity, day)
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
        let Some(equity) = inner.ledger.current_equity else {
            return false;
        };
        // A matched account image had the previous quantity. A non-zero,
        // exact cache delta proves this fill was not included in that image,
        // even if the venue timestamp has the very same millisecond.
        if inner.reconcile_blocking
            || ts < inner.ledger.account_sample_ms
            || change.is_zero()
            || change.abs() != fill.last_qty.as_decimal()
            || (change > Decimal::ZERO) != (fill.order_side == OrderSide::Buy)
        {
            return false;
        }
        let fee = fill
            .commission
            .filter(|f| f.currency == nautilus_model::types::Currency::USDC())
            .map_or(Decimal::ZERO, |f| f.as_decimal());
        inner.ledger.last_fill_ms = inner.ledger.last_fill_ms.max(ts);
        inner.ledger.last_valuation_ms = inner.ledger.last_valuation_ms.max(ts);
        let next = equity + change * (mark - fill.last_px.as_decimal()) - fee;
        self.record_equity(inner, next, ts / 1000 / SECS_PER_DAY)
    }

    pub fn on_equity_update(&self, equity: Decimal) {
        self.record_equity(&mut self.inner.lock().unwrap(), equity, utc_day_index());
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
        let mut effective = std::borrow::Cow::Borrowed(marks);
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
                effective.to_mut().insert(*id, latest);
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
        self.value_strategy_snapshot(&mut inner, day, &effective, None);
        for (&id, &price) in marks {
            inner.ledger.mark_market(id, price, event_ns);
        }
        self.replace_equity_sample(&mut inner, adjusted, event_ms);
        true
    }

    /// For a portfolio already marked by the caller (simulation). A live
    /// private report must use on_account_valuation.
    pub fn on_equity_at(&self, equity: Decimal, event_ms: u64) {
        let mut inner = self.inner.lock().unwrap();
        let day = event_ms / 1000 / SECS_PER_DAY;
        if event_ms < inner.ledger.last_valuation_ms
            || event_ms < inner.ledger.account_sample_ms
            || inner.ledger.day_utc_index.is_some_and(|d| d > day)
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
        inner.ledger.account_sample_ms = event_ms;
        inner.ledger.last_valuation_ms = inner.ledger.last_valuation_ms.max(event_ms);
        self.record_equity(inner, equity, event_ms / 1000 / SECS_PER_DAY);
    }

    fn record_equity(&self, inner: &mut GateInner, equity: Decimal, today: u64) -> bool {
        let view = &mut inner.ledger;
        if view.day_utc_index.is_some_and(|day| day > today) {
            return false;
        }
        let new_day = view.day_utc_index != Some(today) || view.day_start_equity.is_none();
        if new_day {
            (view.day_utc_index, view.day_start_equity) = (Some(today), Some(equity));
        }
        view.current_equity = Some(equity);
        self.publish_change();
        let new_peak = view.peak_equity.is_none_or(|prev| equity > prev);
        if new_peak {
            view.peak_equity = Some(equity);
        }
        if new_day {
            inner.roll_strategy_day(today);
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
