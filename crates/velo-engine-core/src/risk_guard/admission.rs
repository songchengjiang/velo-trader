//! Admission, reservation and dispatch of new orders and cancellations.
use super::policy::{
    check_batch_cross, check_market_exposure, check_opening_price_and_spread,
    check_single_notional, check_stp_decimal, check_strategy_limits,
};
use super::*;

impl VeloRiskGuard {
    pub fn admit(&self, proposed: &[ProposedRiskOrder]) -> Result<(), CommandError> {
        self.admit_with_price_guard(proposed, &[], None, proposed.len().max(1))
    }
    /// Check all legs and reserve them atomically against the current exposure.
    pub fn admit_with_price_guard(
        &self,
        proposed: &[ProposedRiskOrder],
        price_checks: &[OpeningPriceCheck],
        book: Option<&OrderBookFreshness>,
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let first_sid = proposed.first().and_then(|p| p.strategy_id);
        let res = self.admit_inner(proposed, price_checks, book, leg_count);
        if let Err(ref err) = res
            && err.code != "risk_breach_halted"
        {
            self.audit_breach(err, first_sid);
        }
        res
    }
    fn admit_inner(
        &self,
        proposed: &[ProposedRiskOrder],
        price_checks: &[OpeningPriceCheck],
        book: Option<&OrderBookFreshness>,
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        if proposed.iter().any(|p| !p.reduce_only) {
            if inner.paused() {
                if let Some(error) = &inner.persistence_error {
                    return Err(error.clone());
                }
                if let Some(breach) = &inner.breach {
                    return Err(breach.clone());
                }
                return Err(rerr(
                    "trading_halted",
                    "Trading is halted; only reduce_only orders and cancellations are permitted",
                ));
            }
            if inner.recovering() {
                return Err(rerr(
                    "recovery_in_progress",
                    "Account reconciliation is in progress; opening orders are temporarily blocked",
                ));
            }
            self.expire_liquidation_marks(&mut inner);
            inner.liquidation.check()?;
            for o in proposed.iter().filter(|p| !p.reduce_only) {
                if let Some(sid) = o.strategy_id
                    && inner.ledger.unattributed.contains(&o.instrument_id)
                    && inner
                        .config
                        .per_strategy
                        .get(sid.as_str())
                        .is_some_and(|s| {
                            s.max_market_exposure.is_some() || s.max_daily_loss.is_some()
                        })
                {
                    return Err(rerr(
                        "strategy_position_unattributed",
                        "Unattributed venue position prevents verifying the strategy limit",
                    ));
                }
                if let Some(sid) = o.strategy_id
                    && inner.strategy_paused(sid.as_str())
                {
                    return Err(rerr(
                        "strategy_halted",
                        format!("Strategy {sid} is halted by risk policy"),
                    ));
                }
            }
            self.maybe_drawdown_halt(&mut inner)?;
            if let Some(f) = book {
                check_opening_price_and_spread(
                    &inner.config,
                    inner.price_freshness_budget,
                    price_checks,
                    f,
                )?;
                if !price_checks.is_empty()
                    && let Some(q) = f.quote
                {
                    inner
                        .ledger
                        .mark_for_admission(q, proposed.iter().filter_map(|o| o.strategy_id));
                }
            }
        }
        let mut prices = HashMap::new();
        for (idx, order) in proposed.iter().enumerate() {
            if order.reduce_only && !order.is_resting_limit {
                continue;
            }
            let stp_px = if !order.is_resting_limit {
                price_checks
                    .get(idx)
                    .map(|c| c.worst_exec_price)
                    .filter(|p| *p > Decimal::ZERO)
                    .unwrap_or_else(|| order.price.as_decimal())
            } else {
                order.price.as_decimal()
            };
            if stp_px <= Decimal::ZERO {
                continue;
            }
            check_stp_decimal(&inner.ledger, order.instrument_id, order.side, stp_px)?;
            if proposed.len() > 1 {
                check_batch_cross(&mut prices, order.instrument_id, order.side, stp_px)?;
            }
        }
        let opening_count = proposed.iter().filter(|o| !o.reduce_only).count();
        if opening_count > 0
            && let Some(max_open) = inner.config.max_open_orders
            && inner.ledger.reserve.open_orders_count + opening_count > max_open
        {
            return Err(rerr(
                "risk_limit_exceeded",
                format!(
                    "Open orders ({} + {opening_count}) exceed max_open_orders ({max_open})",
                    inner.ledger.reserve.open_orders_count
                ),
            ));
        }
        let mut added_account_notional = Decimal::ZERO;
        if proposed.len() == 1 {
            let o = &proposed[0];
            if !o.reduce_only {
                let ntl = effective_notional(o);
                check_single_notional(&inner.config, o, ntl)?;
                added_account_notional = ntl;
                check_market_exposure(&inner.config, &inner.ledger, o.instrument_id, ntl)?;
                if let Some(sid) = o.strategy_id {
                    check_strategy_limits(&inner.config, &inner.ledger, sid, 1, Some(ntl))?;
                }
            }
        } else {
            let (mut per_market, mut per_strat) = (
                HashMap::<InstrumentId, Decimal>::new(),
                HashMap::<StrategyId, (usize, Decimal)>::new(),
            );
            for o in proposed.iter().filter(|o| !o.reduce_only) {
                let ntl = effective_notional(o);
                check_single_notional(&inner.config, o, ntl)?;
                *per_market.entry(o.instrument_id).or_insert(Decimal::ZERO) += ntl;
                added_account_notional += ntl;
                if let Some(sid) = o.strategy_id {
                    let e = per_strat.entry(sid).or_insert((0, Decimal::ZERO));
                    e.0 += 1;
                    e.1 += ntl;
                }
            }
            for (inst, add) in per_market {
                check_market_exposure(&inner.config, &inner.ledger, inst, add)?;
            }
            for (sid, (cnt, ntl)) in per_strat {
                check_strategy_limits(&inner.config, &inner.ledger, sid, cnt, Some(ntl))?;
            }
        }
        if added_account_notional > Decimal::ZERO
            && let Some(limit) = inner.config.max_account_exposure
        {
            let p = inner.ledger.account_exposure() + added_account_notional;
            if p > limit {
                return Err(rerr(
                    "risk_limit_exceeded",
                    format!("Account exposure {p} exceeds limit {limit}"),
                ));
            }
        }
        let mut ids = HashSet::new();
        for order in proposed {
            if inner
                .ledger
                .reserve
                .open_order_notional
                .contains_key(&order.client_order_id)
                || (proposed.len() > 1 && !ids.insert(order.client_order_id))
            {
                return Err(rerr(
                    "duplicate_order",
                    "Client order ID already has an active reservation",
                ));
            }
        }
        let now = self.signals.simulated_time();
        if opening_count > 0 && !inner.rates.try_submit(leg_count, now) {
            return Err(rerr("order_denied", "Order submit rate limit exceeded"));
        }
        if !proposed.is_empty() {
            self.publish_change();
        }
        for o in proposed {
            if let Some(sid) = o.strategy_id
                && inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .is_some_and(|s| s.max_consecutive_rejections.is_some())
            {
                inner.pending_decisions.insert(o.client_order_id, sid);
            }
            let notional = effective_notional(o);
            let qty = o.quantity.abs();
            inner.ledger.reserve.insert_open_order(
                o.client_order_id,
                OpenOrderEntry {
                    instrument_id: o.instrument_id,
                    strategy_id: o.strategy_id,
                    side: o.side,
                    price: o.price,
                    remaining_qty: o.quantity,
                    notional,
                    unit_budget: (!o.reduce_only
                        && !o.is_resting_limit
                        && !qty.is_zero()
                        && notional > qty * o.price.as_decimal())
                    .then(|| notional / qty),
                    native_market: None,
                    reduce_only: o.reduce_only,
                    is_resting_limit: o.is_resting_limit,
                },
            );
        }
        Ok(())
    }

    /// Competing account orders, including native plans and dispatches
    /// without a cache entry yet. The caller joins cache and venue by CID.
    pub fn close_reservations(&self, id: InstrumentId, exit: OrderSide) -> Vec<OpenOrderSnapshot> {
        let inner = self.inner.lock().unwrap();
        inner
            .ledger
            .reserve
            .open_order_notional
            .iter()
            .filter(|(_, e)| e.instrument_id == id && e.side == exit)
            .map(|(&cid, e)| OpenOrderSnapshot {
                client_order_id: cid,
                instrument_id: id,
                strategy_id: e.strategy_id,
                side: exit,
                price: e.price,
                remaining_qty: inner
                    .amendments
                    .get(&cid)
                    .map_or(e.remaining_qty, AmendChain::max_remaining),
                reduce_only: e.reduce_only,
                is_resting_limit: e.is_resting_limit,
            })
            .collect()
    }

    /// Whether the host needs to maintain marked exposure for configured limits.
    #[must_use]
    pub fn has_exposure_limits(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        let cfg = &inner.config;
        cfg.max_account_exposure.is_some()
            || cfg.max_market_exposure.is_some()
            || cfg.min_liquidation_buffer_bps.is_some()
            || cfg
                .per_strategy
                .values()
                .any(|limit| limit.max_market_exposure.is_some() || limit.max_daily_loss.is_some())
    }

    pub(crate) fn dispatch_epoch(&self) -> u64 {
        self.inner.lock().unwrap().dispatch_epoch
    }

    /// Resume permits new orders, never an unsent opening from before the halt.
    /// Recheck at simulated send time without charging the rate limiter twice.
    pub(crate) fn can_dispatch(&self, cid: &ClientOrderId, epoch: u64) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .ledger
            .reserve
            .open_order_notional
            .get(cid)
            .is_some_and(|order| {
                order.reduce_only
                    || (inner.halt_epoch <= epoch
                        && !inner.paused()
                        && !inner.recovering()
                        && inner.liquidation.clear()
                        && !order.strategy_id.is_some_and(|id| {
                            inner.strategy_paused(id.as_str())
                                || inner
                                    .strategy_resume_epoch
                                    .get(&id)
                                    .is_some_and(|e| *e > epoch)
                        }))
            })
    }

    pub fn admit_cancel(&self, count: usize) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let now = self.signals.simulated_time();
        if !inner.rates.try_cancel(count, now) {
            let err = rerr("cancel_rate_limited", "Cancel rate limit exceeded");
            drop(inner);
            self.audit_breach(&err, None);
            return Err(err);
        }
        Ok(())
    }
}
