//! Confirmed and pending versions of an order share one conservative reservation.
//! Only an acknowledgement, fill or withdrawal can release the excess.
use super::policy::{
    check_batch_cross, check_market_exposure, check_opening_price_and_spread, check_stp_decimal,
};
use super::*;
use nautilus_core::UUID4;

struct AmendVersion {
    command: Option<UUID4>,
    price: Price,
    leaves: Decimal,
}

pub(super) struct AmendChain {
    pub(super) confirmed: OpenOrderEntry,
    possible: Vec<AmendVersion>,
}

impl OpenOrderEntry {
    fn notional_at(&self, price: Price, leaves: Decimal) -> Decimal {
        let unit = self
            .unit_budget
            .filter(|_| price == self.price)
            .unwrap_or_else(|| price.as_decimal());
        leaves * unit
    }

    fn resize(&mut self, price: Price, leaves: Decimal) {
        if self.price != price {
            self.unit_budget = None;
        }
        self.price = price;
        self.remaining_qty = leaves.max(Decimal::ZERO);
        self.notional = self.notional_at(price, self.remaining_qty);
    }
}

impl AmendChain {
    // All in-flight commands specify totals. A confirmed fill consumes
    // the same quantity in every outcome, regardless of ACK ordering.
    pub(super) fn consume_fill(&mut self, qty: Decimal) {
        for version in &mut self.possible {
            version.leaves = (version.leaves - qty).max(Decimal::ZERO);
        }
        let ex = &mut self.confirmed;
        ex.resize(ex.price, ex.remaining_qty - qty);
    }

    pub(super) fn max_remaining(&self) -> Decimal {
        self.possible
            .iter()
            .fold(self.confirmed.remaining_qty, |qty, v| qty.max(v.leaves))
    }

    fn reserved(&self) -> OpenOrderEntry {
        let mut risk = self.confirmed.clone();
        for v in &self.possible {
            risk.notional = risk
                .notional
                .max(self.confirmed.notional_at(v.price, v.leaves));
            risk.price = if risk.side == OrderSide::Buy {
                risk.price.max(v.price)
            } else {
                risk.price.min(v.price)
            };
        }
        risk
    }
}

impl GateInner {
    fn publish_amend(&mut self, cid: &ClientOrderId) {
        let chain = &self.amendments[cid];
        let reserve = chain.reserved();
        if chain.possible.is_empty() {
            self.amendments.remove(cid);
        }
        self.ledger.reserve.insert_open_order(*cid, reserve);
    }

    pub(super) fn restore_open_order(&mut self, order: &OpenOrderSnapshot) {
        self.restore_entry(order.client_order_id, order.entry());
    }

    pub(super) fn restore_entry(&mut self, cid: ClientOrderId, mut entry: OpenOrderEntry) {
        if let Some(chain) = self.amendments.get_mut(&cid) {
            // An in-flight change already has an established local owner.
            entry.strategy_id = chain.confirmed.strategy_id;
            chain.confirmed = entry;
            self.publish_amend(&cid);
        } else {
            self.ledger.reserve.insert_open_order(cid, entry);
        }
    }
}

impl VeloRiskGuard {
    pub fn admit_amend(
        &self,
        cid: &ClientOrderId,
        new_px: Option<Price>,
        new_qty: Option<Decimal>,
        book: Option<&OrderBookFreshness>,
    ) -> Result<(), CommandError> {
        self.admit_batch_amend(&[(*cid, new_px, new_qty)], book)
    }
    pub fn admit_batch_amend(
        &self,
        legs: &[(ClientOrderId, Option<Price>, Option<Decimal>)],
        book: Option<&OrderBookFreshness>,
    ) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let mut seen = HashSet::with_capacity(legs.len());
        for &(cid, ..) in legs {
            if !seen.insert(cid) {
                return Err(rerr("invalid_argument", "Duplicate order in BatchModify"));
            }
            if !inner.ledger.reserve.open_order_notional.contains_key(&cid) {
                return Err(rerr(
                    "order_not_found",
                    format!("Missing reservation for {cid}"),
                ));
            }
        }
        let active: Vec<_> = legs
            .iter()
            .map(|&(cid, new_px, new_qty)| {
                let ex = &inner.ledger.reserve.open_order_notional[&cid];
                // The reservation can contain a more aggressive in-flight price. Only the
                // confirmed version is a valid source for omitted adapter fields.
                let confirmed = inner.amendments.get(&cid).map_or(ex, |c| &c.confirmed);
                let px = new_px.unwrap_or(confirmed.price);
                let qty = new_qty.unwrap_or(confirmed.remaining_qty);
                (cid, ex.clone(), px, qty, confirmed.notional_at(px, qty))
            })
            .collect();
        if active.is_empty() {
            return Ok(());
        }
        if active.iter().any(|(_, ex, ..)| !ex.reduce_only) {
            self.expire_liquidation_marks(&mut inner);
            if inner.recovering() {
                return Err(rerr(
                    "recovery_in_progress",
                    "Account reconciliation is in progress; amends are temporarily blocked",
                ));
            }
            self.maybe_drawdown_halt(&mut inner)?;
        }
        let (mut mkt_d, mut strat_d, mut acct_d, mut checks) = (
            HashMap::new(),
            HashMap::new(),
            Decimal::ZERO,
            Vec::with_capacity(active.len()),
        );
        for (_, ex, px, qty, ntl) in &active {
            if *qty <= Decimal::ZERO || px.raw() <= 0 {
                return Err(rerr(
                    "invalid_argument",
                    "Amend requires positive quantity and price",
                ));
            }
            // Exit orders still need a version and a resting price for STP.
            if ex.reduce_only {
                continue;
            }
            // An unconfirmed shrink cannot finance a different order.
            let d = (*ntl - ex.notional).max(Decimal::ZERO);
            if d > Decimal::ZERO || *qty > ex.remaining_qty {
                inner.liquidation.check()?;
            }
            if ex.strategy_id.is_some_and(|sid| {
                inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .is_some_and(|s| s.max_market_exposure.is_some() || s.max_daily_loss.is_some())
            }) && inner.ledger.unattributed.contains(&ex.instrument_id)
                && d > Decimal::ZERO
            {
                return Err(rerr(
                    "strategy_position_unattributed",
                    "Unverified strategy exposure",
                ));
            }
            if inner.paused() && d > Decimal::ZERO {
                return Err(rerr(
                    "trading_halted",
                    "Trading is halted; notional-increasing amends are blocked",
                ));
            }
            if let Some(sid) = ex.strategy_id
                && inner.strategy_paused(sid.as_str())
                && d > Decimal::ZERO
            {
                return Err(rerr(
                    "strategy_halted",
                    format!("Strategy {sid} is halted by risk policy"),
                ));
            }
            if let Some(l) = inner.config.max_order_notional
                && *ntl > l
            {
                return Err(rerr(
                    "risk_limit_exceeded",
                    format!("Amended order notional {ntl} exceeds limit {l}"),
                ));
            }
            if let Some(sid) = ex.strategy_id
                && let Some(l) = inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .and_then(|s| s.max_order_notional)
                && *ntl > l
            {
                return Err(rerr(
                    "risk_limit_exceeded",
                    format!("Strategy {sid} amended order notional {ntl} exceeds limit {l}"),
                ));
            }
            *mkt_d.entry(ex.instrument_id).or_insert(Decimal::ZERO) += d;
            if let Some(sid) = ex.strategy_id {
                *strat_d.entry(sid).or_insert(Decimal::ZERO) += d;
            }
            acct_d += d;
            checks.push(OpeningPriceCheck {
                instrument_id: ex.instrument_id,
                side: ex.side,
                quantity: *qty,
                worst_exec_price: px.as_decimal(),
                reduce_only: false,
            });
        }
        if let Some(f) = book {
            check_opening_price_and_spread(
                &inner.config,
                inner.price_freshness_budget,
                &checks,
                f,
            )?;
            if !checks.is_empty()
                && let Some(q) = f.quote
            {
                inner
                    .ledger
                    .mark_for_admission(q, active.iter().filter_map(|(_, e, ..)| e.strategy_id));
            }
        }
        for (inst, d) in mkt_d {
            if d > Decimal::ZERO {
                check_market_exposure(&inner.config, &inner.ledger, inst, d)?;
            }
        }
        for (sid, d) in strat_d {
            if d > Decimal::ZERO
                && let Some(l) = inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .and_then(|s| s.max_market_exposure)
            {
                let p = inner.ledger.strategy_exposure(sid) + d;
                if p > l {
                    return Err(rerr(
                        "risk_limit_exceeded",
                        format!("Strategy {sid} amended exposure {p} exceeds limit {l}"),
                    ));
                }
            }
        }
        if acct_d > Decimal::ZERO
            && let Some(l) = inner.config.max_account_exposure
            && inner.ledger.account_exposure() + acct_d > l
        {
            return Err(rerr(
                "risk_limit_exceeded",
                format!(
                    "Amended account exposure {} exceeds limit {l}",
                    inner.ledger.account_exposure() + acct_d
                ),
            ));
        }
        // Legs settle independently. Check each target against both the
        // existing opposite side (including pending prices) and all targets.
        // The order's own reservation is on the same side and cannot conflict.
        let mut prices = HashMap::new();
        for (_, ex, px, ..) in &active {
            // A dormant conditional exit has no resting price yet, just as
            // at submission. Once promoted it participates in both checks.
            if ex.reduce_only && !ex.is_resting_limit {
                continue;
            }
            check_stp_decimal(&inner.ledger, ex.instrument_id, ex.side, px.as_decimal())?;
            check_batch_cross(&mut prices, ex.instrument_id, ex.side, px.as_decimal())?;
        }
        let now = self.signals.simulated_time();
        if !checks.is_empty() && !inner.rates.try_submit(checks.len(), now) {
            return Err(rerr("order_denied", "Order submit rate limit exceeded"));
        }
        if !active.is_empty() {
            self.publish_change();
        }
        for (cid, ex, price, leaves, _) in active {
            let chain = inner.amendments.entry(cid).or_insert_with(|| AmendChain {
                confirmed: ex,
                possible: Vec::new(),
            });
            chain.possible.push(AmendVersion {
                command: None,
                price,
                leaves,
            });
            let reserve = chain.reserved();
            inner.ledger.reserve.insert_open_order(cid, reserve);
        }
        Ok(())
    }

    pub fn bind_amend(&self, cid: &ClientOrderId, command: UUID4) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(chain) = inner.amendments.get_mut(cid)
            && !chain.possible.iter().any(|v| v.command == Some(command))
            && let Some(v) = chain.possible.iter_mut().find(|v| v.command.is_none())
        {
            v.command = Some(command);
        }
    }

    pub fn reject_amend(&self, cid: &ClientOrderId, command: Option<UUID4>) {
        let mut inner = self.inner.lock().unwrap();
        let Some(chain) = inner.amendments.get_mut(cid) else {
            return;
        };
        let pos = match command {
            Some(id) => chain.possible.iter().position(|v| v.command == Some(id)),
            None if chain.possible.len() == 1 => Some(0),
            None => None,
        };
        if let Some(pos) = pos {
            chain.possible.remove(pos);
            inner.publish_amend(cid);
            self.publish_change();
        }
    }

    /// A synchronous live send failure rolls back the newest unbound plan.
    pub fn withdraw_amend(&self, cid: &ClientOrderId) {
        self.withdraw_unbound(cid, false);
    }

    /// Simulated amendments on the same order leave their queue in FIFO order.
    pub(crate) fn withdraw_queued_amend(&self, cid: &ClientOrderId) {
        self.withdraw_unbound(cid, true);
    }

    fn withdraw_unbound(&self, cid: &ClientOrderId, oldest: bool) {
        let mut inner = self.inner.lock().unwrap();
        let Some(chain) = inner.amendments.get_mut(cid) else {
            return;
        };
        let mut pending = chain
            .possible
            .iter()
            .enumerate()
            .filter(|(_, v)| v.command.is_none());
        if let Some((pos, _)) = if oldest {
            pending.next()
        } else {
            pending.next_back()
        } {
            chain.possible.remove(pos);
            inner.publish_amend(cid);
            self.publish_change();
        }
    }

    pub(super) fn apply_remaining(
        inner: &mut GateInner,
        cid: &ClientOrderId,
        fill_qty: Decimal,
        closed: bool,
    ) {
        if closed {
            inner.amendments.remove(cid);
            inner.ledger.reserve.remove_open_order(cid);
        } else if let Some(chain) = inner.amendments.get_mut(cid) {
            chain.consume_fill(fill_qty.abs());
            inner.publish_amend(cid);
        } else if let Some(mut e) = inner.ledger.reserve.remove_open_order(cid) {
            e.resize(e.price, e.remaining_qty - fill_qty.abs());
            if e.remaining_qty > Decimal::ZERO {
                inner.ledger.reserve.insert_open_order(*cid, e);
            }
        }
    }

    pub fn on_order_updated(
        &self,
        cid: &ClientOrderId,
        command: Option<UUID4>,
        new_px: Option<Price>,
        new_qty: Option<Decimal>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(chain) = inner.amendments.get_mut(cid) {
            let pos = chain.possible.iter().position(|v| {
                if let (Some(id), Some(bound)) = (command, v.command) {
                    return id == bound;
                }
                new_px.is_none_or(|p| p == v.price) && new_qty.is_none_or(|q| q == v.leaves)
            });
            let Some(pos) = pos else { return };
            let v = &chain.possible[pos];
            let ex = &mut chain.confirmed;
            ex.resize(new_px.unwrap_or(v.price), new_qty.unwrap_or(v.leaves));
            chain.possible.drain(..=pos);
            inner.publish_amend(cid);
            self.publish_change();
        } else if command.is_none()
            && let Some(mut e) = inner.ledger.reserve.remove_open_order(cid)
        {
            e.resize(
                new_px.unwrap_or(e.price),
                new_qty.unwrap_or(e.remaining_qty),
            );
            inner.ledger.reserve.insert_open_order(*cid, e);
            self.publish_change();
        }
    }
}
