//! Full snapshots from native reconciliation and simulation startup.
use super::*;
use crate::params::derive_market_order_limit_price;
use nautilus_model::{data::MarkPriceUpdate, events::OrderEventAny, identifiers::Venue};

#[derive(Clone, Debug)]
pub struct OpenOrderSnapshot {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub strategy_id: Option<StrategyId>,
    pub side: OrderSide,
    pub price: Price,
    pub remaining_qty: Decimal,
    pub reduce_only: bool,
    pub is_resting_limit: bool,
}

impl NativeMarketIdentity {
    fn trigger_for(order: &OrderAny) -> Option<Price> {
        match order {
            OrderAny::StopMarket(_)
            | OrderAny::MarketIfTouched(_)
            | OrderAny::TrailingStopMarket(_) => order.trigger_price(),
            _ => None,
        }
    }

    fn from_order(order: &OrderAny) -> Option<Self> {
        if order.is_reduce_only() || order.is_closed() || order.leaves_qty().is_zero() {
            return None;
        }
        Some(Self {
            account: order.account_id()?,
            init_id: order.init_id(),
            venue_order_id: order.venue_order_id(),
            kind: order.order_type(),
            trigger: Self::trigger_for(order)?,
            protection: order.price(),
        })
    }

    fn same_order(&self, other: &Self) -> bool {
        self.account == other.account
            && self.init_id == other.init_id
            && self.venue_order_id == other.venue_order_id
            && self.kind == other.kind
    }

    // A local admission precedes the native ACK. Its first binding requires
    // an unchanged local initialization. Thereafter a CID alone is never proof.
    fn matches(&self, prior: &OpenOrderEntry, order: &OrderAny) -> bool {
        if prior.instrument_id != order.instrument_id()
            || prior.side != order.order_side()
            || prior.reduce_only
            || prior.is_resting_limit
            || prior.remaining_qty <= Decimal::ZERO
            || prior.price != self.trigger && Some(prior.price) != self.protection
        {
            return false;
        }
        if let Some(bound) = prior.native_market.as_deref() {
            return bound == self;
        }
        let initial = order.init_event();
        !initial.reconciliation
            && prior.strategy_id == Some(order.strategy_id())
            && initial.instrument_id == prior.instrument_id
            && initial.order_side == prior.side
            && initial.client_order_id == order.client_order_id()
            && initial.order_type == self.kind
            && initial.trigger_price == Some(self.trigger)
            && prior.price == self.trigger
    }
}

impl AmendChain {
    fn reconcile_market_fill(&mut self, native: &OrderAny, entry: &OpenOrderEntry) {
        let Some(identity) = entry.native_market.as_deref() else {
            return;
        };
        let delta = self.confirmed.remaining_qty - entry.remaining_qty;
        if delta <= Decimal::ZERO
            || native.filled_qty().is_zero()
            || !identity.matches(&self.confirmed, native)
        {
            return;
        }
        // A smaller total after an update is not a fill. Only consider
        // fills since that update, and only the decrease not already
        // reflected by a callback. This runs on a missed transition only.
        let recent: Decimal = native
            .events()
            .into_iter()
            .rev()
            .take_while(|e| !matches!(e, OrderEventAny::Updated(_)))
            .filter_map(|e| match e {
                OrderEventAny::Filled(f) => Some(f.last_qty.as_decimal()),
                _ => None,
            })
            .sum();
        self.consume_fill(delta.min(native.filled_qty().as_decimal()).min(recent));
    }
}

impl OpenOrderSnapshot {
    // The signed cap lives in submit parameters, which are not retained by
    // Cache. A native protection price, when present, is still observable.
    fn cached_entry(
        &self,
        order: &OrderAny,
        instrument: Option<&InstrumentAny>,
        previous: Option<&OpenOrderEntry>,
    ) -> OpenOrderEntry {
        let mut entry = self.entry();
        if self.reduce_only {
            return entry;
        }
        let Some(reference) = NativeMarketIdentity::trigger_for(order) else {
            return entry;
        };
        let zero_cap = derive_market_order_limit_price(
            reference.as_decimal(),
            self.side == OrderSide::Buy,
            instrument.map_or(reference.precision, Instrument::price_precision),
            0,
        );
        let floor = reference
            .as_decimal()
            .max(self.price.as_decimal())
            .max(zero_cap)
            .max(instrument.map_or(Decimal::ZERO, |i| i.price_increment().as_decimal()));
        entry.native_market = NativeMarketIdentity::from_order(order).map(Box::new);
        let unit = previous
            .filter(|p| {
                entry
                    .native_market
                    .as_ref()
                    .is_some_and(|native| native.matches(p, order))
            })
            .and_then(|p| p.unit_budget)
            .map_or(floor, |old| old.max(floor));
        entry.unit_budget = Some(unit);
        entry.notional = unit * entry.remaining_qty;
        entry
    }

    pub(in crate::risk_guard) fn from_order(o: &OrderAny) -> Option<Self> {
        let remaining_qty = o.leaves_qty().as_decimal().abs();
        if remaining_qty.is_zero() || o.is_closed() {
            return None;
        }
        Some(Self {
            client_order_id: o.client_order_id(),
            instrument_id: o.instrument_id(),
            strategy_id: (!o.strategy_id().is_external() && !o.init_event().reconciliation)
                .then(|| o.strategy_id()),
            side: o.order_side(),
            price: o
                .price()
                .or_else(|| o.trigger_price())
                .unwrap_or_else(|| Price::from("0")),
            remaining_qty,
            reduce_only: o.is_reduce_only(),
            is_resting_limit: Self::resting_price(o).is_some(),
        })
    }

    pub(in crate::risk_guard) fn entry(&self) -> OpenOrderEntry {
        let remaining_qty = self.remaining_qty.abs();
        OpenOrderEntry {
            instrument_id: self.instrument_id,
            strategy_id: self.strategy_id,
            side: self.side,
            price: self.price,
            remaining_qty,
            notional: remaining_qty * self.price.as_decimal(),
            unit_budget: None,
            native_market: None,
            reduce_only: self.reduce_only,
            is_resting_limit: self.is_resting_limit,
        }
    }
}

impl VeloRiskGuard {
    pub fn sync_from_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
    ) {
        self.reconcile_snapshot(positions, open_orders, None);
    }

    pub fn reconcile_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
        cache: Option<&Cache>,
    ) {
        self.reconcile_scoped_snapshot(positions, open_orders, cache, None, None, None)
            .expect("an unscoped snapshot has no equity sample to validate");
    }

    fn reconcile_scoped_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
        cache: Option<&Cache>,
        venue: Option<&Venue>,
        account: Option<&AccountId>,
        verified: Option<(u64, Decimal, &HashMap<InstrumentId, Decimal>)>,
    ) -> Result<(), String> {
        let sample = verified.map(|(ms, equity, _)| (ms, equity));
        let mut inner = self.inner.lock().unwrap();
        if let Some((ms, _)) = sample
            && (ms
                < inner
                    .ledger
                    .account_sample_ms
                    .max(inner.ledger.last_valuation_ms)
                || inner
                    .ledger
                    .day_utc_index
                    .is_some_and(|day| day > ms / 1000 / SECS_PER_DAY))
        {
            return Err("Account snapshot predates the latest equity valuation".into());
        }
        let mut pending = Vec::new();
        let mut owners = HashMap::new();
        let mut known = HashMap::new();
        let mut covered = Vec::new();
        if let Some(cache) = cache {
            if sample.is_some() {
                for p in cache.positions_closed_refs(venue, None, None, account, None) {
                    inner.ledger.stage_prefix(cache, &p, &mut covered);
                }
            }
            for p in cache.positions_open_refs(venue, None, None, account, None) {
                let mut owner = OwnerProof::default();
                if owner.verify(cache, &p, true) {
                    if sample.is_some() {
                        inner.ledger.stage_prefix(cache, &p, &mut covered);
                    }
                    *known
                        .entry((p.strategy_id, p.instrument_id))
                        .or_insert(Decimal::ZERO) += p.signed_decimal_qty();
                }
                owners
                    .entry(p.instrument_id)
                    .or_insert_with(HashMap::new)
                    .insert(p.id, owner);
            }
            // Include pre-dispatch and pending cancel/modify reservations.
            // Only a definitive terminal event can release an existing hold.
            for (cid, entry) in &inner.ledger.reserve.open_order_notional {
                if cache.order(cid).is_none_or(|o| !o.is_closed()) {
                    pending.push((*cid, entry.clone()));
                }
            }
            for o in cache.orders_inflight_refs(venue, None, None, account, None) {
                let cid = o.client_order_id();
                if !inner.ledger.reserve.open_order_notional.contains_key(&cid)
                    && let Some(row) = OpenOrderSnapshot::from_order(&o)
                {
                    pending.push((
                        cid,
                        row.cached_entry(&o, cache.instrument(&row.instrument_id), None),
                    ));
                }
            }
        } else {
            // A net-only snapshot cannot establish any new owner.
            known = std::mem::take(&mut inner.ledger.strategy_pos_qty);
        }
        // A verified image can omit prices for offsetting positions. Keep
        // the same proven basis for both settlement and the rebuilt view.
        let mut priced = std::borrow::Cow::Borrowed(positions);
        if sample.is_some()
            && positions
                .iter()
                .any(|(_, qty, px)| qty.is_zero() && *px <= Decimal::ZERO)
        {
            for (id, qty, px) in priced.to_mut() {
                if qty.is_zero() && *px <= Decimal::ZERO {
                    *px = *inner.ledger.position_mark_px.get(id).ok_or_else(|| {
                        format!("Missing valuation basis for offsetting positions in {id}")
                    })?;
                }
            }
        }
        let positions = priced.as_ref();
        // Capture the validated account's prior marks before rebuilding
        // positions, even when no strategy needs a recovery valuation.
        let sample_day = sample.map(|(ms, _)| ms / 1000 / SECS_PER_DAY);
        let mut staged = None;
        if let Some((ms, equity)) = sample {
            if inner.ledger.pending_reset() {
                if !self.verify_reset(&mut inner, ms) {
                    return Ok(());
                }
                if inner.reconcile_pending() {
                    staged = Some((ms, equity));
                }
            }
            inner.ledger.remember_close_before(ms / 1000 / SECS_PER_DAY);
        }
        let ownership = PositionOwnership {
            owners,
            known,
            covered,
            verified_ms: sample.map(|(ms, _)| ms),
            cached: cache.is_some(),
            settlement_marks: inner
                .ledger
                .settlement_marks(verified.map(|(_, _, marks)| marks)),
        };
        // Rebuild reservations immediately, independently of publication.
        inner.ledger.reserve = OpenOrderReserve::default();
        if let Some((sample_ms, equity)) = staged {
            // Fence older reads without treating intervening fills as
            // already covered by a balance which can still be revoked.
            inner.ledger.last_valuation_ms = sample_ms;
            inner.ledger.reset_candidate = Some(ResetCandidate {
                sample_ms,
                equity,
                epoch: inner.signals.recovery_epoch.load(Ordering::Acquire),
                positions: positions.to_vec(),
                ownership,
                liquidation: Default::default(),
            });
        } else {
            let day = if account.is_some() && inner.reconcile_pending() {
                sample_day.or(inner.ledger.day_utc_index)
            } else {
                None
            };
            let settlement_day = sample_day.filter(|_| inner.ledger.has_unsettled_trades());
            ownership.install(self, &mut inner, positions, day.or(settlement_day));
        }
        self.publish_change();
        inner.reset_liquidation_snapshot(positions, cache);
        self.signals.refresh_positions(&inner.ledger);
        let inflight: HashSet<_> = pending.iter().map(|(cid, _)| *cid).collect();
        inner
            .pending_decisions
            .retain(|cid, _| inflight.contains(cid));
        inner.amendments.retain(|cid, _| inflight.contains(cid));
        for (cid, entry) in pending {
            inner.ledger.reserve.insert_open_order(cid, entry);
        }
        for order in open_orders {
            let cid = order.client_order_id;
            if let Some(cache) = cache
                && let Some(native) = cache.order(&cid)
                && native.instrument_id() == order.instrument_id
                && native.order_side() == order.side
                && account.is_none_or(|a| native.account_id() == Some(*a))
                && venue.is_none_or(|v| native.instrument_id().venue == *v)
                && !native.is_closed()
            {
                let prior = inner
                    .amendments
                    .get(&cid)
                    .map(|c| &c.confirmed)
                    .or_else(|| inner.ledger.reserve.open_order_notional.get(&cid));
                let entry =
                    order.cached_entry(&native, cache.instrument(&order.instrument_id), prior);
                // No pending command from a prior native order belongs to
                // its replacement, even when the client ID was reused.
                if let Some(old) = prior.and_then(|p| p.native_market.as_ref())
                    && entry
                        .native_market
                        .as_ref()
                        .is_none_or(|new| !old.same_order(new))
                {
                    inner.amendments.remove(&cid);
                } else if let Some(chain) = inner.amendments.get_mut(&cid) {
                    // Restoring the new confirmed leaves first would erase
                    // the delta for every still-pending command.
                    chain.reconcile_market_fill(&native, &entry);
                }
                inner.restore_entry(cid, entry);
                continue;
            }
            inner.restore_open_order(order);
        }
        if let Some((ms, equity)) = sample
            && staged.is_none()
        {
            self.replace_equity_sample(&mut inner, equity, ms);
        }
        Ok(())
    }

    /// Restore a venue-scheduled order which has no ordinary order in Cache.
    /// Existing exposure must count even when the current limits would reject a new order.
    pub fn restore_native_reservation(&self, order: &ProposedRiskOrder) {
        let mut inner = self.inner.lock().unwrap();
        inner.ledger.reserve.insert_open_order(
            order.client_order_id,
            OpenOrderEntry {
                instrument_id: order.instrument_id,
                strategy_id: None,
                side: order.side,
                price: order.price,
                remaining_qty: order.quantity,
                notional: effective_notional(order),
                unit_budget: None,
                native_market: None,
                reduce_only: order.reduce_only,
                is_resting_limit: false,
            },
        );
        self.publish_change();
    }

    /// An order created on another client has no local pre-trade reservation.
    /// Never overwrite an existing (possibly amended) reservation on an ACK.
    pub fn observe_accepted_order(&self, order: &OrderAny) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let cid = order.client_order_id();
        let existing = if let Some(chain) = inner.amendments.get_mut(&cid) {
            Some(&mut chain.confirmed)
        } else {
            inner.ledger.reserve.open_order_notional.get_mut(&cid)
        };
        if let Some(entry) = existing {
            if entry.native_market.is_none()
                && let Some(native) = NativeMarketIdentity::from_order(order)
                && native.matches(entry, order)
            {
                entry.native_market = Some(Box::new(native));
            }
            return Ok(());
        }
        if let Some(mut row) = OpenOrderSnapshot::from_order(order) {
            row.strategy_id = None;
            if !row.reduce_only && row.price.raw() <= 0 {
                return Err(format!(
                    "Missing price for external order {}",
                    row.client_order_id
                ));
            }
            inner
                .ledger
                .reserve
                .insert_open_order(row.client_order_id, row.cached_entry(order, None, None));
            self.publish_change();
        }
        Ok(())
    }

    pub fn sync_from_cache(&self, cache: &Cache) {
        self.sync_cached_exposure(cache, None, None, None)
            .expect("unscoped cache sync has no live account preconditions");
    }

    /// Rebuild this account's risk reservations only after native reconciliation.
    pub fn sync_account_from_cache(
        &self,
        cache: &Cache,
        venue: &Venue,
        account: &AccountId,
    ) -> Result<(), String> {
        self.sync_cached_exposure(cache, Some(venue), Some(account), None)
    }

    /// Use prices from the same verified account image as its equity. The
    /// public mark in Cache can already be newer than the recovery snapshot.
    pub fn sync_verified_account(
        &self,
        cache: &Cache,
        venue: &Venue,
        account: &AccountId,
        sample_ms: u64,
        equity: Decimal,
        marks: &[MarkPriceUpdate],
    ) -> Result<(), String> {
        self.sync_cached_exposure(
            cache,
            Some(venue),
            Some(account),
            Some((sample_ms, equity, marks)),
        )
    }

    fn sync_cached_exposure(
        &self,
        cache: &Cache,
        venue: Option<&Venue>,
        account: Option<&AccountId>,
        verified: Option<(u64, Decimal, &[MarkPriceUpdate])>,
    ) -> Result<(), String> {
        let basis = verified.map(|(_, _, marks)| {
            marks
                .iter()
                .map(|m| (m.instrument_id, m.value.as_decimal()))
                .collect::<HashMap<_, _>>()
        });
        let mut totals = HashMap::new();
        for p in cache.positions_open_refs(venue, None, None, account, None) {
            if account.is_some() {
                let inst = cache.instrument(&p.instrument_id).ok_or_else(|| {
                    format!("Missing instrument for position {}", p.instrument_id)
                })?;
                // Spot inventory is already accounted for in the account balances.
                if !matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                    continue;
                }
            }
            let signed = match p.side {
                PositionSide::Long => p.quantity.as_decimal().abs(),
                PositionSide::Short => -p.quantity.as_decimal().abs(),
                _ => continue,
            };
            let px = if let Some(basis) = &basis {
                // Preserve the absence of a venue price. Cache and entry
                // prices are not observations from this account image.
                basis.get(&p.instrument_id).copied().unwrap_or_default()
            } else {
                cache
                    .mark_price(&p.instrument_id)
                    .map(|m| m.value.as_decimal())
                    .or_else(|| {
                        cache.quote(&p.instrument_id).map(|q| {
                            (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
                        })
                    })
                    .unwrap_or(p.avg_px_open)
            };
            totals
                .entry(p.instrument_id)
                .or_insert((Decimal::ZERO, px))
                .0 += signed;
        }
        let positions: Vec<_> = totals.into_iter().map(|(i, (q, p))| (i, q, p)).collect();
        let open_orders: Vec<_> = cache
            .orders_open_refs(venue, None, None, account, None)
            .into_iter()
            .filter_map(|order| OpenOrderSnapshot::from_order(&order))
            .collect();
        if account.is_some() {
            if positions
                .iter()
                .any(|(_, q, p)| !q.is_zero() && *p <= Decimal::ZERO)
            {
                return Err("Missing price for non-flat position".into());
            }
            if open_orders
                .iter()
                .any(|o| o.price.raw() <= 0 && !o.reduce_only)
            {
                return Err("Missing price for open order".into());
            }
        }
        self.reconcile_scoped_snapshot(
            &positions,
            &open_orders,
            Some(cache),
            venue,
            account,
            verified
                .zip(basis.as_ref())
                .map(|((ms, equity, _), marks)| (ms, equity, marks)),
        )
    }
}
