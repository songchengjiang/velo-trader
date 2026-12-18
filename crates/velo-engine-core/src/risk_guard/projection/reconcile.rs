//! Full snapshots from native reconciliation and simulation startup.
use super::*;
use nautilus_model::{data::MarkPriceUpdate, enums::TimeInForce, identifiers::Venue};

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

impl OpenOrderSnapshot {
    fn from_order(o: &OrderAny) -> Option<Self> {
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
            is_resting_limit: o.price().is_some()
                && !matches!(o.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok),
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
        sample: Option<(u64, Decimal)>,
    ) -> Result<(), String> {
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
        if let Some(cache) = cache {
            for p in cache.positions_open_refs(venue, None, None, account, None) {
                let mut owner = OwnerProof::default();
                if owner.verify(cache, &p) {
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
                    pending.push((cid, row.entry()));
                }
            }
        } else {
            // A net-only snapshot cannot establish any new owner.
            known = std::mem::take(&mut inner.ledger.strategy_pos_qty);
        }
        if account.is_some()
            && inner.reconcile_blocking
            && !inner.strategy_state.is_empty()
            && let Some(day) = sample
                .map(|(ms, _)| ms / 1000 / SECS_PER_DAY)
                .or(inner.ledger.day_utc_index)
        {
            let marks = positions.iter().map(|&(id, _, px)| (id, px)).collect();
            self.value_strategy_snapshot(&mut inner, day, &marks, Some(&known));
        }
        inner.ledger.clear_orders_and_positions();
        self.publish_change();
        inner.ledger.owners = owners;
        for &(id, qty, px) in positions {
            inner.ledger.update_position_qty(id, qty, px);
        }
        for ((sid, id), qty) in known {
            if inner.ledger.net_position_qty.contains_key(&id)
                || (cache.is_some() && inner.ledger.owners.contains_key(&id))
            {
                inner
                    .ledger
                    .update_strategy_position_qty(sid, id, qty, Decimal::ZERO);
            }
        }
        for &(id, _, _) in positions {
            inner.ledger.refresh_ownership(id);
        }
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
            inner.restore_open_order(order);
        }
        if let Some((ms, equity)) = sample {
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
        if inner
            .ledger
            .reserve
            .open_order_notional
            .contains_key(&order.client_order_id())
        {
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
                .insert_open_order(row.client_order_id, row.entry());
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
            let px = basis
                .as_ref()
                .and_then(|m| m.get(&p.instrument_id).copied())
                .or_else(|| {
                    cache
                        .mark_price(&p.instrument_id)
                        .map(|m| m.value.as_decimal())
                })
                .or_else(|| {
                    cache.quote(&p.instrument_id).map(|q| {
                        (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
                    })
                })
                .unwrap_or(p.avg_px_open);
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
            if positions.iter().any(|(id, q, p)| {
                !q.is_zero()
                    && (*p <= Decimal::ZERO || basis.as_ref().is_some_and(|m| !m.contains_key(id)))
            }) {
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
            verified.map(|(ms, equity, _)| (ms, equity)),
        )
    }
}
