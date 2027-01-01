// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;
use ahash::AHashMap;
use nautilus_model::{enums::TimeInForce, events::OrderTriggered, identifiers::Venue};

#[derive(Clone, Debug)]
pub struct ReservedOrder {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub strategy_id: Option<StrategyId>,
    pub side: OrderSide,
    pub price: Price,
    pub remaining_qty: Decimal,
    pub reduce_only: bool,
    pub is_resting_limit: bool,
}

impl ReservedOrder {
    pub fn from_order(o: &OrderAny) -> Option<Self> {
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

    pub fn entry(&self) -> OpenOrderEntry {
        let remaining_qty = self.remaining_qty.abs();
        OpenOrderEntry {
            instrument_id: self.instrument_id,
            strategy_id: self.strategy_id,
            side: self.side,
            price: self.price,
            remaining_qty,
            notional: remaining_qty * self.price.as_decimal(),
            unit_budget: None,
            identity: None,
            reduce_only: self.reduce_only,
            is_resting_limit: self.is_resting_limit,
        }
    }

    pub(super) fn resting_price(order: &OrderAny) -> Option<Price> {
        if matches!(order.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok) {
            return None;
        }
        match order {
            OrderAny::Limit(_) | OrderAny::MarketToLimit(_) => order.price(),
            OrderAny::StopLimit(_)
            | OrderAny::LimitIfTouched(_)
            | OrderAny::TrailingStopLimit(_)
                if order.is_triggered() == Some(true) || !order.filled_qty().is_zero() =>
            {
                order.price()
            }
            // A protection price on a triggered market order is not a resting limit.
            _ => None,
        }
    }

    pub(super) fn triggered_limit(order: &OrderAny) -> Option<Self> {
        // Some venues deliver the first fill before (or instead of) the
        // trigger. Use exactly the same evidence as a cold cache rebuild.
        if !order.is_open() || order.is_triggered().is_none() {
            return None;
        }
        Self::from_order(order).filter(|o| o.is_resting_limit)
    }
}

impl VeloRiskGuard {
    /// The venue has already triggered this order. Index its actual limit even
    /// if an opposite order now crosses it. Neither reservation may be dropped.
    pub fn on_order_triggered(
        &self,
        cache: &Cache,
        event: &OrderTriggered,
        scope: Option<(Venue, AccountId)>,
    ) {
        let cid = event.client_order_id;
        let Some(order) = cache.order(&cid) else {
            return;
        };
        // The global subscription sees other accounts, too. A missing event
        // account is safe only when the cached order proves ownership.
        if order.instrument_id() != event.instrument_id
            || event
                .account_id
                .is_some_and(|id| order.account_id() != Some(id))
            || scope.is_some_and(|(venue, account)| {
                event.instrument_id.venue != venue || order.account_id() != Some(account)
            })
        {
            return;
        }
        if let Some(snapshot) = ReservedOrder::triggered_limit(&order) {
            self.promote_triggered(&mut self.inner.lock().unwrap(), snapshot);
        }
    }

    pub(super) fn promote_triggered(&self, inner: &mut GateInner, mut snapshot: ReservedOrder) {
        let cid = snapshot.client_order_id;
        let previous = inner.ledger.reserve.open_order_notional.get(&cid);
        if previous.is_some_and(|entry| {
            entry.is_resting_limit
                || entry.instrument_id != snapshot.instrument_id
                || entry.side != snapshot.side
                || entry.reduce_only != snapshot.reduce_only
        }) {
            return;
        }
        // An unsolicited event cannot establish strategy ownership.
        snapshot.strategy_id = previous.and_then(|entry| entry.strategy_id);
        inner.restore_open_order(&snapshot);
        self.publish_change();
    }

    /// Native matching may commit a trigger before the execution engine
    /// receives it, so even a global subscriber can miss that transition.
    pub fn sync_triggered_limits(&self, cache: &Cache, id: InstrumentId, account: &AccountId) {
        self.sync_triggered_for_admission(
            &mut self.inner.lock().unwrap(),
            cache,
            id,
            Some(account),
        );
    }

    fn sync_triggered_for_admission(
        &self,
        inner: &mut GateInner,
        cache: &Cache,
        id: InstrumentId,
        account: Option<&AccountId>,
    ) {
        let Some(candidates) = inner.ledger.reserve.non_resting.get(&id) else {
            return;
        };
        let triggered = candidates
            .iter()
            .filter_map(|cid| {
                let order = cache.order(cid)?;
                if order.instrument_id() != id
                    || account.is_some_and(|a| order.account_id() != Some(*a))
                {
                    return None;
                }
                ReservedOrder::triggered_limit(&order)
            })
            .collect::<Vec<_>>();
        for order in triggered {
            self.promote_triggered(inner, order);
        }
    }
}

/// Account-local, independent of the native position views.
#[derive(Clone, Debug, Default)]
pub struct OpenOrderReserve {
    pub open_order_notional: HashMap<ClientOrderId, OpenOrderEntry>,
    // All strategies on the account share one book per instrument.
    non_resting: HashMap<InstrumentId, HashSet<ClientOrderId>>,
    pub(super) market_open_notional: AHashMap<InstrumentId, Decimal>,
    pub(super) strategy_open_notional: AHashMap<StrategyId, Decimal>,
    pub(super) strategy_open_orders: AHashMap<StrategyId, usize>,
    // Index both kinds of order, keeping the no-reductions check constant-time.
    strategy_orders: AHashMap<(StrategyId, InstrumentId, bool), HashSet<ClientOrderId>>,
    pub total_open_notional: Decimal,
    pub open_orders_count: usize,
    pub(super) resting_bids: AHashMap<InstrumentId, BTreeMap<Price, usize>>,
    pub(super) resting_asks: AHashMap<InstrumentId, BTreeMap<Price, usize>>,
}
impl OpenOrderReserve {
    pub fn insert_open_order(&mut self, cid: ClientOrderId, entry: OpenOrderEntry) {
        self.remove_open_order(&cid);
        if !entry.is_resting_limit {
            self.non_resting
                .entry(entry.instrument_id)
                .or_default()
                .insert(cid);
        }
        if let Some(sid) = entry.strategy_id {
            self.strategy_orders
                .entry((sid, entry.instrument_id, entry.reduce_only))
                .or_default()
                .insert(cid);
        }
        if !entry.reduce_only {
            if entry.notional > Decimal::ZERO {
                *self
                    .market_open_notional
                    .entry(entry.instrument_id)
                    .or_insert(Decimal::ZERO) += entry.notional;
                self.total_open_notional += entry.notional;
                if let Some(sid) = entry.strategy_id {
                    *self
                        .strategy_open_notional
                        .entry(sid)
                        .or_insert(Decimal::ZERO) += entry.notional;
                }
            }
            self.open_orders_count += 1;
            if let Some(sid) = entry.strategy_id {
                *self.strategy_open_orders.entry(sid).or_insert(0) += 1;
            }
        }
        if entry.is_resting_limit && entry.price.raw() > 0 {
            let book = match entry.side {
                OrderSide::Buy => &mut self.resting_bids,
                _ => &mut self.resting_asks,
            };
            *book
                .entry(entry.instrument_id)
                .or_default()
                .entry(entry.price)
                .or_insert(0) += 1;
        }
        self.open_order_notional.insert(cid, entry);
    }

    pub(super) fn remove_open_order(&mut self, cid: &ClientOrderId) -> Option<OpenOrderEntry> {
        let entry = self.open_order_notional.remove(cid)?;
        if !entry.is_resting_limit
            && let Some(ids) = self.non_resting.get_mut(&entry.instrument_id)
        {
            ids.remove(cid);
            if ids.is_empty() {
                self.non_resting.remove(&entry.instrument_id);
            }
        }
        if let Some(sid) = entry.strategy_id {
            let key = (sid, entry.instrument_id, entry.reduce_only);
            if let Some(ids) = self.strategy_orders.get_mut(&key) {
                ids.remove(cid);
                if ids.is_empty() {
                    self.strategy_orders.remove(&key);
                }
            }
        }
        if !entry.reduce_only {
            if entry.notional > Decimal::ZERO {
                sub_decimal(
                    &mut self.market_open_notional,
                    &entry.instrument_id,
                    entry.notional,
                );
                self.total_open_notional =
                    (self.total_open_notional - entry.notional).max(Decimal::ZERO);
                if let Some(sid) = entry.strategy_id {
                    sub_decimal(&mut self.strategy_open_notional, &sid, entry.notional);
                }
            }
            self.open_orders_count = self.open_orders_count.saturating_sub(1);
            if let Some(sid) = entry.strategy_id
                && let Some(cnt) = self.strategy_open_orders.get_mut(&sid)
            {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    self.strategy_open_orders.remove(&sid);
                }
            }
        }
        if entry.is_resting_limit && entry.price.raw() > 0 {
            let book = match entry.side {
                OrderSide::Buy => &mut self.resting_bids,
                _ => &mut self.resting_asks,
            };
            if let Some(levels) = book.get_mut(&entry.instrument_id) {
                if let Some(cnt) = levels.get_mut(&entry.price) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        levels.remove(&entry.price);
                    }
                }
                if levels.is_empty() {
                    book.remove(&entry.instrument_id);
                }
            }
        }
        Some(entry)
    }

    pub fn best_resting_buy(&self, id: InstrumentId) -> Option<Price> {
        self.resting_bids.get(&id)?.keys().next_back().copied()
    }
    pub fn best_resting_sell(&self, id: InstrumentId) -> Option<Price> {
        self.resting_asks.get(&id)?.keys().next().copied()
    }
}

#[derive(Clone, Copy)]
struct PositionLeg {
    replacing: Option<ClientOrderId>,
    side: OrderSide,
    quantity: Decimal,
    reduce_only: bool,
}

impl VeloRiskGuard {
    pub fn strategy_exit_position(
        &self,
        cache: &Cache,
        sid: StrategyId,
        id: InstrumentId,
        account: Option<&AccountId>,
        orders: &[OrderAny],
    ) -> Result<Option<PositionId>, CommandError> {
        let legs = orders
            .iter()
            .filter(|o| o.parent_order_id().is_none())
            .map(|o| PositionLeg {
                replacing: None,
                side: o.order_side(),
                quantity: o.quantity().as_decimal(),
                reduce_only: o.is_reduce_only(),
            });
        self.check_strategy_reductions(cache, sid, id, account, legs)
    }

    pub fn check_strategy_amendments(
        &self,
        cache: &Cache,
        sid: StrategyId,
        id: InstrumentId,
        account: Option<&AccountId>,
        legs: &[(ClientOrderId, Option<Price>, Option<Decimal>)],
    ) -> Result<(), CommandError> {
        let mut changes = Vec::with_capacity(legs.len());
        for &(cid, _, qty) in legs {
            let order = cache
                .order(&cid)
                .ok_or_else(|| rerr("order_not_found", "Unknown order"))?;
            if order.strategy_id() != sid
                || order.instrument_id() != id
                || account.is_some_and(|a| order.account_id().is_some_and(|oa| oa != *a))
            {
                return Err(rerr(
                    "order_not_owned",
                    "Order outside the strategy binding",
                ));
            }
            changes.push(PositionLeg {
                replacing: Some(cid),
                side: order.order_side(),
                quantity: qty.unwrap_or_else(|| order.leaves_qty().as_decimal()),
                reduce_only: order.is_reduce_only(),
            });
        }
        self.check_strategy_reductions(cache, sid, id, account, changes.iter().copied())
            .map(|_| ())
    }

    /// Resolve the actual position for independent exits before risk admission.
    /// Include other live or in-flight exits even if the cache has yet to ACK them.
    fn check_strategy_reductions(
        &self,
        cache: &Cache,
        sid: StrategyId,
        id: InstrumentId,
        account: Option<&AccountId>,
        legs: impl Iterator<Item = PositionLeg> + Clone,
    ) -> Result<Option<PositionId>, CommandError> {
        let mut inner = self.inner.lock().unwrap();
        self.sync_triggered_for_admission(&mut inner, cache, id, account);
        let reserve = &inner.ledger.reserve;
        let pending = |reduce_only| {
            reserve
                .strategy_orders
                .get(&(sid, id, reduce_only))
                .into_iter()
                .flatten()
        };
        let independent = |cid| {
            cache
                .order(cid)
                .is_none_or(|o| o.parent_order_id().is_none())
        };
        let has_exit = legs.clone().any(|l| l.reduce_only);
        // A new ordinary order also competes with an earlier pending exit.
        if !has_exit
            && !pending(true).any(|cid| {
                independent(cid)
                    && legs
                        .clone()
                        .any(|l| l.side == reserve.open_order_notional[cid].side)
            })
        {
            return Ok(None);
        }
        let positions = cache.positions_open_refs(None, Some(&id), Some(&sid), account, None);
        let [pos] = positions.as_slice() else {
            return Err(rerr(
                "no_open_position",
                "A reduce-only order requires one open position owned by this strategy",
            ));
        };
        let side = match pos.side {
            PositionSide::Long => OrderSide::Buy,
            PositionSide::Short => OrderSide::Sell,
            _ => return Err(rerr("no_open_position", "Strategy position is flat")),
        };
        let held = Some((side, pos.quantity.as_decimal()));
        let mut replacing = HashMap::new();
        let mut requested = Decimal::ZERO;
        for leg in legs {
            if !leg.reduce_only && leg.side == side {
                continue;
            }
            let qty = leg.quantity;
            crate::order_planner::OrderPlanner::validate_strategy_reductions(
                held,
                [(leg.side, qty)],
            )?;
            if let Some(cid) = leg.replacing {
                let order = cache
                    .order(&cid)
                    .ok_or_else(|| rerr("order_not_found", "Unknown order"))?;
                if order.position_id().is_some_and(|pid| pid != pos.id)
                    || cache.position_id(&cid).is_some_and(|pid| *pid != pos.id)
                {
                    return Err(rerr(
                        "order_not_owned",
                        "Order belongs to a different position",
                    ));
                }
                // The native bracket owns its OCO siblings. They are alternatives,
                // not independent reductions competing with a manual exit.
                if order.parent_order_id().is_some() {
                    continue;
                }
                replacing.insert(cid, qty);
            }
            requested += qty;
        }
        let position_id = has_exit.then_some(pos.id);
        if requested.is_zero() {
            return Ok(position_id);
        }
        for cid in pending(true).chain(pending(false)) {
            if !independent(cid) {
                continue;
            }
            let prior = &reserve.open_order_notional[cid];
            if prior.side == side {
                continue;
            }
            let leaves = inner
                .amendments
                .get(cid)
                .map_or(prior.remaining_qty, AmendChain::max_remaining);
            // One leg's unconfirmed shrink must not finance another leg's increase.
            requested +=
                (leaves - replacing.get(cid).copied().unwrap_or_default()).max(Decimal::ZERO);
        }
        if requested > pos.quantity.as_decimal() {
            return Err(rerr(
                "invalid_input",
                "Combined orders competing with reduce-only exits exceed the strategy position",
            ));
        }
        Ok(position_id)
    }
}
