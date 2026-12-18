use super::*;
/// Account-local, independent of the native position views.
#[derive(Clone, Debug, Default)]
pub(super) struct OpenOrderReserve {
    pub(super) open_order_notional: HashMap<ClientOrderId, OpenOrderEntry>,
    pub(super) market_open_notional: HashMap<InstrumentId, Decimal>,
    pub(super) strategy_open_notional: HashMap<StrategyId, Decimal>,
    pub(super) strategy_open_orders: HashMap<StrategyId, usize>,
    reductions: HashMap<(StrategyId, InstrumentId), HashSet<ClientOrderId>>,
    pub(super) total_open_notional: Decimal,
    pub(super) open_orders_count: usize,
    pub(super) resting_bids: HashMap<InstrumentId, BTreeMap<Price, usize>>,
    pub(super) resting_asks: HashMap<InstrumentId, BTreeMap<Price, usize>>,
}
impl OpenOrderReserve {
    pub(super) fn insert_open_order(&mut self, cid: ClientOrderId, entry: OpenOrderEntry) {
        self.remove_open_order(&cid);
        if entry.reduce_only
            && let Some(sid) = entry.strategy_id
        {
            self.reductions
                .entry((sid, entry.instrument_id))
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
        if entry.reduce_only
            && let Some(sid) = entry.strategy_id
        {
            let key = (sid, entry.instrument_id);
            if let Some(ids) = self.reductions.get_mut(&key) {
                ids.remove(cid);
                if ids.is_empty() {
                    self.reductions.remove(&key);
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

    pub(super) fn best_resting_buy(&self, id: InstrumentId) -> Option<Price> {
        self.resting_bids.get(&id)?.keys().next_back().copied()
    }
    pub(super) fn best_resting_sell(&self, id: InstrumentId) -> Option<Price> {
        self.resting_asks.get(&id)?.keys().next().copied()
    }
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
        let exits = orders
            .iter()
            .filter(|o| o.is_reduce_only() && o.parent_order_id().is_none())
            .map(|o| (None, o.order_side(), o.quantity().as_decimal()));
        self.check_strategy_reductions(cache, sid, id, account, exits)
    }

    pub fn check_strategy_amendments(
        &self,
        cache: &Cache,
        sid: StrategyId,
        id: InstrumentId,
        account: Option<&AccountId>,
        legs: &[(ClientOrderId, Option<Price>, Option<Decimal>)],
    ) -> Result<(), CommandError> {
        let mut exits = Vec::new();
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
            if order.is_reduce_only() {
                exits.push((
                    Some(cid),
                    order.order_side(),
                    qty.unwrap_or_else(|| order.leaves_qty().as_decimal()),
                ));
            }
        }
        self.check_strategy_reductions(cache, sid, id, account, exits.into_iter())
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
        mut exits: impl Iterator<Item = (Option<ClientOrderId>, OrderSide, Decimal)>,
    ) -> Result<Option<PositionId>, CommandError> {
        let Some(first) = exits.next() else {
            return Ok(None);
        };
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
        for (cid, exit_side, qty) in std::iter::once(first).chain(exits) {
            crate::order_planner::OrderPlanner::validate_strategy_reductions(
                held,
                [(exit_side, qty)],
            )?;
            if let Some(cid) = cid {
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
        if requested.is_zero() {
            return Ok(Some(pos.id));
        }
        let inner = self.inner.lock().unwrap();
        let reserve = &inner.ledger.reserve;
        for cid in reserve.reductions.get(&(sid, id)).into_iter().flatten() {
            if cache
                .order(cid)
                .is_some_and(|o| o.parent_order_id().is_some())
            {
                continue;
            }
            let prior = &reserve.open_order_notional[cid];
            if prior.side == side {
                continue;
            }
            let mut leaves = prior.remaining_qty;
            if let Some(chain) = inner.amendments.get(cid) {
                for version in &chain.possible {
                    leaves = leaves.max(version.leaves);
                }
            }
            // One leg's unconfirmed shrink must not finance another leg's increase.
            requested +=
                (leaves - replacing.get(cid).copied().unwrap_or_default()).max(Decimal::ZERO);
        }
        if requested > pos.quantity.as_decimal() {
            return Err(rerr(
                "invalid_input",
                "Combined reduce-only orders exceed the strategy position",
            ));
        }
        Ok(Some(pos.id))
    }
}
