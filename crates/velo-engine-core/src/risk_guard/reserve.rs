use super::*;
/// Account-local, independent of the native position views.
#[derive(Clone, Debug, Default)]
pub(super) struct OpenOrderReserve {
    pub(super) open_order_notional: HashMap<ClientOrderId, OpenOrderEntry>,
    pub(super) market_open_notional: HashMap<InstrumentId, Decimal>,
    pub(super) strategy_open_notional: HashMap<StrategyId, Decimal>,
    pub(super) strategy_open_orders: HashMap<StrategyId, usize>,
    pub(super) total_open_notional: Decimal,
    pub(super) open_orders_count: usize,
    pub(super) resting_bids: HashMap<InstrumentId, BTreeMap<Price, usize>>,
    pub(super) resting_asks: HashMap<InstrumentId, BTreeMap<Price, usize>>,
}
impl OpenOrderReserve {
    pub(super) fn insert_open_order(&mut self, cid: ClientOrderId, entry: OpenOrderEntry) {
        self.remove_open_order(&cid);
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
