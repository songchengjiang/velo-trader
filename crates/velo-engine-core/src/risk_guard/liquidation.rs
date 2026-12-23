//! Liquidation prices and marks must come from the same live account/venue.
//! Never substitute a fill, entry price or quote midpoint for a venue mark.
use super::*;

#[derive(Default)]
pub(super) struct LiquidationGuard {
    prices: HashMap<InstrumentId, Decimal>,
    marks: HashMap<InstrumentId, (Decimal, u64)>,
    blocked: HashMap<InstrumentId, Block>,
    // A clearinghouse update is independent of the public mark stream.
    snapshot_ns: HashMap<InstrumentId, u64>,
    // Conservative minimum. A newer mark can only delay the next full check.
    next_expiry_ns: Option<u64>,
}

enum Block {
    MissingPrice,
    StaleMark,
    InsideBuffer,
}

impl LiquidationGuard {
    pub(super) fn clear(&self) -> bool {
        self.blocked.is_empty()
    }

    pub(super) fn check(&self) -> Result<(), CommandError> {
        if let Some((id, block)) = self.blocked.iter().next() {
            return Err(match block {
                Block::MissingPrice => rerr(
                    "liquidation_price_unavailable",
                    format!("Missing mark or liquidation price for {id}"),
                ),
                Block::StaleMark => rerr(
                    "liquidation_mark_stale",
                    format!("Stale liquidation reference mark for {id}"),
                ),
                Block::InsideBuffer => rerr(
                    "liquidation_buffer_breached",
                    format!("Position {id} is inside the configured liquidation buffer"),
                ),
            });
        }
        Ok(())
    }

    fn evaluate(
        &mut self,
        id: InstrumentId,
        qty: Decimal,
        minimum: Option<u32>,
        freshness: Option<(u64, u64)>,
    ) {
        self.blocked.remove(&id);
        let Some(bps) = minimum.filter(|_| !qty.is_zero()) else {
            return;
        };
        let Some((&(mark, timestamp), &liquidation)) = self
            .marks
            .get(&id)
            .zip(self.prices.get(&id))
            .filter(|((mark, _), liquidation)| {
                *mark > Decimal::ZERO && **liquidation > Decimal::ZERO
            })
        else {
            self.blocked.insert(id, Block::MissingPrice);
            return;
        };
        if let Some((now, budget)) = freshness {
            let expiry = timestamp.saturating_add(budget);
            if timestamp == 0 || timestamp > now || now > expiry {
                self.blocked.insert(id, Block::StaleMark);
                return;
            }
            self.next_expiry_ns = Some(self.next_expiry_ns.map_or(expiry, |old| old.min(expiry)));
        }
        // Compare exact products. Equality is allowed, and a crossed
        // liquidation price gives a negative distance in either direction.
        let distance = if qty > Decimal::ZERO {
            mark - liquidation
        } else {
            liquidation - mark
        };
        let safe = distance
            .checked_mul(Decimal::from(BPS_DENOMINATOR))
            .zip(mark.checked_mul(Decimal::from(bps)))
            .is_some_and(|(available, required)| available >= required);
        if !safe {
            self.blocked.insert(id, Block::InsideBuffer);
        }
    }
}

fn live_now_ns() -> u64 {
    nautilus_core::time::get_atomic_clock_realtime()
        .get_time_ns()
        .as_u64()
}

impl GateInner {
    // A live venue registers its opening lease. Simulated runs use event time
    // and must never compare historical timestamps to the wall clock.
    fn liquidation_freshness(&self) -> Option<(u64, u64)> {
        if self.opening_gates.is_empty() || self.config.min_liquidation_buffer_bps.is_none() {
            return None;
        }
        self.price_freshness_budget.map(|budget| {
            (
                live_now_ns(),
                budget.as_nanos().min(u64::MAX as u128) as u64,
            )
        })
    }

    fn sync_liquidation_transition(&mut self, was_clear: bool) {
        if was_clear == self.liquidation.clear() {
            return;
        }
        if was_clear {
            // Revoking the live lease also invalidates queued simulated intents.
            self.invalidate_openings();
        }
        self.sync_gates();
    }

    pub(super) fn refresh_liquidation_buffer(&mut self) {
        let was_clear = self.liquidation.clear();
        self.liquidation.blocked.clear();
        self.liquidation.next_expiry_ns = None;
        if let Some(min) = self.config.min_liquidation_buffer_bps {
            let freshness = self.liquidation_freshness();
            for (&id, &qty) in &self.ledger.net_position_qty {
                self.liquidation.evaluate(id, qty, Some(min), freshness);
            }
        }
        self.sync_liquidation_transition(was_clear);
    }

    pub(super) fn reset_liquidation_snapshot(
        &mut self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        cache: Option<&Cache>,
    ) {
        // A reset read may still be revoked. Its marks and private-stream
        // floors belong to its positions, not to the active account.
        let mut snapshot = LiquidationGuard::default();
        for &(id, qty, px) in positions {
            if qty.is_zero() {
                continue;
            }
            let mark = match cache {
                Some(cache) => cache
                    .mark_price(&id)
                    .map(|m| (m.value.as_decimal(), m.ts_event.as_u64())),
                None => Some((px, 0)),
            };
            if let Some(mark) = mark {
                snapshot.marks.insert(id, mark);
            }
            if let Some(candidate) = &self.ledger.reset_candidate {
                let floor = candidate.sample_ms.saturating_mul(1_000_000);
                snapshot.snapshot_ns.insert(id, floor);
                if let Some(&newer) = self.liquidation.snapshot_ns.get(&id)
                    && newer > floor
                    && self.ledger.net_position_qty.get(&id) == Some(&qty)
                {
                    snapshot.snapshot_ns.insert(id, newer);
                    if let Some(&price) = self.liquidation.prices.get(&id) {
                        snapshot.prices.insert(id, price);
                    }
                }
                if let Some(&(value, ts)) = self.liquidation.marks.get(&id)
                    && mark.is_none_or(|(_, time)| time < ts)
                {
                    snapshot.marks.insert(id, (value, ts));
                }
            }
        }
        if let Some(candidate) = &mut self.ledger.reset_candidate {
            candidate.liquidation = snapshot;
            return;
        }
        self.install_liquidation_snapshot(snapshot);
    }

    pub(super) fn install_liquidation_snapshot(&mut self, snapshot: LiquidationGuard) {
        // Keep the previous block set until the transition has been checked.
        self.liquidation.prices = snapshot.prices;
        self.liquidation.marks = snapshot.marks;
        self.liquidation.snapshot_ns = snapshot.snapshot_ns;
        self.refresh_liquidation_buffer();
    }
}

impl LiquidationGuard {
    fn update_private(&mut self, id: InstrumentId, price: Decimal, mark: Decimal, ts: u64) -> bool {
        if self.snapshot_ns.get(&id).is_some_and(|prev| ts < *prev) {
            return false;
        }
        self.snapshot_ns.insert(id, ts);
        if price > Decimal::ZERO {
            self.prices.insert(id, price);
        } else {
            self.prices.remove(&id);
        }
        if self.marks.get(&id).is_none_or(|(_, prev)| *prev <= ts) {
            self.marks.insert(id, (mark, ts));
        }
        true
    }
}

impl GateInner {
    pub(super) fn liquidation_quantity_changed(&mut self, id: InstrumentId, qty: Decimal) {
        let was_clear = self.liquidation.clear();
        self.liquidation.prices.remove(&id);
        if qty.is_zero() {
            self.liquidation.marks.remove(&id);
        }
        let freshness = self.liquidation_freshness();
        self.liquidation
            .evaluate(id, qty, self.config.min_liquidation_buffer_bps, freshness);
        self.sync_liquidation_transition(was_clear);
    }

    pub(super) fn liquidation_mark(&mut self, id: InstrumentId, mark: Decimal, ts_ns: u64) {
        if let Some(&qty) = self.ledger.net_position_qty.get(&id)
            && self
                .liquidation
                .marks
                .get(&id)
                .is_none_or(|(_, ts)| *ts <= ts_ns)
        {
            let was_clear = self.liquidation.clear();
            self.liquidation.marks.insert(id, (mark, ts_ns));
            let freshness = self.liquidation_freshness();
            self.liquidation
                .evaluate(id, qty, self.config.min_liquidation_buffer_bps, freshness);
            self.sync_liquidation_transition(was_clear);
        }
    }
}

impl VeloRiskGuard {
    // Most admissions just compare the earliest known deadline. Rebuild the
    // deadline only on expiry, not on every order or quote.
    pub(super) fn expire_liquidation_marks(&self, inner: &mut GateInner) {
        if inner
            .liquidation
            .next_expiry_ns
            .is_some_and(|t| live_now_ns() > t)
        {
            let clear = inner.liquidation.clear();
            inner.refresh_liquidation_buffer();
            if clear != inner.liquidation.clear() {
                self.publish_change();
            }
        }
    }

    /// Watchdog for unsent orders when neither market data nor orders arrive.
    pub fn refresh_liquidation_freshness(&self) {
        self.expire_liquidation_marks(&mut self.inner.lock().unwrap());
    }

    /// Replace all DEXes after account verification. Earlier private updates
    /// cannot replace the verified liquidation price, even if size is unchanged.
    pub fn set_liquidation_prices(&self, prices: HashMap<InstrumentId, Decimal>) {
        self.set_liquidation_prices_with_times(prices, &HashMap::new());
    }

    /// The clearinghouse time can raise the account floor for a market's
    /// liquidation price, including when the verified price is missing.
    pub fn set_liquidation_prices_with_times(
        &self,
        prices: HashMap<InstrumentId, Decimal>,
        times_ns: &HashMap<InstrumentId, u64>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let GateInner {
            ledger,
            liquidation,
            ..
        } = &mut *inner;
        let pending = ledger.pending_reset();
        let (snapshot, sample_ms) = if pending {
            // The host also calls the setter after a conflicting cash read.
            // Without a matching candidate there is nothing to publish.
            let Some(candidate) = &mut ledger.reset_candidate else {
                return;
            };
            (&mut candidate.liquidation, candidate.sample_ms)
        } else {
            // A private report can arrive between position sync and this setter.
            liquidation
                .snapshot_ns
                .retain(|id, _| ledger.net_position_qty.contains_key(id));
            for &id in ledger.net_position_qty.keys() {
                liquidation.snapshot_ns.entry(id).or_default();
            }
            (liquidation, ledger.account_sample_ms)
        };
        let floor = sample_ms.saturating_mul(1_000_000);
        for (&id, stamp) in &mut snapshot.snapshot_ns {
            let time = times_ns.get(&id).copied().unwrap_or_default().max(floor);
            // An untimed simulation snapshot still replaces the full price set.
            if (pending || time != 0) && *stamp > time {
                continue;
            }
            *stamp = time;
            if let Some(&price) = prices.get(&id) {
                snapshot.prices.insert(id, price);
            } else {
                snapshot.prices.remove(&id);
            }
        }
        if !pending {
            inner.refresh_liquidation_buffer();
            self.publish_change();
        }
    }

    /// One atomic private-stream update. Preserve marks from a newer public
    /// event, and never touch other DEXes absent from this partial image.
    pub fn update_liquidation_snapshot(
        &self,
        prices: HashMap<InstrumentId, Decimal>,
        marks: HashMap<InstrumentId, Decimal>,
        ts_ns: u64,
    ) {
        if ts_ns == 0 || prices.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        let mut changed = false;
        for (id, price) in prices {
            let mark = marks.get(&id).copied().unwrap_or_default();
            if let Some(candidate) = &mut inner.ledger.reset_candidate
                && candidate.liquidation.snapshot_ns.contains_key(&id)
            {
                candidate.liquidation.update_private(id, price, mark, ts_ns);
            }
            if inner.ledger.net_position_qty.contains_key(&id) {
                changed |= inner.liquidation.update_private(id, price, mark, ts_ns);
            }
        }
        if changed {
            inner.refresh_liquidation_buffer();
            self.publish_change();
        }
    }
}
