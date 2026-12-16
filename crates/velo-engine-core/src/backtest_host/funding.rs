//! Hourly funding is a venue event. The portfolio's account remains the only
//! balance authority. The order journal supplies attribution, never exposure.
use super::*;
use anyhow::{Context, Result, ensure};
use nautilus_common::cache::Cache;
use nautilus_model::{
    accounts::AccountAny,
    data::{FundingRateUpdate, MarkPriceUpdate},
    types::Price,
};
use serde_json::{Value, json};

pub const HOUR_MS: u64 = 3_600_000;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Settlement {
    pub event_ms: u64,
    pub hourly_rate: Option<Decimal>,
    pub oracle_price: Option<Decimal>,
    pub evidence: Value,
}

/// Hyperliquid settles the venue together. Only the clock is shared. A rate
/// or a price always belongs to exactly one instrument and one period.
#[derive(Clone, Debug, Default)]
pub struct FundingPlan {
    times: BTreeMap<(u64, Venue), u64>,
    periods: BTreeMap<(u64, InstrumentId), Settlement>,
}

impl FundingPlan {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.times.is_empty() && self.periods.is_empty()
    }

    pub fn event_time(&self, venue: Venue, period_ms: u64) -> Option<u64> {
        self.times.get(&(period_ms, venue)).copied()
    }

    /// Record a verified exchange event, including an event proving that a
    /// period settles outside the window. Never infer this from an index alone.
    pub fn record_time(&mut self, venue: Venue, event_ms: u64) -> Result<()> {
        let period = event_ms / HOUR_MS * HOUR_MS;
        let time = self.times.entry((period, venue)).or_insert(event_ms);
        ensure!(
            *time == event_ms,
            "conflicting funding event times for {venue} period {period}: {time} and {event_ms}"
        );
        Ok(())
    }

    pub fn insert(&mut self, id: InstrumentId, row: Settlement) -> Result<()> {
        let period_ms = row.event_ms / HOUR_MS * HOUR_MS;
        ensure!(
            row.hourly_rate.is_some() || row.oracle_price.is_some(),
            "missing funding evidence for {id} period {period_ms}"
        );
        ensure!(
            row.oracle_price.is_none_or(|p| p > Decimal::ZERO),
            "invalid settlement price"
        );
        self.record_time(id.venue, row.event_ms)?;
        match self.periods.entry((period_ms, id)) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(row);
            }
            std::collections::btree_map::Entry::Occupied(slot) => {
                ensure!(
                    slot.get() == &row,
                    "conflicting funding for {id} period {period_ms}"
                );
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct Costs {
    pub signed_base_qty: Decimal,
    pub fees: Decimal,
    pub funding_cashflow: Decimal,
}

/// Projections of the same entries, never inputs to the account balance.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct Attribution {
    pub by_instrument: BTreeMap<InstrumentId, Costs>,
    pub by_binding: BTreeMap<String, BTreeMap<InstrumentId, Costs>>,
    pub account_residual: Decimal,
}

#[derive(Default)]
pub(super) struct Journal {
    pub events: Vec<Value>,
    pub attribution: Attribution,
}

impl Journal {
    pub fn fill(&mut self, id: InstrumentId, owner: String, qty: Decimal, fee: Decimal) {
        let a = &mut self.attribution;
        for costs in [
            a.by_instrument.entry(id).or_default(),
            a.by_binding
                .entry(owner)
                .or_default()
                .entry(id)
                .or_default(),
        ] {
            costs.signed_base_qty = (costs.signed_base_qty + qty).normalize();
            costs.fees = (costs.fees + fee).normalize();
        }
    }

    fn owner(&self, id: InstrumentId, qty: Decimal) -> Option<String> {
        let mut owners = self
            .attribution
            .by_binding
            .iter()
            .filter_map(|(key, positions)| {
                let pos = positions.get(&id)?.signed_base_qty;
                (!pos.is_zero()).then_some((key, pos))
            });
        let (key, attributed) = owners.next()?;
        (owners.next().is_none() && attributed == qty).then(|| key.clone())
    }

    fn funding(&mut self, id: InstrumentId, owner: Option<String>, flow: Decimal, entry: Value) {
        let a = &mut self.attribution;
        a.by_instrument.entry(id).or_default().funding_cashflow += flow;
        if let Some(key) = owner {
            a.by_binding
                .entry(key)
                .or_default()
                .entry(id)
                .or_default()
                .funding_cashflow += flow;
        } else {
            a.account_residual += flow;
        }
        self.events.push(entry);
    }
}

pub(super) struct FundingClock {
    venue: Venue,
    cache: Rc<RefCell<Cache>>,
    plan: FundingPlan,
    instruments: Vec<InstrumentId>,
    next_ms: Cell<u64>,
    emitted_mf_ms: Cell<Option<u64>>,
    end_ms: u64,
    pub disabled: bool,
    pub total: Cell<Decimal>,
    pub journal: Rc<RefCell<Journal>>,
}

impl FundingClock {
    pub fn new(
        engine: &BacktestEngine,
        cfg: &BacktestRunConfig,
        source: &dyn BacktestDataSource,
    ) -> Result<Self> {
        let plan = match cfg.mode {
            BacktestRunMode::Batch { .. } => source.funding()?,
            BacktestRunMode::Replay { .. } => source.funding()?.filter(|p| !p.is_empty()),
        };
        let mut instruments: Vec<_> = source.instruments().iter().map(Instrument::id).collect();
        instruments.sort_unstable_by_key(ToString::to_string);
        instruments.dedup();
        let end_ms = if plan.is_some() { cfg.to_ms } else { 0 };
        Ok(Self {
            disabled: matches!(cfg.mode, BacktestRunMode::Batch { .. }) && plan.is_none(),
            venue: cfg.venue,
            cache: engine.kernel().cache.clone(),
            plan: plan.unwrap_or_default(),
            instruments,
            next_ms: Cell::new(cfg.from_ms),
            emitted_mf_ms: Cell::new(None),
            end_ms,
            total: Cell::new(Decimal::ZERO),
            journal: Rc::default(),
        })
    }

    /// Publishes historical mark-price & funding-rate updates from the `FundingPlan`
    /// onto Nautilus `msgbus` so strategies subscribed to `on_mark_funding` work identically
    /// in Backtest, Replay, Paper, and Live.
    fn emit_mark_funding_through(&self, through_ms: u64) {
        if self.plan.periods.is_empty() {
            return;
        }
        let prev = self.emitted_mf_ms.get();
        let mut to_emit = Vec::new();
        let mut max_ms = prev.unwrap_or(0);
        for (&(_, id), row) in &self.plan.periods {
            if row.event_ms > through_ms || row.event_ms >= self.end_ms {
                continue;
            }
            if prev.is_some_and(|p| row.event_ms <= p) {
                continue;
            }
            max_ms = max_ms.max(row.event_ms);
            to_emit.push((id, row.event_ms, row.oracle_price, row.hourly_rate));
        }
        if to_emit.is_empty() {
            return;
        }
        self.emitted_mf_ms.set(Some(max_ms));
        for (id, event_ms, oracle_px, hourly_rate) in to_emit {
            let Ok(ms_i64) = i64::try_from(event_ms) else {
                continue;
            };
            let Some(ts) = UnixNanos::from_millis_checked(ms_i64) else {
                continue;
            };
            if let Some(px) = oracle_px {
                let dp = self
                    .cache
                    .borrow()
                    .instrument(&id)
                    .map(Instrument::price_precision);
                if let Some(dp) = dp
                    && let Ok(price) = Price::from_decimal_dp(px, dp)
                {
                    let topic = msgbus::switchboard::get_mark_price_topic(id);
                    msgbus::publish_mark_price(topic, &MarkPriceUpdate::new(id, price, ts, ts));
                }
            }
            if let Some(rate) = hourly_rate {
                let next_ns = i64::try_from(event_ms.saturating_add(HOUR_MS))
                    .ok()
                    .and_then(UnixNanos::from_millis_checked);
                let topic = msgbus::switchboard::get_funding_rate_topic(id);
                msgbus::publish_funding_rate(
                    topic,
                    &FundingRateUpdate::new(id, rate, Some(60), next_ns, ts, ts),
                );
            }
        }
    }

    /// Each call drains whole timestamp groups and retains a cursor across
    /// engine chunks. A market gap needs no fabricated quote or strategy tick.
    pub fn advance(&self, sampler: &PortfolioSampler, through_ms: u64) -> Result<()> {
        self.emit_mark_funding_through(through_ms);
        while self.next_ms.get() < self.end_ms && self.next_ms.get() <= through_ms {
            let cursor = self.next_ms.get();
            // A sparse stream may start years after the requested lower
            // bound. Nothing can fill in this gap without a market frame.
            if through_ms - cursor >= HOUR_MS
                && self
                    .cache
                    .borrow()
                    .positions_open_count(None, None, None, None, None)
                    == 0
            {
                self.next_ms.set(through_ms.saturating_add(1));
                break;
            }
            let period = cursor / HOUR_MS * HOUR_MS;
            let following = period.saturating_add(HOUR_MS);
            let Some(next) = self.plan.event_time(self.venue, period) else {
                // Neither the nominal hour nor opening a window partway
                // through it proves settlement. Check the actual position
                // for every interval still possible, including through EOF.
                // The epoch has no preceding hour to settle.
                if period > 0 {
                    let cache = self.cache.borrow();
                    for &id in &self.instruments {
                        ensure!(
                            self.net_qty(&cache, id).is_zero(),
                            "missing funding event time for {id} period {period} with open exposure"
                        );
                    }
                    self.next_ms
                        .set(following.min(through_ms.saturating_add(1)));
                } else {
                    self.next_ms.set(following);
                }
                continue;
            };
            if next < cursor || next >= self.end_ms {
                self.next_ms.set(following);
                continue;
            }
            if next > through_ms {
                self.next_ms.set(next);
                continue;
            }
            let ts = UnixNanos::from_millis_checked(next.try_into()?)
                .context("funding timestamp overflow")?;
            let mut entries = vec![];
            let mut amount = Decimal::ZERO;
            {
                let cache = self.cache.borrow();
                for &id in &self.instruments {
                    let qty = self.net_qty(&cache, id);
                    if qty.is_zero() {
                        continue;
                    }
                    let row = self.plan.periods.get(&(period, id));
                    let instrument = cache
                        .instrument(&id)
                        .context("unknown funding instrument")?;
                    ensure!(
                        matches!(instrument, InstrumentAny::CryptoPerpetual(_))
                            && !instrument.is_inverse()
                            && instrument.settlement_currency() == Currency::USDC()
                            && instrument.quote_currency() == Currency::USDC(),
                        "funding requires a linear USDC perpetual for {id}"
                    );
                    let rate = row.and_then(|r| r.hourly_rate).with_context(|| {
                        format!("missing fundingHistory rate for {id} period {period}")
                    })?;
                    let price = row.and_then(|r| r.oracle_price).with_context(|| {
                        format!("missing funding settlement oracle for {id} period {period}")
                    })?;
                    let flow = cashflow(qty, price, rate)?;
                    let journal = self.journal.borrow();
                    let owner = journal.owner(id, qty);
                    let entry = json!({"time_ns":ts.as_u64(),"event":"Funding","instrument":id,
                        "venue":self.venue,"period_ms":period,"signed_base_qty":qty.normalize(),
                        "settlement":row,"cashflow":flow,"currency":"USDC","binding_id":owner,
                        "account_residual":if owner.is_none(){flow}else{Decimal::ZERO}});
                    entries.push((id, owner, flow, entry));
                    amount = amount.checked_add(flow).context("funding group overflow")?;
                }
            }
            if !entries.is_empty() {
                sampler.begin_timestamp(ts);
                let total = self
                    .total
                    .get()
                    .checked_add(amount)
                    .context("funding total overflow")?;
                self.post(ts, amount)?;
                self.total.set(total);
                let mut journal = self.journal.borrow_mut();
                for (id, owner, flow, entry) in entries {
                    journal.funding(id, owner, flow, entry);
                }
            }
            self.next_ms.set(following);
        }
        Ok(())
    }

    fn net_qty(&self, cache: &Cache, id: InstrumentId) -> Decimal {
        cache
            .positions_open(Some(&self.venue), Some(&id), None, None, None)
            .iter()
            .map(|p| p.signed_qty)
            .sum()
    }

    fn post(&self, ts: UnixNanos, amount: Decimal) -> Result<()> {
        let currency = Currency::USDC();
        let adjustment = Money::from_decimal_exact(amount, currency)?;
        // As in SimulatedExchange, carry *both* sets of margin locks when
        // replacing an account state. Publish once, after validating every leg.
        let (event, expected) = {
            let cache = self.cache.borrow();
            let account = cache
                .account_for_venue(&self.venue)
                .context("missing funding account")?;
            let AccountAny::Margin(margin) = &*account else {
                anyhow::bail!("funding requires margin account")
            };
            let balance = account
                .balance(Some(currency))
                .context("missing funding USDC balance")?;
            let total = balance
                .total
                .checked_add(adjustment)
                .context("funding balance overflow")?;
            let updated = margin.balance_locking_margins(total);
            let margins = margin
                .margins
                .values()
                .chain(margin.account_margins.values())
                .copied()
                .collect();
            let event = AccountState::new(
                account.id(),
                account.account_type(),
                vec![updated],
                margins,
                true,
                nautilus_core::UUID4::new(),
                ts,
                ts,
                account.base_currency(),
            );
            (event, updated)
        };
        msgbus::send_account_state(
            msgbus::MessagingSwitchboard::portfolio_update_account(),
            &event,
        );
        ensure!(
            self.cache
                .borrow()
                .account_for_venue(&self.venue)
                .filter(|a| a.last_event().is_some_and(|e| e.event_id == event.event_id))
                .and_then(|a| a.balance(Some(currency)).copied())
                == Some(expected),
            "funding account update failed"
        );
        Ok(())
    }
}

fn cashflow(qty: Decimal, price: Decimal, rate: Decimal) -> Result<Decimal> {
    let raw = (-qty)
        .checked_mul(price)
        .and_then(|n| n.checked_mul(rate))
        .context("funding decimal overflow")?;
    // Quantize just once at the same accounting precision as fill commissions.
    Ok(Money::from_decimal(raw, Currency::USDC())?
        .as_decimal()
        .normalize())
}
