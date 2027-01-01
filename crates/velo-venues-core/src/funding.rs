// SPDX-License-Identifier: LGPL-3.0-or-later
//! Hourly funding is a venue event. The portfolio's account remains the only
//! balance authority. The order journal supplies attribution, never exposure.
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use anyhow::{Context, Result, ensure};
use nautilus_backtest::modules::{
    AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleResult,
};
use nautilus_common::{cache::Cache, msgbus};
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::{Account, AccountAny},
    data::{Data, FundingRateUpdate, HasTsInit, IndexPriceUpdate, MarkPriceUpdate},
    events::AccountState,
    identifiers::{AccountId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money, Price},
};
use rust_decimal::Decimal;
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
    periods: BTreeMap<(u64, InstrumentId), PlannedSettlement>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PlannedSettlement {
    row: Settlement,
    // Observation only. Keep the public accounting input source-compatible.
    mark_price: Option<Decimal>,
    visible_ms: u64,
    rate_visible_ms: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MarkPriceSource {
    Independent,
    OracleFallback,
    Mixed,
}

impl FundingPlan {
    /// Describe verified prices even when no position generated a journal entry.
    #[must_use]
    pub fn mark_price_source(&self) -> Option<MarkPriceSource> {
        let mut prices = self
            .periods
            .values()
            .filter(|p| p.row.oracle_price.is_some());
        let independent = prices.next()?.mark_price.is_some();
        Some(if prices.any(|p| p.mark_price.is_some() != independent) {
            MarkPriceSource::Mixed
        } else if independent {
            MarkPriceSource::Independent
        } else {
            MarkPriceSource::OracleFallback
        })
    }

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
        let event_ms = row.event_ms;
        self.insert_with_visibility(id, row, event_ms, event_ms)
    }

    pub fn insert_with_visibility(
        &mut self,
        id: InstrumentId,
        row: Settlement,
        visible_ms: u64,
        rate_visible_ms: u64,
    ) -> Result<()> {
        self.insert_with_mark(id, row, None, visible_ms, rate_visible_ms)
    }

    pub fn insert_with_mark(
        &mut self,
        id: InstrumentId,
        row: Settlement,
        mark_price: Option<Decimal>,
        visible_ms: u64,
        rate_visible_ms: u64,
    ) -> Result<()> {
        ensure!(
            visible_ms.min(rate_visible_ms) >= row.event_ms
                && visible_ms.max(rate_visible_ms) <= u64::MAX / 1_000_000,
            "invalid funding visibility time"
        );
        let period_ms = row.event_ms / HOUR_MS * HOUR_MS;
        ensure!(
            row.hourly_rate.is_some() || row.oracle_price.is_some(),
            "missing funding evidence for {id} period {period_ms}"
        );
        ensure!(
            row.oracle_price.is_none_or(|p| p > Decimal::ZERO),
            "invalid settlement price"
        );
        ensure!(
            mark_price.is_none_or(|p| p > Decimal::ZERO && row.oracle_price.is_some()),
            "invalid funding mark price or missing oracle"
        );
        self.record_time(id.venue, row.event_ms)?;
        let row = PlannedSettlement {
            row,
            mark_price,
            visible_ms,
            rate_visible_ms,
        };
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
pub struct Journal {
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

/// Verified, finite interval. Market notifications alone never authorize a debit.
#[derive(Clone, Debug)]
pub struct FundingWindow {
    pub from_ms: u64,
    pub to_ms: u64,
    pub plan: FundingPlan,
}

#[derive(Clone, Copy)]
enum FundingNotice {
    Prices {
        index: Decimal,
        mark: Decimal,
        paired_rate: bool,
    },
    Rate {
        rate: Decimal,
        event_ms: u64,
    },
}
type FundingEntry = (InstrumentId, Option<String>, Decimal, Value);
struct PendingFunding {
    ts: UnixNanos,
    amount: Money,
    entries: Vec<FundingEntry>,
}

pub struct FundingClock {
    venue: Venue,
    cache: Rc<RefCell<Cache>>,
    plan: FundingPlan,
    instruments: Vec<InstrumentId>,
    next_ms: Cell<u64>,
    notifications: Vec<(u64, InstrumentId, FundingNotice)>,
    emitted: Cell<usize>,
    paired_mark: Rc<Cell<bool>>,
    pending: RefCell<Vec<PendingFunding>>,
    failed: Cell<bool>,
    account: Option<AccountId>,
    end_ms: u64,
    pub disabled: bool,
    pub total: Cell<Decimal>,
    journal: Rc<RefCell<Journal>>,
}

impl FundingClock {
    /// Backtests use the configured instruments. Only an explicit `None` disables funding.
    #[must_use]
    pub fn backtest(
        cache: Rc<RefCell<Cache>>,
        venue: Venue,
        instruments: Vec<InstrumentId>,
        from_ms: u64,
        to_ms: u64,
        plan: Option<FundingPlan>,
    ) -> Self {
        Self::for_window(cache, venue, None, instruments, from_ms, to_ms, plan)
    }

    /// The host records fills here so funding can be attributed to the same bindings.
    #[must_use]
    pub fn journal(&self) -> Rc<RefCell<Journal>> {
        Rc::clone(&self.journal)
    }

    pub fn paper(
        cache: Rc<RefCell<Cache>>,
        venue: Venue,
        account: AccountId,
        window: FundingWindow,
    ) -> Result<Self> {
        ensure!(
            window.from_ms < window.to_ms && !window.plan.is_empty(),
            "Missing paper funding settlement window"
        );
        ensure!(
            window.to_ms <= u64::MAX / 1_000_000,
            "Paper funding window overflows nanoseconds"
        );
        Ok(Self::for_window(
            cache,
            venue,
            Some(account),
            vec![],
            window.from_ms,
            window.to_ms,
            Some(window.plan),
        ))
    }

    fn for_window(
        cache: Rc<RefCell<Cache>>,
        venue: Venue,
        account: Option<AccountId>,
        mut instruments: Vec<InstrumentId>,
        from_ms: u64,
        to_ms: u64,
        plan: Option<FundingPlan>,
    ) -> Self {
        instruments.sort_unstable();
        instruments.dedup();
        let disabled = plan.is_none();
        let plan = plan.unwrap_or_default();
        let mut notifications = Vec::new();
        for (&(_, id), entry) in &plan.periods {
            // The venue clock can be shared by a larger plan. Observations
            // belong only to the instruments selected for this replay.
            if account.is_some() || id.venue != venue || instruments.binary_search(&id).is_err() {
                continue;
            }
            if let Some(index) = entry.row.oracle_price
                && (from_ms..to_ms).contains(&entry.visible_ms)
            {
                notifications.push((
                    entry.visible_ms,
                    id,
                    FundingNotice::Prices {
                        index,
                        mark: entry.mark_price.unwrap_or(index),
                        // A delayed rate from another period may share this timestamp.
                        paired_rate: entry.row.hourly_rate.is_some()
                            && entry.rate_visible_ms == entry.visible_ms,
                    },
                ));
            }
            if let Some(rate) = entry.row.hourly_rate
                && (from_ms..to_ms).contains(&entry.rate_visible_ms)
            {
                notifications.push((
                    entry.rate_visible_ms,
                    id,
                    FundingNotice::Rate {
                        rate,
                        event_ms: entry.row.event_ms,
                    },
                ));
            }
        }
        // Stable for equal times: the mark precedes its rate, older periods first.
        notifications.sort_by_key(|&(ts, id, _)| (ts, id));
        Self {
            venue,
            cache,
            plan,
            instruments,
            account,
            disabled,
            notifications,
            next_ms: Cell::new(from_ms),
            emitted: Cell::new(0),
            paired_mark: Rc::default(),
            pending: RefCell::default(),
            failed: Cell::new(false),
            end_ms: if disabled { 0 } else { to_ms },
            total: Cell::new(Decimal::ZERO),
            journal: Rc::default(),
        }
    }

    /// Boundaries the replay host must visit even when there are no market
    /// frames (a native bar timer may fire in the middle of such a gap).
    pub fn replay_boundaries(&self) -> std::collections::BTreeSet<u64> {
        self.plan
            .times
            .iter()
            .filter_map(|(&(_, venue), &ts)| {
                (venue == self.venue && (self.next_ms.get()..self.end_ms).contains(&ts))
                    .then_some(ts)
            })
            .chain(self.notifications.iter().map(|&(ts, _, _)| ts))
            .collect()
    }

    /// Suppress intermediate callbacks while the bridge updates both prices
    /// and, when simultaneously visible, the rate.
    pub fn paired_mark(&self) -> Rc<Cell<bool>> {
        self.paired_mark.clone()
    }

    /// Wake for an official event, a missing-evidence boundary, or expiry.
    pub fn next_wakeup_ms(&self, now_ms: u64) -> Option<u64> {
        if self.failed.get() || now_ms >= self.end_ms {
            return None;
        }
        let period = now_ms / HOUR_MS * HOUR_MS;
        let due = self
            .plan
            .event_time(self.venue, period)
            .filter(|t| *t > now_ms)
            .unwrap_or_else(|| period.saturating_add(HOUR_MS));
        Some(due.min(self.end_ms))
    }

    pub fn advance_paper(&self, through: UnixNanos) -> Result<()> {
        ensure!(self.account.is_some(), "Expected a paper funding account");
        self.settle_through(through.as_millis(), |_| {})?;
        ensure!(
            through.as_millis() < self.end_ms,
            "Paper funding evidence expired"
        );
        Ok(())
    }

    // Index once. Publishing mark/rate notifications does not touch balances.
    fn emit_mark_funding_through(&self, through_ms: u64) -> Result<()> {
        while let Some(&(visible_ms, id, notice)) = self.notifications.get(self.emitted.get()) {
            if visible_ms > through_ms {
                break;
            }
            let (sz, dp) = {
                let cache = self.cache.borrow();
                let instrument = cache
                    .instrument(&id)
                    .context("unknown funding instrument")?;
                (instrument.size_precision(), instrument.price_precision())
            };

            // The strategy bridge uses ts_event for decision time. Neither
            // timestamp may backdate a decision to the exchange settlement.
            let ts = UnixNanos::from(visible_ms * 1_000_000);
            match notice {
                FundingNotice::Prices {
                    index,
                    mark,
                    paired_rate,
                } => {
                    // Direct plans bypass the catalog. Price conversion can
                    // round, so validate the entire pair before publishing.
                    let exact = |value, field| -> Result<Price> {
                        ensure!(
                            crate::valid_perp_price(value, sz),
                            "invalid funding {field} price for {id}"
                        );
                        let price = Price::from_decimal_dp(value, dp)?;
                        ensure!(
                            price.as_decimal() == value,
                            "inexact funding {field} price for {id}"
                        );
                        Ok(price)
                    };
                    let index = exact(index, "oracle")?;
                    let mark = exact(mark, "mark")?;
                    self.emitted.set(self.emitted.get() + 1);
                    self.paired_mark.set(true);
                    msgbus::publish_index_price(
                        msgbus::switchboard::get_index_price_topic(id),
                        &IndexPriceUpdate::new(id, index, ts, ts),
                    );
                    self.paired_mark.set(paired_rate);
                    msgbus::publish_mark_price(
                        msgbus::switchboard::get_mark_price_topic(id),
                        &MarkPriceUpdate::new(id, mark, ts, ts),
                    );
                    self.paired_mark.set(false);
                }
                FundingNotice::Rate { rate, event_ms } => {
                    self.emitted.set(self.emitted.get() + 1);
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
        Ok(())
    }

    /// Each call drains whole timestamp groups and retains a cursor across
    /// engine chunks. A market gap needs no fabricated quote or strategy tick.
    pub fn advance_backtest(&self, through_ms: u64, before: impl FnMut(UnixNanos)) -> Result<()> {
        ensure!(self.account.is_none(), "Expected a backtest funding clock");
        self.settle_through(through_ms, before)?;
        self.emit_mark_funding_through(through_ms)
    }

    // Nautilus processes venue modules after matching. A funding boundary
    // preceding the next frame must be applied before its first matching pass.
    fn settle_through(&self, through_ms: u64, mut before: impl FnMut(UnixNanos)) -> Result<()> {
        let groups = self.prepare(through_ms)?;
        for group in groups {
            // In a market gap publish earlier observations before posting a
            // later period. Equal-time observations see the settled account.
            if self.account.is_none() && group.ts.as_millis() > 0 {
                self.emit_mark_funding_through(group.ts.as_millis() - 1)?;
            }
            before(group.ts);
            let ts = group.ts;
            let amount = group.amount;
            self.pending.borrow_mut().push(group);
            if let Err(error) = self.post(ts, amount) {
                self.failed.set(true);
                return Err(error);
            }
            self.acknowledge(&[AccountAdjustmentOutcome::Applied])?;
        }
        Ok(())
    }

    fn exposed_ids(&self, cache: &Cache) -> std::borrow::Cow<'_, [InstrumentId]> {
        if self.account.is_none() {
            return self.instruments.as_slice().into();
        }
        let mut ids: Vec<_> = cache
            .positions_open_refs(Some(&self.venue), None, None, self.account.as_ref(), None)
            .into_iter()
            .map(|p| p.instrument_id)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids.into()
    }

    fn prepare(&self, through_ms: u64) -> Result<Vec<PendingFunding>> {
        ensure!(
            !self.failed.get() && self.pending.borrow().is_empty(),
            "Unconfirmed funding adjustment"
        );
        let result = self.prepare_groups(through_ms);
        if result.is_err() {
            self.failed.set(true);
        }
        result
    }
    fn prepare_groups(&self, through_ms: u64) -> Result<Vec<PendingFunding>> {
        let mut groups = Vec::new();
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
                    for &id in self.exposed_ids(&cache).iter() {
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
                for &id in self.exposed_ids(&cache).iter() {
                    let qty = self.net_qty(&cache, id);
                    if qty.is_zero() {
                        continue;
                    }
                    let row = self.plan.periods.get(&(period, id)).map(|entry| &entry.row);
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
                groups.push(PendingFunding {
                    ts,
                    amount: Money::from_decimal_exact(amount, Currency::USDC())?,
                    entries,
                });
            }
            self.next_ms.set(following);
        }
        Ok(groups)
    }

    fn net_qty(&self, cache: &Cache, id: InstrumentId) -> Decimal {
        cache
            .positions_open_refs(
                Some(&self.venue),
                Some(&id),
                None,
                self.account.as_ref(),
                None,
            )
            .iter()
            .map(|p| p.signed_decimal_qty())
            .sum()
    }

    fn post(&self, ts: UnixNanos, adjustment: Money) -> Result<()> {
        let currency = Currency::USDC();
        // As in SimulatedExchange, carry *both* sets of margin locks when
        // replacing an account state. Publish once, after validating every leg.
        let (event, expected) = {
            let cache = self.cache.borrow();
            let account = cache
                .account_for_venue(&self.venue)
                .context("missing funding account")?;
            ensure!(
                self.account.is_none_or(|id| id == account.id()),
                "Funding account mismatch"
            );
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

impl SimulationModule for FundingClock {
    fn pre_process(&self, data: &Data) -> Result<()> {
        ensure!(
            !matches!(data, Data::FundingRate(_)),
            "Raw funding feed is not settlement evidence"
        );
        self.settle_through(data.ts_init().as_millis(), |_| {})
    }

    fn process(&self, ts: UnixNanos, ctx: &ExchangeContext) -> Result<SimulationModuleResult> {
        ensure!(ctx.venue == self.venue, "Funding venue mismatch");
        if let Some(account) = self.account {
            ensure!(
                ctx.cache
                    .account_for_venue(&self.venue)
                    .is_some_and(|a| a.id() == account),
                "Funding account mismatch"
            );
        }
        let groups = self.prepare(ts.as_millis())?;
        if groups.is_empty() {
            return Ok(SimulationModuleResult::NotReady);
        }
        let amounts = groups.iter().map(|group| group.amount).collect();
        self.pending.replace(groups);
        Ok(SimulationModuleResult::Completed(amounts))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> Result<()> {
        let groups = self.pending.take();
        self.failed.set(true);
        ensure!(
            !groups.is_empty() && groups.len() == outcomes.len(),
            "Funding receipt count mismatch"
        );
        for (group, outcome) in groups.into_iter().zip(outcomes) {
            ensure!(
                matches!(outcome, AccountAdjustmentOutcome::Applied),
                "Funding adjustment at {} failed: {outcome:?}",
                group.ts
            );
            let total = self
                .total
                .get()
                .checked_add(group.amount.as_decimal())
                .context("funding total overflow")?;
            self.total.set(total);
            let mut journal = self.journal.borrow_mut();
            for (id, owner, flow, entry) in group.entries {
                journal.funding(id, owner, flow, entry);
            }
        }
        self.failed.set(false);
        Ok(())
    }

    fn log_diagnostics(&self) -> Result<()> {
        Ok(())
    }

    fn reset(&self) -> Result<()> {
        ensure!(
            self.pending.borrow().is_empty(),
            "Cannot reset unconfirmed funding"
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder};
    use nautilus_backtest::modules::AccountAdjustmentError;
    use nautilus_common::msgbus::TypedHandler;

    const T: u64 = HOUR_MS + 6;
    type Observations = Rc<RefCell<Vec<(InstrumentId, u64, &'static str, Decimal)>>>;

    fn observe(ids: &[InstrumentId]) -> Observations {
        let events = Observations::default();
        for &id in ids {
            let index = events.clone();
            let mark = events.clone();
            let rate = events.clone();
            msgbus::subscribe_index_prices(
                msgbus::switchboard::get_index_price_topic(id).into(),
                TypedHandler::from(move |e: &IndexPriceUpdate| {
                    index.borrow_mut().push((
                        id,
                        e.ts_event.as_millis(),
                        "index",
                        e.value.as_decimal(),
                    ));
                }),
                None,
            );
            msgbus::subscribe_mark_prices(
                msgbus::switchboard::get_mark_price_topic(id).into(),
                TypedHandler::from(move |e: &MarkPriceUpdate| {
                    mark.borrow_mut().push((
                        id,
                        e.ts_event.as_millis(),
                        "mark",
                        e.value.as_decimal(),
                    ));
                }),
                None,
            );
            msgbus::subscribe_funding_rates(
                msgbus::switchboard::get_funding_rate_topic(id).into(),
                TypedHandler::from(move |e: &FundingRateUpdate| {
                    rate.borrow_mut()
                        .push((id, e.ts_event.as_millis(), "rate", e.rate));
                }),
                None,
            );
        }
        events
    }

    fn settlement(oracle: Decimal) -> Settlement {
        Settlement {
            event_ms: T,
            hourly_rate: Some(Decimal::new(1, 3)),
            oracle_price: Some(oracle),
            evidence: json!({}),
        }
    }

    fn register(cache: &RefCell<Cache>, id: InstrumentId, sz: u8) {
        let decoder = HyperliquidL2ParquetDecoder::perpetual(id, sz).unwrap();
        cache
            .borrow_mut()
            .add_instrument(decoder.instrument().clone())
            .unwrap();
    }

    #[test]
    fn off_grid_native_prices_publish_neither_leg_nor_the_paired_rate() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let cache = Rc::new(RefCell::new(Cache::default()));
        register(&cache, id, 5);
        let seen = observe(&[id]);
        let valid = Decimal::from(51000);
        for bad in [
            Decimal::new(1, 2),
            Decimal::new(123, 2),
            Decimal::new(510001, 1),
        ] {
            for (oracle, mark) in [(valid, bad), (bad, valid)] {
                let mut plan = FundingPlan::default();
                plan.insert_with_mark(id, settlement(oracle), Some(mark), T, T)
                    .unwrap();
                let clock = FundingClock::backtest(
                    cache.clone(),
                    id.venue,
                    vec![id],
                    T - 1,
                    T + 2,
                    Some(plan),
                );
                // Retrying the same boundary must not skip the rejected pair.
                for _ in 0..2 {
                    assert!(clock.advance_backtest(T, |_| {}).is_err());
                    assert!(seen.borrow().is_empty());
                    assert!(clock.journal().borrow().events.is_empty());
                }
            }
        }
    }

    #[test]
    fn only_selected_instruments_publish_and_require_cache_entries() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let cache = Rc::new(RefCell::new(Cache::default()));
        register(&cache, btc, 5);
        let seen = observe(&[btc, eth]);
        let mut plan = FundingPlan::default();
        plan.insert(btc, settlement(51000.into())).unwrap();
        plan.insert(eth, settlement(3100.into())).unwrap();
        let clock = |ids| {
            FundingClock::backtest(
                cache.clone(),
                btc.venue,
                ids,
                T - 1,
                T + 2,
                Some(plan.clone()),
            )
        };
        let rate = Decimal::new(1, 3);
        for cached in [false, true] {
            if cached {
                register(&cache, eth, 4);
            }
            let only_btc = clock(vec![btc]);
            only_btc.advance_backtest(T, |_| {}).unwrap();
            assert!(only_btc.journal().borrow().events.is_empty());
            assert_eq!(
                seen.take(),
                [
                    (btc, T, "index", 51000.into()),
                    (btc, T, "mark", 51000.into()),
                    (btc, T, "rate", rate),
                ]
            );
            if !cached {
                let err = clock(vec![eth]).advance_backtest(T, |_| {}).unwrap_err();
                assert!(err.to_string().contains("unknown funding instrument"));
                assert!(seen.borrow().is_empty());
            }
        }
    }

    #[test]
    fn two_selected_instruments_keep_their_own_visibility_and_price_precision() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let cache = Rc::new(RefCell::new(Cache::default()));
        register(&cache, btc, 5);
        register(&cache, eth, 4);
        let seen = observe(&[btc, eth]);
        let mut plan = FundingPlan::default();
        let mark = Decimal::new(999990, 2);
        let rate = Decimal::new(1, 3);
        plan.insert_with_mark(btc, settlement(51000.into()), Some(mark), T, T + 2)
            .unwrap();
        plan.insert_with_visibility(eth, settlement(3100.into()), T + 3, T + 1)
            .unwrap();
        let clock =
            FundingClock::backtest(cache, btc.venue, vec![eth, btc], T - 1, T + 4, Some(plan));
        for ms in [T - 1, T, T + 1, T + 2, T + 3, T + 3] {
            clock.advance_backtest(ms, |_| {}).unwrap();
            assert!(seen.borrow().iter().all(|(_, ts, _, _)| *ts <= ms));
        }
        assert_eq!(
            seen.take(),
            [
                (btc, T, "index", 51000.into()),
                (btc, T, "mark", mark),
                (eth, T + 1, "rate", rate),
                (btc, T + 2, "rate", rate),
                (eth, T + 3, "index", 3100.into()),
                (eth, T + 3, "mark", 3100.into()),
            ]
        );
        assert!(clock.journal().borrow().events.is_empty());
    }

    #[test]
    fn mark_provenance_depends_on_presence_and_is_part_of_duplicate_identity() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut plan = FundingPlan::default();
        let price = Decimal::from(51000);
        let row = Settlement {
            event_ms: HOUR_MS,
            hourly_rate: Some(Decimal::ZERO),
            oracle_price: Some(price),
            evidence: json!({}),
        };
        for mark in [Decimal::ZERO, -price] {
            assert!(
                plan.insert_with_mark(id, row.clone(), Some(mark), HOUR_MS, HOUR_MS)
                    .is_err()
            );
        }
        assert!(plan.is_empty());
        assert_eq!(plan.mark_price_source(), None);
        plan.insert_with_mark(id, row.clone(), Some(price), HOUR_MS, HOUR_MS)
            .unwrap();
        assert_eq!(plan.mark_price_source(), Some(MarkPriceSource::Independent));
        assert!(plan.insert(id, row.clone()).is_err());
        plan.insert(InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"), row)
            .unwrap();
        assert_eq!(plan.mark_price_source(), Some(MarkPriceSource::Mixed));
    }

    #[test]
    fn paper_expiry_cannot_be_bypassed_by_advancing_as_a_backtest() {
        let venue = Venue::new("HYPERLIQUID");
        let mut plan = FundingPlan::default();
        plan.record_time(venue, HOUR_MS).unwrap();
        let clock = FundingClock::paper(
            Rc::default(),
            venue,
            AccountId::from("HYPERLIQUID-001"),
            FundingWindow {
                from_ms: 0,
                to_ms: HOUR_MS,
                plan,
            },
        )
        .unwrap();
        assert!(clock.advance_backtest(HOUR_MS, |_| {}).is_err());
        assert_eq!(clock.next_ms.get(), 0);
        assert!(
            clock
                .advance_paper(UnixNanos::from_millis(HOUR_MS))
                .is_err()
        );
    }

    fn staged() -> FundingClock {
        let clock = FundingClock::backtest(
            Rc::default(),
            Venue::new("HYPERLIQUID"),
            vec![],
            0,
            HOUR_MS,
            Some(FundingPlan::default()),
        );
        clock.pending.borrow_mut().push(PendingFunding {
            ts: UnixNanos::from(1u64),
            amount: Money::new(-1.0, Currency::USDC()),
            entries: vec![(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                -Decimal::ONE,
                json!({"event":"Funding"}),
            )],
        });
        clock
    }
    #[test]
    fn applied_receipt_commits_once() {
        let clock = staged();
        assert!(clock.prepare(1).is_err());
        assert!(clock.journal.borrow().events.is_empty());
        clock
            .acknowledge(&[AccountAdjustmentOutcome::Applied])
            .unwrap();
        assert!(
            clock
                .acknowledge(&[AccountAdjustmentOutcome::Applied])
                .is_err()
        );
        assert_eq!(clock.total.get(), -Decimal::ONE);
        assert_eq!(clock.journal.borrow().events.len(), 1);
    }
    #[test]
    fn failed_or_absent_receipt_prevents_future_settlements() {
        for outcomes in [
            vec![],
            vec![AccountAdjustmentOutcome::Failed(
                AccountAdjustmentError::MissingBalance(Currency::USDC()),
            )],
        ] {
            let clock = staged();
            assert!(clock.acknowledge(&outcomes).is_err());
            assert!(clock.prepare(1).is_err());
            assert_eq!(clock.total.get(), Decimal::ZERO);
            assert!(clock.journal.borrow().events.is_empty());
        }
    }
}
