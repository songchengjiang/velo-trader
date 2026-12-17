//! Hourly funding is a venue event. The portfolio's account remains the only
//! balance authority. The order journal supplies attribution, never exposure.
//!
//! This module is the **single funding settlement owner** shared by Backtest and Paper:
//! - Market-data notifications (`on_mark_funding`) are strictly separated from balance settlement.
//! - Native Nautilus `FundingRate` auto-settlement is never driven alongside this module.
//! - Settlement uses verified exchange event timestamps, per-instrument official hourly rates, and
//!   independent settlement oracle prices (never assuming top-of-hour or substituting mark price).
//! - Idempotency is keyed by `(AccountId, Venue, period_ms, InstrumentId)`.
//! - Every open leg in a same-timestamp group is validated before emitting a single consolidated
//!   `Money` account adjustment; attribution, residual, and settled keys are recorded ONLY after
//!   `SimulationModule::acknowledge` confirms `AccountAdjustmentOutcome::Applied`.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use anyhow::{Context, Result, ensure};
use nautilus_backtest::modules::{
    AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleResult,
};
use nautilus_common::{cache::Cache, msgbus};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Data, FundingRateUpdate, MarkPriceUpdate},
    identifiers::{AccountId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money, Price},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

pub const HOUR_MS: u64 = 3_600_000;

/// Policy applied when open exposure crosses a funding hour without verified settlement proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingFundingPolicy {
    /// Fail closed with an explicit error (mandatory for Backtest/Opt and strict Paper).
    FailClosed,
    /// Explicitly mark the session/period unsettled without silently claiming zero-cost settlement
    /// (used for interactive Paper without a verified settlement oracle source).
    MarkUnsettled,
}

/// Explicit settlement coverage state for auditing Backtest and Paper runs.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct FundingSettlementState {
    pub funding_disabled: bool,
    pub settled: bool,
    pub unsettled_reason: Option<String>,
    pub unsettled_exposures: Vec<(u64, InstrumentId)>,
    pub total_cashflow: Decimal,
}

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

    /// Returns all known `(period_ms, event_ms)` settlement events for `venue` in `[from_ms, to_ms)`,
    /// ordered strictly by `event_ms`.
    #[must_use]
    pub fn scheduled_events(&self, venue: Venue, from_ms: u64, to_ms: u64) -> Vec<(u64, u64)> {
        let mut events: Vec<(u64, u64)> = self
            .times
            .iter()
            .filter_map(|(&(period_ms, v), &event_ms)| {
                (v == venue && event_ms >= from_ms && event_ms < to_ms)
                    .then_some((period_ms, event_ms))
            })
            .collect();
        events.sort_unstable_by_key(|&(period_ms, event_ms)| (event_ms, period_ms));
        events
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

type SettlementIdempotencyKey = (AccountId, Venue, u64, InstrumentId);

struct PendingFundingGroup {
    following_ms: u64,
    expected_adjustments: usize,
    total_amount: Decimal,
    keys: Vec<SettlementIdempotencyKey>,
    entries: Vec<(InstrumentId, Option<String>, Decimal, Value)>,
}

/// Core funding settlement engine shared by Backtest (`PortfolioSampler`) and Paper
/// (`FundingSettlementModule`).
pub struct FundingSettlementCore {
    venue: Venue,
    plan: RefCell<FundingPlan>,
    instruments: RefCell<Vec<InstrumentId>>,
    next_ms: Cell<u64>,
    emitted_mf_ms: Cell<Option<u64>>,
    end_ms: u64,
    pub disabled: bool,
    missing_policy: MissingFundingPolicy,
    settled_keys: RefCell<BTreeSet<SettlementIdempotencyKey>>,
    pending_ack: RefCell<Option<PendingFundingGroup>>,
    pending_notifications: RefCell<(Vec<MarkPriceUpdate>, Vec<FundingRateUpdate>)>,
    unsettled_reason: RefCell<Option<String>>,
    unsettled_exposures: RefCell<BTreeSet<(u64, InstrumentId)>>,
    pub total: Cell<Decimal>,
    pub journal: Rc<RefCell<Journal>>,
}

impl FundingSettlementCore {
    #[must_use]
    pub fn new(
        venue: Venue,
        plan: Option<FundingPlan>,
        mut instruments: Vec<InstrumentId>,
        from_ms: u64,
        to_ms: u64,
        missing_policy: MissingFundingPolicy,
    ) -> Self {
        instruments.sort_unstable_by_key(ToString::to_string);
        instruments.dedup();
        let disabled = plan.is_none() && missing_policy == MissingFundingPolicy::FailClosed;
        let end_ms = if disabled { 0 } else { to_ms };
        let unsettled_reason =
            if plan.is_none() && missing_policy == MissingFundingPolicy::MarkUnsettled {
                Some("missing_funding_settlement_source".to_owned())
            } else {
                None
            };
        Self {
            venue,
            plan: RefCell::new(plan.unwrap_or_default()),
            instruments: RefCell::new(instruments),
            next_ms: Cell::new(from_ms),
            emitted_mf_ms: Cell::new(None),
            end_ms,
            disabled,
            missing_policy,
            settled_keys: RefCell::new(BTreeSet::new()),
            pending_ack: RefCell::new(None),
            pending_notifications: RefCell::new((Vec::new(), Vec::new())),
            unsettled_reason: RefCell::new(unsettled_reason),
            unsettled_exposures: RefCell::new(BTreeSet::new()),
            total: Cell::new(Decimal::ZERO),
            journal: Rc::default(),
        }
    }

    /// Inserts a verified settlement row dynamically (for Paper funding feeds / tests).
    pub fn insert_settlement(&self, id: InstrumentId, row: Settlement) -> Result<()> {
        self.plan.borrow_mut().insert(id, row)?;
        let mut insts = self.instruments.borrow_mut();
        if !insts.contains(&id) {
            insts.push(id);
            insts.sort_unstable_by_key(ToString::to_string);
        }
        Ok(())
    }

    /// Returns all known settlement timestamps in `[from_ms, to_ms)` for timer scheduling.
    #[must_use]
    pub fn scheduled_events(&self, from_ms: u64, to_ms: u64) -> Vec<(u64, u64)> {
        if self.disabled || self.end_ms == 0 {
            return Vec::new();
        }
        self.plan
            .borrow()
            .scheduled_events(self.venue, from_ms, to_ms.min(self.end_ms))
    }

    /// Returns the next known settlement event timestamp `>= current_ms` and `< end_ms`.
    #[must_use]
    pub fn next_scheduled_event_ms(&self) -> Option<u64> {
        if self.disabled || self.end_ms == 0 {
            return None;
        }
        let cursor = self.next_ms.get();
        let plan = self.plan.borrow();
        plan.times
            .iter()
            .filter_map(|(&(_, venue), &event_ms)| {
                (venue == self.venue && event_ms >= cursor && event_ms < self.end_ms)
                    .then_some(event_ms)
            })
            .min()
    }

    /// Snapshot of explicit settlement coverage status (including unsettled Paper periods).
    #[must_use]
    pub fn settlement_state(&self) -> FundingSettlementState {
        let unsettled_reason = self.unsettled_reason.borrow().clone();
        let unsettled_exposures: Vec<_> =
            self.unsettled_exposures.borrow().iter().copied().collect();
        FundingSettlementState {
            funding_disabled: self.disabled,
            settled: !self.disabled && unsettled_reason.is_none() && unsettled_exposures.is_empty(),
            unsettled_reason,
            unsettled_exposures,
            total_cashflow: self.total.get().normalize(),
        }
    }

    /// Collects historical mark-price & funding-rate market-data notifications from the
    /// `FundingPlan` up to `through_ms` WITHOUT publishing while `cache` is borrowed.
    ///
    /// Call [`publish_mark_funding_notifications`] only AFTER any `RefCell<Cache>` borrow is
    /// dropped, because Nautilus `Portfolio` mutably borrows `Cache` on `MarkPriceUpdate`.
    pub fn collect_mark_funding_through(
        &self,
        cache: &Cache,
        through_ms: u64,
    ) -> (Vec<MarkPriceUpdate>, Vec<FundingRateUpdate>) {
        let plan = self.plan.borrow();
        if plan.periods.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let prev = self.emitted_mf_ms.get();
        let mut to_emit = Vec::new();
        let mut max_ms = prev.unwrap_or(0);
        for (&(_, id), row) in &plan.periods {
            if row.event_ms > through_ms || row.event_ms >= self.end_ms {
                continue;
            }
            if prev.is_some_and(|p| row.event_ms <= p) {
                continue;
            }
            max_ms = max_ms.max(row.event_ms);
            to_emit.push((id, row.event_ms, row.oracle_price, row.hourly_rate));
        }
        drop(plan);
        if to_emit.is_empty() {
            return (Vec::new(), Vec::new());
        }
        self.emitted_mf_ms.set(Some(max_ms));
        let mut marks = Vec::new();
        let mut rates = Vec::new();
        for (id, event_ms, oracle_px, hourly_rate) in to_emit {
            let Ok(ms_i64) = i64::try_from(event_ms) else {
                continue;
            };
            let Some(ts) = UnixNanos::from_millis_checked(ms_i64) else {
                continue;
            };
            if let Some(px) = oracle_px {
                let dp = cache.instrument(&id).map(Instrument::price_precision);
                if let Some(dp) = dp
                    && let Ok(price) = Price::from_decimal_dp(px, dp)
                {
                    marks.push(MarkPriceUpdate::new(id, price, ts, ts));
                }
            }
            if let Some(rate) = hourly_rate {
                let next_ns = i64::try_from(event_ms.saturating_add(HOUR_MS))
                    .ok()
                    .and_then(UnixNanos::from_millis_checked);
                rates.push(FundingRateUpdate::new(id, rate, Some(60), next_ns, ts, ts));
            }
        }
        (marks, rates)
    }

    /// Publishes previously collected mark-price & funding-rate updates onto Nautilus `msgbus`
    /// ONLY as strategy market-data notifications (`on_mark_funding`). Must be called with NO
    /// active `Cache` borrow held on the current thread.
    pub fn publish_mark_funding_notifications(
        marks: &[MarkPriceUpdate],
        rates: &[FundingRateUpdate],
    ) {
        for mark in marks {
            let topic = msgbus::switchboard::get_mark_price_topic(mark.instrument_id);
            msgbus::publish_mark_price(topic, mark);
        }
        for rate in rates {
            let topic = msgbus::switchboard::get_funding_rate_topic(rate.instrument_id);
            msgbus::publish_funding_rate(topic, rate);
        }
    }

    /// Collects and buffers mark/funding notifications to publish during `acknowledge` (after
    /// `SimulatedExchange::process_modules` drops its `Cache` borrow).
    fn queue_mark_funding_through(&self, cache: &Cache, through_ms: u64) {
        let (marks, rates) = self.collect_mark_funding_through(cache, through_ms);
        if !marks.is_empty() || !rates.is_empty() {
            let mut queued = self.pending_notifications.borrow_mut();
            queued.0.extend(marks);
            queued.1.extend(rates);
        }
    }

    /// Flushes any queued mark/funding notifications. Must be called with NO active `Cache` borrow.
    pub fn flush_pending_notifications(&self) {
        let (marks, rates) = {
            let mut queued = self.pending_notifications.borrow_mut();
            (std::mem::take(&mut queued.0), std::mem::take(&mut queued.1))
        };
        if !marks.is_empty() || !rates.is_empty() {
            Self::publish_mark_funding_notifications(&marks, &rates);
        }
    }

    fn candidate_instruments(&self, cache: &Cache) -> Vec<InstrumentId> {
        let mut ids = self.instruments.borrow().clone();
        for pos in cache.positions_open(Some(&self.venue), None, None, None, None) {
            if !ids.contains(&pos.instrument_id) {
                ids.push(pos.instrument_id);
            }
        }
        ids.sort_unstable_by_key(ToString::to_string);
        ids.dedup();
        ids
    }

    fn net_qty(&self, cache: &Cache, id: InstrumentId) -> Decimal {
        cache
            .positions_open(Some(&self.venue), Some(&id), None, None, None)
            .iter()
            .map(|p| p.signed_qty)
            .sum()
    }

    /// Pre-match check for periods without a known settlement event time.
    ///
    /// Runs before same-timestamp matching so exposure opened and closed within an unproven
    /// partial hour is never hidden by a closing fill on the same timestamp.
    pub fn check_unproven_exposure(&self, cache: &Cache, through_ms: u64) -> Result<()> {
        if self.disabled || self.end_ms == 0 {
            return Ok(());
        }
        while self.next_ms.get() < self.end_ms && self.next_ms.get() <= through_ms {
            let cursor = self.next_ms.get();
            if through_ms - cursor >= HOUR_MS
                && cache.positions_open_count(None, None, None, None, None) == 0
            {
                self.next_ms.set(through_ms.saturating_add(1));
                break;
            }
            let period = cursor / HOUR_MS * HOUR_MS;
            let following = period.saturating_add(HOUR_MS);
            let event_time = self.plan.borrow().event_time(self.venue, period);
            let Some(next) = event_time else {
                if period > 0 {
                    for id in self.candidate_instruments(cache) {
                        if !self.net_qty(cache, id).is_zero() {
                            match self.missing_policy {
                                MissingFundingPolicy::FailClosed => {
                                    anyhow::bail!(
                                        "missing funding event time for {id} period {period} with open exposure"
                                    );
                                }
                                MissingFundingPolicy::MarkUnsettled => {
                                    self.unsettled_exposures.borrow_mut().insert((period, id));
                                    let mut reason = self.unsettled_reason.borrow_mut();
                                    if reason.is_none() {
                                        *reason =
                                            Some("missing_funding_settlement_source".to_owned());
                                    }
                                }
                            }
                        }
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
            // Known event time in [cursor, end_ms): stop advancing here so `process_due_group`
            // settles it via `SimulationModule::process` + `acknowledge`.
            break;
        }
        Ok(())
    }

    /// Validates the next due same-timestamp settlement group and prepares a single consolidated
    /// account adjustment for `SimulatedExchange::process_modules`.
    ///
    /// Calls `before_settlement(event_ts)` immediately prior to returning `Completed(...)` so
    /// equity sampling closes the pre-funding timestamp bucket accurately.
    pub fn process_due_group(
        &self,
        cache: &Cache,
        ts_now: UnixNanos,
        mut before_settlement: impl FnMut(UnixNanos),
    ) -> Result<SimulationModuleResult> {
        ensure!(
            self.pending_ack.borrow().is_none(),
            "unacknowledged pending funding settlement group"
        );
        if self.disabled || self.end_ms == 0 {
            return Ok(SimulationModuleResult::NotReady);
        }
        // Pre-match settlement timers fire at `event_ms * 1_000_000 - 1` (1 ns before the
        // millisecond boundary), while exact-ms calls pass `event_ms * 1_000_000`.
        let through_ms = ts_now.as_u64().saturating_add(1) / 1_000_000;
        self.queue_mark_funding_through(cache, through_ms);

        while self.next_ms.get() < self.end_ms && self.next_ms.get() <= through_ms {
            let cursor = self.next_ms.get();
            if through_ms - cursor >= HOUR_MS
                && cache.positions_open_count(None, None, None, None, None) == 0
            {
                self.next_ms.set(through_ms.saturating_add(1));
                break;
            }
            let period = cursor / HOUR_MS * HOUR_MS;
            let following = period.saturating_add(HOUR_MS);
            let event_time = self.plan.borrow().event_time(self.venue, period);
            let Some(next) = event_time else {
                if period > 0 {
                    for id in self.candidate_instruments(cache) {
                        if !self.net_qty(cache, id).is_zero() {
                            match self.missing_policy {
                                MissingFundingPolicy::FailClosed => {
                                    anyhow::bail!(
                                        "missing funding event time for {id} period {period} with open exposure"
                                    );
                                }
                                MissingFundingPolicy::MarkUnsettled => {
                                    self.unsettled_exposures.borrow_mut().insert((period, id));
                                    let mut reason = self.unsettled_reason.borrow_mut();
                                    if reason.is_none() {
                                        *reason =
                                            Some("missing_funding_settlement_source".to_owned());
                                    }
                                }
                            }
                        }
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
                break;
            }

            let ts = UnixNanos::from_millis_checked(next.try_into()?)
                .context("funding timestamp overflow")?;
            let account = cache
                .account_for_venue(&self.venue)
                .context("missing funding account")?;
            let account_id = account.id();
            drop(account);

            let plan = self.plan.borrow();
            let settled = self.settled_keys.borrow();
            let mut entries = Vec::new();
            let mut keys = Vec::new();
            let mut amount = Decimal::ZERO;

            for id in self.candidate_instruments(cache) {
                let qty = self.net_qty(cache, id);
                if qty.is_zero() {
                    continue;
                }
                let key = (account_id, self.venue, period, id);
                if settled.contains(&key) {
                    continue;
                }
                let row = plan.periods.get(&(period, id));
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
                let Some(rate) = row.and_then(|r| r.hourly_rate) else {
                    match self.missing_policy {
                        MissingFundingPolicy::FailClosed => {
                            anyhow::bail!("missing fundingHistory rate for {id} period {period}");
                        }
                        MissingFundingPolicy::MarkUnsettled => {
                            self.unsettled_exposures.borrow_mut().insert((period, id));
                            *self.unsettled_reason.borrow_mut() = Some(format!(
                                "missing fundingHistory rate for {id} period {period}"
                            ));
                            continue;
                        }
                    }
                };
                let Some(price) = row.and_then(|r| r.oracle_price) else {
                    match self.missing_policy {
                        MissingFundingPolicy::FailClosed => {
                            anyhow::bail!(
                                "missing funding settlement oracle for {id} period {period}"
                            );
                        }
                        MissingFundingPolicy::MarkUnsettled => {
                            self.unsettled_exposures.borrow_mut().insert((period, id));
                            *self.unsettled_reason.borrow_mut() = Some(format!(
                                "missing funding settlement oracle for {id} period {period}"
                            ));
                            continue;
                        }
                    }
                };
                let flow = cashflow(qty, price, rate)?;
                let owner = self.journal.borrow().owner(id, qty);
                let entry = json!({
                    "time_ns": ts.as_u64(),
                    "event": "Funding",
                    "instrument": id,
                    "venue": self.venue,
                    "period_ms": period,
                    "signed_base_qty": qty.normalize(),
                    "settlement": row,
                    "cashflow": flow,
                    "currency": "USDC",
                    "binding_id": owner,
                    "account_residual": if owner.is_none() { flow } else { Decimal::ZERO }
                });
                entries.push((id, owner, flow, entry));
                keys.push(key);
                amount = amount.checked_add(flow).context("funding group overflow")?;
            }
            drop(settled);
            drop(plan);

            if entries.is_empty() {
                self.next_ms.set(following);
                continue;
            }

            self.total
                .get()
                .checked_add(amount)
                .context("funding total overflow")?;

            let adjustments = if amount.is_zero() {
                Vec::new()
            } else {
                vec![Money::from_decimal_exact(amount, Currency::USDC())?]
            };

            before_settlement(ts);

            *self.pending_ack.borrow_mut() = Some(PendingFundingGroup {
                following_ms: following,
                expected_adjustments: adjustments.len(),
                total_amount: amount,
                keys,
                entries,
            });
            return Ok(SimulationModuleResult::Completed(adjustments));
        }

        Ok(SimulationModuleResult::NotReady)
    }

    /// Commits attribution, residual, ledger events, and idempotency keys ONLY after
    /// `SimulatedExchange` confirms the consolidated account adjustment succeeded.
    pub fn acknowledge_outcomes(&self, outcomes: &[AccountAdjustmentOutcome]) -> Result<()> {
        let pending = self
            .pending_ack
            .borrow_mut()
            .take()
            .context("unexpected funding acknowledge without pending group")?;
        ensure!(
            outcomes.len() == pending.expected_adjustments,
            "funding acknowledge outcome count mismatch: expected {}, got {}",
            pending.expected_adjustments,
            outcomes.len()
        );
        for outcome in outcomes {
            if let AccountAdjustmentOutcome::Failed(err) = outcome {
                anyhow::bail!("funding account update failed: {err}");
            }
        }
        let next_total = self
            .total
            .get()
            .checked_add(pending.total_amount)
            .context("funding total overflow")?;
        self.settled_keys.borrow_mut().extend(pending.keys);
        self.total.set(next_total);
        let mut journal = self.journal.borrow_mut();
        for (id, owner, flow, entry) in pending.entries {
            journal.funding(id, owner, flow, entry);
        }
        self.next_ms.set(pending.following_ms);
        self.flush_pending_notifications();
        Ok(())
    }

    pub fn reset(&self) {
        self.pending_ack.borrow_mut().take();
        self.settled_keys.borrow_mut().clear();
        self.unsettled_exposures.borrow_mut().clear();
        self.total.set(Decimal::ZERO);
    }
}

/// Standalone `SimulationModule` wrapper for Paper trading (and direct `SimulatedExchange` tests)
/// using the exact same [`FundingSettlementCore`] as Backtest.
pub struct FundingSettlementModule {
    core: FundingSettlementCore,
}

impl FundingSettlementModule {
    #[must_use]
    pub fn new(
        venue: Venue,
        plan: Option<FundingPlan>,
        instruments: Vec<InstrumentId>,
        from_ms: u64,
        to_ms: u64,
        missing_policy: MissingFundingPolicy,
    ) -> Self {
        Self {
            core: FundingSettlementCore::new(
                venue,
                plan,
                instruments,
                from_ms,
                to_ms,
                missing_policy,
            ),
        }
    }

    #[must_use]
    pub fn core(&self) -> &FundingSettlementCore {
        &self.core
    }

    #[must_use]
    pub fn settlement_state(&self) -> FundingSettlementState {
        self.core.settlement_state()
    }

    pub fn insert_settlement(&self, id: InstrumentId, row: Settlement) -> Result<()> {
        self.core.insert_settlement(id, row)
    }

    #[must_use]
    pub fn next_scheduled_event_ms(&self) -> Option<u64> {
        self.core.next_scheduled_event_ms()
    }
}

impl SimulationModule for FundingSettlementModule {
    fn pre_process(&self, _data: &Data) -> Result<()> {
        Ok(())
    }

    fn process(&self, ts_now: UnixNanos, ctx: &ExchangeContext) -> Result<SimulationModuleResult> {
        self.core.process_due_group(ctx.cache, ts_now, |_| {})
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> Result<()> {
        self.core.acknowledge_outcomes(outcomes)
    }

    fn log_diagnostics(&self) -> Result<()> {
        Ok(())
    }

    fn reset(&self) -> Result<()> {
        self.core.reset();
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
    use nautilus_backtest::modules::AccountAdjustmentError;
    use nautilus_core::UUID4;
    use nautilus_model::{
        accounts::MarginAccount,
        enums::{AccountType, LiquiditySide, OrderSide, OrderType, PositionSide},
        events::{AccountState, OrderFilled},
        identifiers::{
            ClientOrderId, PositionId, StrategyId, Symbol, TradeId, TraderId, VenueOrderId,
        },
        instruments::CryptoPerpetual,
        position::Position,
        types::{AccountBalance, Quantity},
    };

    fn test_perp(sym: &str) -> InstrumentAny {
        let id = InstrumentId::from(format!("{sym}-USD-PERP.HYPERLIQUID").as_str());
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(id)
                .raw_symbol(Symbol::from(sym))
                .base_currency(if sym == "ETH" {
                    Currency::ETH()
                } else {
                    Currency::BTC()
                })
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.10"))
                .size_increment(Quantity::from("0.0001"))
                .ts_event(UnixNanos::from(1u64))
                .ts_init(UnixNanos::from(1u64))
                .build()
                .unwrap(),
        )
    }

    fn cache_with_long_btc() -> (Cache, InstrumentId, Venue) {
        let venue = Venue::from("HYPERLIQUID");
        let btc = test_perp("BTC");
        let btc_id = btc.id();
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();
        let account_id = AccountId::from("HYPERLIQUID-001");
        let init = AccountState::new(
            account_id,
            AccountType::Margin,
            vec![AccountBalance::new(
                Money::from("10000.00 USDC"),
                Money::from("0.00 USDC"),
                Money::from("10000.00 USDC"),
            )],
            vec![],
            true,
            UUID4::new(),
            UnixNanos::from(1u64),
            UnixNanos::from(1u64),
            Some(Currency::USDC()),
        );
        let account = nautilus_model::accounts::AccountAny::Margin(MarginAccount::new(init, true));
        cache.add_account(account).unwrap();
        let fill = OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("S-1"),
            btc_id,
            ClientOrderId::from("O-1"),
            VenueOrderId::from("V-1"),
            account_id,
            TradeId::from("T-1"),
            OrderSide::Buy,
            OrderType::Market,
            Quantity::from("1.0000"),
            Price::from("50000.00"),
            Currency::USDC(),
            LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(1000u64),
            UnixNanos::from(1000u64),
            false,
            Some(PositionId::from("P-1")),
            None,
            None,
        );
        let pos = Position::new(&btc, fill);
        assert_eq!(pos.side, PositionSide::Long);
        cache
            .add_position(&pos, nautilus_model::enums::OmsType::Netting)
            .unwrap();
        (cache, btc_id, venue)
    }

    #[test]
    fn acknowledge_failure_records_zero_attribution_residual_or_idempotency() {
        let (cache, btc_id, venue) = cache_with_long_btc();
        let mut plan = FundingPlan::default();
        plan.insert(
            btc_id,
            Settlement {
                event_ms: HOUR_MS,
                hourly_rate: Some(Decimal::new(1, 3)),
                oracle_price: Some(Decimal::from(51_000)),
                evidence: json!({"synthetic": true}),
            },
        )
        .unwrap();
        let core = FundingSettlementCore::new(
            venue,
            Some(plan),
            vec![btc_id],
            0,
            HOUR_MS + 10,
            MissingFundingPolicy::FailClosed,
        );

        let ts = UnixNanos::from(HOUR_MS * 1_000_000);
        let res = core.process_due_group(&cache, ts, |_| {}).unwrap();
        assert_eq!(
            res,
            SimulationModuleResult::Completed(vec![Money::from("-51.00 USDC")])
        );
        // Before acknowledge: ZERO attribution, residual, journal, or total recorded!
        assert_eq!(core.total.get(), Decimal::ZERO);
        assert!(core.journal.borrow().events.is_empty());
        assert_eq!(
            core.journal.borrow().attribution.account_residual,
            Decimal::ZERO
        );

        // Failed acknowledge must fail closed and leave attribution/residual/idempotency untouched.
        let err = core
            .acknowledge_outcomes(&[AccountAdjustmentOutcome::Failed(
                AccountAdjustmentError::MissingBalance(Currency::USDC()),
            )])
            .unwrap_err();
        assert!(err.to_string().contains("funding account update failed"));
        assert_eq!(core.total.get(), Decimal::ZERO);
        assert!(core.journal.borrow().events.is_empty());
        assert_eq!(
            core.journal.borrow().attribution.account_residual,
            Decimal::ZERO
        );

        // Retry succeeds once Applied is acknowledged; subsequent repeat at same period is idempotent!
        let res2 = core.process_due_group(&cache, ts, |_| {}).unwrap();
        assert_eq!(
            res2,
            SimulationModuleResult::Completed(vec![Money::from("-51.00 USDC")])
        );
        core.acknowledge_outcomes(&[AccountAdjustmentOutcome::Applied])
            .unwrap();
        assert_eq!(core.total.get(), Decimal::from(-51));
        assert_eq!(core.journal.borrow().events.len(), 1);
        assert_eq!(
            core.journal.borrow().attribution.account_residual,
            Decimal::from(-51)
        );

        // Reset cursor back to HOUR_MS to prove `(account, venue, period, instrument)` idempotency!
        core.next_ms.set(HOUR_MS);
        let repeat = core.process_due_group(&cache, ts, |_| {}).unwrap();
        assert_eq!(repeat, SimulationModuleResult::NotReady);
        assert_eq!(core.total.get(), Decimal::from(-51));
        assert_eq!(core.journal.borrow().events.len(), 1);
    }

    #[test]
    fn paper_missing_funding_policy_marks_unsettled_or_fails_closed() {
        let (cache, btc_id, venue) = cache_with_long_btc();
        let ts = UnixNanos::from((HOUR_MS + 10) * 1_000_000);

        // FailClosed blocks unproven hour crossing.
        let strict = FundingSettlementCore::new(
            venue,
            Some(FundingPlan::default()),
            vec![btc_id],
            HOUR_MS - 10,
            u64::MAX,
            MissingFundingPolicy::FailClosed,
        );
        let err = strict.process_due_group(&cache, ts, |_| {}).unwrap_err();
        assert!(err.to_string().contains("missing funding event time"));

        // MarkUnsettled never claims settled=true and records exact unsettled period+instrument.
        let paper = FundingSettlementCore::new(
            venue,
            None,
            vec![btc_id],
            HOUR_MS - 10,
            u64::MAX,
            MissingFundingPolicy::MarkUnsettled,
        );
        assert!(!paper.settlement_state().settled);
        let res = paper.process_due_group(&cache, ts, |_| {}).unwrap();
        assert_eq!(res, SimulationModuleResult::NotReady);
        let state = paper.settlement_state();
        assert!(!state.settled);
        assert_eq!(
            state.unsettled_reason.as_deref(),
            Some("missing_funding_settlement_source")
        );
        assert_eq!(state.unsettled_exposures, vec![(HOUR_MS, btc_id)]);
    }
}
