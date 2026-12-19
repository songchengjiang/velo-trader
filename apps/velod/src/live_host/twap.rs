//! Native plans execute on Hyperliquid, independently of the daemon and ordinary order cache.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};

use nautilus_common::cache::Cache;
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_execution::reconciliation::{
    RECONCILIATION_ORDER_TAG, inferred_reconciliation_trade_ids,
};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
    events::{OrderEventAny, OrderFilled},
    identifiers::{ClientOrderId, InstrumentId, PositionId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::Position,
    reports::{ExecutionMassStatus, OrderStatusReport},
};
use rust_decimal::Decimal;
use tokio::time::Instant;
use velo_command::{
    command::{Amount, Side, TWAP_MAX_MINUTES, TWAP_MIN_MINUTES, TwapArgs, TwapCmd},
    protocol::{CommandError, ExchangeResult, TwapCancel, TwapHistoryEntry, TwapPlaced},
};
use velo_engine_core::risk_guard::{OpeningPriceCheck, ProposedRiskOrder, quote_budget_remaining};
use velo_storage::{AuditEvent, AuditRecord};
use velo_venues::{HyperliquidAdapter, OrderDenial, VenueError, VenueTwap, VenueTwapRequest};

use super::{LiveNodeContext, venue_err_to_cmd, venue_query};

fn invalid(reason: impl std::fmt::Display) -> CommandError {
    CommandError::new("invalid_input", reason.to_string())
}

#[derive(Default)]
pub(super) struct TwapBook {
    // Local reservation keys never go on the wire. Keep the original key
    // through recovery, even when the first venue ID arrives via history.
    pending: Option<PendingTwap>,
    live: HashMap<u64, TwapHold>,
    // A terminal observation alone cannot retire a reservation.
    terminal: HashSet<u64>,
    // Keep provenance after a hold is retired. Later local submissions
    // can encounter new external parents alongside old local ones.
    local_ids: HashSet<u64>,
    // This book belongs to one execution account. The venue ID and
    // immutable plan identity must agree across all reads on that account.
    progress: HashMap<u64, PlanProgress>,
    // Signed net at the covered quantities, including pre-existing positions.
    position_basis: HashMap<String, PositionBasis>,
    observation: u64,
    // Account-wide completion sequence shared by all recovery callers. A
    // TWAP observation can change without an account read and vice versa.
    pub(super) completed_recoveries: u64,
    readers: usize,
    slice_read: Option<SliceRead>,
    conflicts: HashSet<u64>,
    projections: HashMap<UUID4, RestingProjection>,
}

// A resting partial projects quantity onto the order, not onto a
// position. If a delayed private fill duplicates that quantity, Nautilus
// reverses the latest fill first. Keep its identity as evidence for the
// projection without reapplying the trade or changing the native void.
struct RestingProjection {
    cumulative: Decimal,
    reports: HashSet<UUID4>,
}

impl TwapBook {
    pub(super) fn record_projection(&mut self, fill: &OrderFilled, report: &OrderStatusReport) {
        self.projections.insert(
            fill.event_id,
            RestingProjection {
                cumulative: report.filled_qty.as_decimal(),
                reports: HashSet::new(),
            },
        );
    }

    pub(super) fn record_projection_reports(&mut self, cache: &Cache, mass: &ExecutionMassStatus) {
        if self.projections.is_empty() {
            return;
        }
        for report in mass.order_reports().into_values() {
            let Some(order) = cache
                .client_order_id(&report.venue_order_id)
                .and_then(|id| cache.order(id))
            else {
                continue;
            };
            if order.instrument_id() != report.instrument_id
                || order.account_id() != Some(report.account_id)
                || order.venue_order_id() != Some(report.venue_order_id)
                || report
                    .client_order_id
                    .is_some_and(|cid| order.client_order_id() != cid)
                || report.order_side != Some(order.order_side())
                || report.quantity != order.quantity()
                || report.filled_qty != order.filled_qty()
                || report.order_status.is_closed()
            {
                continue;
            }
            let events = order.events();
            if !events.iter().any(|event| {
                matches!(event, OrderEventAny::FillVoided(v)
                if v.causation_id == Some(report.report_id) && v.reconciliation && v.is_reopened)
            }) {
                continue;
            }
            for event in events {
                if let OrderEventAny::Filled(f) = event
                    && let Some(projection) = self.projections.get_mut(&f.event_id)
                    && projection.cumulative == report.filled_qty.as_decimal()
                    && order.trade_ids().contains(&&f.trade_id)
                {
                    projection.reports.insert(report.report_id);
                }
            }
        }
    }

    fn projection_identities(
        &self,
        order: &OrderAny,
        is_native: impl Fn(&OrderFilled) -> bool,
    ) -> HashSet<UUID4> {
        let mut replace = HashSet::new();
        if self.projections.is_empty() {
            return replace;
        }
        let active = order.trade_ids();
        let events = order.events();
        let voided: HashSet<_> = events
            .iter()
            .filter_map(|e| match e {
                OrderEventAny::FillVoided(v) => Some(v.trade_id),
                _ => None,
            })
            .collect();
        // Work on one order's event stream, independent of all other
        // orders (including any reuse of the venue ID). A report attests
        // to a cumulative amount, not to the last projection increment.
        let mut pending = HashMap::new();
        let mut identities = Vec::new();
        let mut latest: Option<&RestingProjection> = None;
        let mut outstanding = Decimal::ZERO;
        for event in events {
            match event {
                OrderEventAny::Filled(f)
                    if Some(f.account_id) == order.account_id()
                        && f.instrument_id == order.instrument_id()
                        && Some(f.venue_order_id) == order.venue_order_id()
                        && f.order_side == order.order_side()
                        && f.client_order_id == order.client_order_id() =>
                {
                    if let Some(proof) = self.projections.get(&f.event_id)
                        && active.contains(&&f.trade_id)
                        && !voided.contains(&f.trade_id)
                    {
                        let qty = f.last_qty.as_decimal();
                        if latest.is_some_and(|p| p.cumulative + qty != proof.cumulative) {
                            break;
                        }
                        outstanding += qty;
                        identities.push(f.event_id);
                        latest = Some(proof);
                    } else if latest.is_some()
                        && is_native(f)
                        && !active.contains(&&f.trade_id)
                        && !pending.contains_key(&f.trade_id)
                    {
                        pending.insert(f.trade_id, f);
                    } else if latest.is_some() {
                        break;
                    }
                }
                OrderEventAny::FillVoided(v) if latest.is_some() => {
                    let Some(f) = pending.remove(&v.trade_id) else {
                        break;
                    };
                    // Only a full compensation caused by a report with
                    // unchanged cumulative quantity qualifies. A partial
                    // bust, a real decrease or an unrelated report is not
                    // evidence for a substitution.
                    if !v.reconciliation
                        || !v.is_reopened
                        || v.voided_qty != f.last_qty
                        || !latest.is_some_and(|p| {
                            v.causation_id.is_some_and(|id| p.reports.contains(&id))
                        })
                    {
                        break;
                    }
                    identities.push(f.event_id);
                    outstanding -= f.last_qty.as_decimal();
                    if outstanding.is_sign_negative() {
                        break;
                    }
                    if outstanding.is_zero() && pending.is_empty() {
                        replace.extend(identities.drain(..));
                        latest = None;
                    }
                }
                OrderEventAny::Filled(_) if latest.is_some() => break,
                _ => {}
            }
        }
        replace
    }
}

struct SliceRead {
    visible: HashSet<u64>,
    at: Instant,
    connection: u64,
    revision: u64,
    retried: bool,
}

// A history read can be waiting for slice fills even after the exchange
// has returned the raw candidates. Cancellation must retire the reader too.
struct HistoryRead<'a>(&'a LiveNodeContext);

impl Drop for HistoryRead<'_> {
    fn drop(&mut self) {
        let mut book = self.0.execution.twaps.borrow_mut();
        book.readers -= 1;
    }
}

struct PositionBasis {
    net: Decimal,
    // Cumulative signed fills, keyed by local order, at the same boundary as net.
    ordinary: OrdinaryFills,
    local: Option<LocalBoundary>,
    owner: Option<ReductionOwner>,
}

// A send anchors subsequent changes. An earlier parent (including a
// locally acknowledged one) may already be in the new account image.
#[derive(Clone)]
struct LocalBoundary {
    submissions: Vec<Submission>,
    earlier: HashSet<u64>,
    intervals: Vec<CoveredInterval>,
}

// A local net separates two portions of the execution path. Covered
// intervals are ordered by verification, not by a parent's start clock.
#[derive(Clone, Copy)]
struct Submission {
    at_ms: u64,
    net: Decimal,
    cuts: usize,
    ordinary_tip: Option<(FillKey, Decimal)>,
}

impl LocalBoundary {
    fn latest(&self) -> &Submission {
        self.submissions.last().expect("local submission")
    }
}

// A one-way change independently confirmed by two account images.
// Keep the exact part of each parent's cumulative quantity at this cut.
// One parent may contribute to several cuts, and vice versa.
#[derive(Clone)]
struct CoveredPart {
    id: u64,
    started_ms: u64,
    before: Decimal,
    quantity: Decimal,
}

#[derive(Clone)]
struct CoveredInterval {
    after_ms: Option<u64>,
    // The first cut after a submission may start at a net that already
    // includes earlier executions missing from the then-visible history.
    predecessors: HashSet<u64>,
    submitted_ms: u64,
    parents: Vec<CoveredPart>,
    from: Decimal,
    to: Decimal,
}

impl CoveredInterval {
    // Build a candidate cut only from a one-way, summary-only movement.
    // Older detail in the same read must reconstruct the previous image.
    // This is committed only after comparing the proposed end with the
    // independent account snapshot.
    fn propose(
        basis: &PositionBasis,
        plans: &[&PlanProgress],
        ordinary: &OrdinaryFills,
        current: &[(FillKey, Decimal)],
        ordinary_delta: Decimal,
        replay: Option<&Replay>,
    ) -> Option<Self> {
        let anchor = basis.local.as_ref()?;
        let movement: Decimal = current.iter().map(|(key, _)| key.signed()).sum();
        let from = basis.net + movement;
        let submission = anchor.latest();
        let mut parents = Vec::new();
        let mut total = Decimal::ZERO;
        let mut prefix = Decimal::ZERO;
        for plan in plans.iter().filter(|p| !p.delta().is_zero()) {
            let row = &plan.highest;
            if !row.slices.is_empty() {
                // A delayed earlier parent can have been in the submission
                // image even if the next summary was delivered alongside it.
                let path = replay?;
                if !anchor.earlier.contains(&row.twap_id)
                    || row
                        .slices
                        .iter()
                        .any(|child| child.time >= submission.at_ms)
                    || path.prefix.is_err()
                    || path.net != from
                {
                    return None;
                }
                prefix += plan.delta();
                continue;
            }
            // Creation is a lower bound, not the execution time. The gap
            // proof below must leave the entire one-way change unused
            // before this candidate can be saved as a separate interval.
            if !total.is_zero() && plan.delta().is_sign_positive() != total.is_sign_positive() {
                return None;
            }
            total += plan.delta();
            parents.push(CoveredPart {
                id: plan.highest.twap_id,
                started_ms: plan.highest.started_at_ms,
                before: plan.covered,
                quantity: plan.delta().abs(),
            });
        }
        if total.is_zero()
            || prefix + ordinary_delta - movement != basis.late_prefix(anchor, plans)
            || (!current.is_empty() && replay.is_some_and(|path| path.net != from))
        {
            return None;
        }
        let mut predecessors = HashSet::new();
        if anchor.intervals.len() == submission.cuts && basis.net == submission.net {
            for progress in plans {
                let id = progress.highest.twap_id;
                if anchor.earlier.contains(&id) && progress.covered < progress.highest.quantity {
                    predecessors.insert(id);
                }
            }
        }
        Some(Self {
            predecessors,
            submitted_ms: submission.at_ms,
            after_ms: replay
                .map(|p| p.last_ms)
                .max(ordinary.executions.iter().map(|(k, _)| k.time).max()),
            parents,
            from,
            to: from + total,
        })
    }

    // A clock can select a possible prefix, never establish its coverage.
    // Only unassigned children of parents known at this submission can
    // move this cut. Replay must still reach self.from exactly.
    fn follows(&self, unassigned: &HashMap<u64, Vec<u64>>) -> Option<u64> {
        self.after_ms.max(
            self.predecessors
                .iter()
                .filter_map(|id| unassigned.get(id))
                .flatten()
                .copied()
                .filter(|&time| time < self.submitted_ms)
                .max(),
        )
    }

    fn distance(&self, position: Decimal) -> Decimal {
        if self.to > self.from {
            position - self.from
        } else {
            self.from - position
        }
    }

    // Reserve the actual trades first. Only the unobserved remainder
    // of this same cut may fill holes between them. Its available
    // quantity increases at each contributing parent's venue start.
    fn verify(
        &self,
        coin: &str,
        mut fills: Vec<(u64, FillKey, Decimal)>,
        previous_ms: u64,
    ) -> Result<u64, String> {
        let mut remaining: HashMap<_, _> = self
            .parents
            .iter()
            .map(|p| (p.id, (p.started_ms, p.quantity)))
            .collect();
        for &(id, key, start) in &fills {
            let (created, qty) = remaining.get_mut(&id).expect("assigned parent");
            if key.time < *created
                || key.qty > *qty
                || (key.side == OrderSide::Buy) != (self.to > self.from)
            {
                return Err(format!(
                    "TWAP fill gap on {coin}: parent {id} at {} from {start}, created {created}, remaining {qty}",
                    key.time
                ));
            }
            *qty -= key.qty;
        }

        let mut pending: Vec<_> = remaining.into_values().collect();
        pending.sort_unstable_by_key(|&(time, _)| time);
        let earliest_end = pending.last().expect("nonempty interval").0;
        let mut pending = pending.into_iter().peekable();
        fills.sort_unstable_by_key(|(_, key, start)| (key.time, self.distance(*start)));
        let mut time = previous_ms.max(self.after_ms.unwrap_or_default());
        let mut position = self.from;
        let mut available = Decimal::ZERO;
        for (id, key, start) in fills {
            while let Some((_, qty)) = pending.next_if(|&(created, _)| created <= key.time) {
                available += qty;
            }
            let gap = self.distance(start) - self.distance(position);
            if key.time < time || gap < Decimal::ZERO || gap > available {
                return Err(format!(
                    "TWAP fill gap on {coin}: parent {id} oid {} tid {} starts at {start} at {}, verified {} -> {}, previous {position} at {time}, available {available}",
                    key.oid, key.tid, key.time, self.from, self.to
                ));
            }
            available -= gap;
            position = start + key.signed();
            time = key.time;
        }
        available += pending.map(|(_, qty)| qty).sum::<Decimal>();
        if self.distance(self.to) - self.distance(position) != available {
            return Err(format!(
                "TWAP fill gap on {coin}: verified end {}, last {position}, remaining {available}",
                self.to
            ));
        }
        Ok(time.max(earliest_end))
    }
}

#[derive(Clone)]
struct ReductionOwner {
    // A verified local parent may still report a late debit after its
    // reservation is released. Never carry it across a new owner basis.
    retired: HashSet<u64>,
    pid: PositionId,
    opening: ClientOrderId,
    since_ns: u64,
    adjustment: Decimal,
    last_repair: Option<ClientOrderId>,
}

// Claimed venue orders also have reconciliation=true, and without a CLOID
// their CID equals the OID. Even the initial fill can be inferred. Only the
// native position-repair tag AND a verified synthetic fill exempt an order.
fn position_repair(order: &OrderAny) -> Result<Option<&OrderFilled>, String> {
    if !order.init_event().reconciliation
        || !order
            .tags()
            .is_some_and(|tags| tags.iter().any(|t| t.as_str() == RECONCILIATION_ORDER_TAG))
    {
        return Ok(None);
    }
    let invalid = || {
        format!(
            "Cannot verify synthetic position repair {}",
            order.client_order_id()
        )
    };
    let OrderEventAny::Filled(fill) = order.last_event() else {
        return Err(invalid());
    };
    if order.order_type() != OrderType::Market
        || order.time_in_force() != TimeInForce::Gtc
        || order.status() != OrderStatus::Filled
        || order.is_reduce_only()
        || order.quantity() != fill.last_qty
        || order.filled_qty() != fill.last_qty
        || order.client_order_id() != fill.client_order_id
        || order.venue_order_id() != Some(fill.venue_order_id)
        || fill.venue_order_id.as_str() != fill.client_order_id.as_str()
        || order.account_id() != Some(fill.account_id)
        || order.instrument_id() != fill.instrument_id
        || order.strategy_id() != fill.strategy_id
        || order.order_side() != fill.order_side
        || order.position_id() != fill.position_id
        || fill.position_id.is_none()
        || inferred_reconciliation_trade_ids(order).map_err(|_| invalid())? != [fill.trade_id]
    {
        return Err(invalid());
    }
    Ok(Some(fill))
}

impl ReductionOwner {
    // Check every fill both when recording the offset and before routing
    // a close. A real manual fill and a later repair can share one PID.
    fn repair_id(&self, cache: &Cache, p: &Position) -> Option<ClientOrderId> {
        if p.id == self.pid
            || p.strategy_id.as_str() != crate::manual_desk::MANUAL_DESK_STRATEGY_ID
            || p.signed_decimal_qty() != self.adjustment
            || p.opening_order_id != p.events.first()?.client_order_id
        {
            return None;
        }
        for e in &p.events {
            let order = cache.order(&e.client_order_id)?;
            if e.ts_init.as_u64() < self.since_ns
                || e.account_id != p.account_id
                || e.instrument_id != p.instrument_id
                || e.strategy_id != p.strategy_id
                || e.position_id != Some(p.id)
                || (e.order_side == OrderSide::Buy) != self.adjustment.is_sign_positive()
                || position_repair(&order).ok().flatten() != Some(e)
            {
                return None;
            }
        }
        Some(p.events.last()?.client_order_id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct FillKey {
    oid: u64,
    time: u64,
    tid: u64,
    side: OrderSide,
    qty: Decimal,
}

impl FillKey {
    fn child(row: &VenueTwap, index: usize) -> Self {
        let child = &row.slices[index];
        Self {
            oid: child.oid,
            time: child.time,
            tid: child.tid,
            side: child.side,
            qty: child.qty,
        }
    }

    fn signed(self) -> Decimal {
        if self.side == OrderSide::Buy {
            self.qty
        } else {
            -self.qty
        }
    }
}

#[derive(Default)]
struct OrdinaryFills {
    totals: HashMap<ClientOrderId, Decimal>,
    // Multiset, since split fills may have the same five fields.
    trades: HashMap<FillKey, usize>,
    executions: Vec<(FillKey, Decimal)>,
    overlap: Decimal,
    resting: HashSet<ClientOrderId>,
    external: HashSet<ClientOrderId>,
    unidentified: HashSet<u64>,
    parent_hints: Vec<(FillKey, u64)>,
}

impl OrdinaryFills {
    // A private execution can already be in the image while an independent
    // child with the same clock and opening has yet to be reported. Keep
    // the exact witness, never a guess based on size or millisecond alone.
    fn tip(&self, net: Decimal) -> Option<(FillKey, Decimal)> {
        let last = self.executions.iter().map(|(key, _)| key.time).max()?;
        let mut tips = self.executions.iter().filter_map(|&(key, start)| {
            (key.time == last && start + key.signed() == net).then_some((key, start))
        });
        let tip = tips.next()?;
        tips.next().is_none().then_some(tip)
    }

    fn match_slices(&mut self, slices: &HashMap<FillKey, usize>) {
        self.overlap = slices
            .iter()
            .map(|(key, count)| {
                let common = (*count).min(self.trades.get(key).copied().unwrap_or_default());
                key.signed() * Decimal::from(common as u64)
            })
            .sum();
    }
}

impl PositionBasis {
    // Limit a correction to the newly revealed pre-submission children
    // of earlier parents. Prior ordinary copies were already
    // removed by the change in overlap, so they cannot be credited again.
    fn late_prefix(&self, anchor: &LocalBoundary, plans: &[&PlanProgress]) -> Decimal {
        let prior: HashSet<_> = self.ordinary.executions.iter().copied().collect();
        let mut amount = Decimal::ZERO;
        for plan in plans {
            let row = &plan.highest;
            if !anchor.earlier.contains(&row.twap_id) || plan.delta().is_zero() {
                continue;
            }
            // A previously verified summary can acquire all its details
            // later. Only the part beyond that parent's watermark is new.
            let mut prefix = Decimal::ZERO;
            let mut overlap = Decimal::ZERO;
            for (index, child) in row.slices.iter().enumerate() {
                if child.time < anchor.latest().at_ms {
                    let key = FillKey::child(row, index);
                    prefix += key.qty;
                    if index >= plan.verified_children
                        && prior.contains(&(key, child.start_position))
                    {
                        overlap += key.qty;
                    }
                }
            }
            let credit = (prefix - plan.covered - overlap).max(Decimal::ZERO);
            amount += if row.side == OrderSide::Buy {
                credit
            } else {
                -credit
            };
        }
        amount
    }

    fn ordinary_delta(&self, current: &OrdinaryFills) -> Result<Decimal, String> {
        // Do not infer a reverse trade from a missing order or a reset CID.
        for (cid, previous) in &self.ordinary.totals {
            if !current.totals.get(cid).is_some_and(|qty| {
                qty.is_sign_positive() == previous.is_sign_positive() && qty.abs() >= previous.abs()
            }) {
                return Err(format!("Cannot verify prior ordinary fill {cid}"));
            }
        }
        // Compare the union at the two boundaries. Never charge a late
        // userEvents/REST replay of a previously covered slice a second time.
        Ok(current
            .totals
            .iter()
            .map(|(cid, qty)| *qty - self.ordinary.totals.get(cid).copied().unwrap_or_default())
            .sum::<Decimal>()
            - (current.overlap - self.ordinary.overlap))
    }
}

#[derive(Debug)]
struct Replay {
    last_ms: u64,
    prefix: Result<(), String>,
    net: Decimal,
}

struct Replacement {
    cut: usize,
    qty: Decimal,
}

#[derive(Default)]
struct SliceLedger {
    counts: HashMap<FillKey, usize>,
    parents: HashMap<FillKey, u64>,
    executions: Vec<(FillKey, Decimal)>,
    missing: Vec<(u64, OrderSide, Decimal)>,
}

impl SliceLedger {
    fn add(&mut self, row: &VenueTwap, local: Option<&LocalBoundary>) -> Result<(), String> {
        let mut total = Decimal::ZERO;
        for (index, child) in row.slices.iter().enumerate() {
            let key = FillKey::child(row, index);
            // Retain contradictory evidence in the book. Reject it here,
            // before any replacement, ordinary match or netting, including
            // on a first read and when the parent has left the window.
            if key.time < row.started_at_ms {
                return Err(format!(
                    "TWAP fill gap on {}: parent {} oid {} tid {} filled at {} before venue start {}",
                    row.coin, row.twap_id, key.oid, key.tid, key.time, row.started_at_ms
                ));
            }
            if self
                .parents
                .insert(key, row.twap_id)
                .is_some_and(|prev| prev != row.twap_id)
            {
                return Err(format!("Ambiguous TWAP child {} on {}", key.oid, row.coin));
            }
            *self.counts.entry(key).or_default() += 1;
            total += key.qty;
            self.executions.push((key, child.start_position));
        }
        if total > row.quantity || total > row.executed_quantity {
            return Err(format!(
                "Conflicting TWAP slices for {} on {}",
                row.twap_id, row.coin
            ));
        }
        if row.slices_truncated && total < row.quantity {
            return Err(format!(
                "TWAP {} on {}: 2000-row slice window truncated, proven {total} of {}",
                row.twap_id, row.coin, row.executed_quantity
            ));
        }
        // A partial window may refine an already settled quantity. It
        // must never certify a new delta or establish a cold basis.
        if !total.is_zero()
            && total < row.executed_quantity
            && local
                .into_iter()
                .flat_map(|b| &b.intervals)
                .flat_map(|s| &s.parents)
                .filter(|p| p.id == row.twap_id)
                .map(|p| p.quantity)
                .sum::<Decimal>()
                != row.executed_quantity
        {
            return Err(format!(
                "Missing TWAP slices for {} on {}: proven {total}, observed {}",
                row.twap_id, row.coin, row.executed_quantity
            ));
        }
        if total < row.executed_quantity {
            self.missing
                .push((row.twap_id, row.side, row.executed_quantity - total));
        }
        Ok(())
    }

    fn check_parents(&self, coin: &str, current: &OrdinaryFills) -> Result<(), String> {
        for (key, id) in &current.parent_hints {
            if self.parents.get(key) != Some(id) {
                return Err(format!(
                    "Missing or conflicting TWAP slice on {coin}: parent {id}, oid {}, tid {}",
                    key.oid, key.tid
                ));
            }
        }
        Ok(())
    }

    fn check_ambiguity(
        &self,
        coin: &str,
        current: &OrdinaryFills,
        prior: &OrdinaryFills,
    ) -> Result<(), String> {
        for key in self.counts.keys() {
            if current.unidentified.contains(&key.oid) && !prior.unidentified.contains(&key.oid) {
                return Err(format!(
                    "Unresolved TWAP child {} on {coin}, waiting for real trade identity",
                    key.oid
                ));
            }
        }
        // A known local order or a resting order already imported at the
        // boundary is independent. A newly imported fill may be a child.
        for (id, side, missing) in &self.missing {
            if current.external.iter().any(|cid| {
                !prior.resting.contains(cid)
                    && prior.totals.get(cid) != current.totals.get(cid)
                    && current.totals[cid].is_sign_positive() == (*side == OrderSide::Buy)
            }) {
                return Err(format!(
                    "Missing TWAP slices for {id} on {coin}: {missing} cannot be attributed"
                ));
            }
        }
        Ok(())
    }

    fn verify(
        &self,
        coin: &str,
        ordinary: &mut OrdinaryFills,
        local: Option<&LocalBoundary>,
    ) -> Result<Option<Replay>, String> {
        self.check_parents(coin, ordinary)?;
        let replay = self.replay(coin, ordinary, local)?;
        ordinary.match_slices(&self.counts);
        Ok(replay)
    }

    // Cache iteration order cannot order fills sharing a millisecond.
    // A group must form a single path, with an established starting
    // position for a closed cycle. Never choose an arbitrary edge.
    fn segment(
        coin: &str,
        time: u64,
        trades: Vec<(Decimal, Decimal)>,
        expected: Option<Decimal>,
        fallback: Option<Decimal>,
    ) -> Result<(Decimal, Decimal), String> {
        let gap = || format!("Ambiguous or discontinuous TWAP fills on {coin} at {time}");
        let mut next = HashMap::new();
        let mut ends = HashSet::new();
        for (start, change) in trades {
            let end = start.checked_add(change).ok_or_else(gap)?;
            if next.insert(start, end).is_some() {
                return Err(gap());
            }
            ends.insert(end);
        }
        let mut position = match expected {
            Some(position) => position,
            None => *next
                .keys()
                .filter(|p| !ends.contains(*p))
                .min()
                .or_else(|| fallback.as_ref().filter(|p| next.contains_key(*p)))
                .ok_or_else(gap)?,
        };
        let opening = position;
        while !next.is_empty() {
            position = next.remove(&position).ok_or_else(|| format!(
                    "TWAP fill gap on {coin} at {time}: expected start {position}, {} unlinked fills",
                    next.len()
                ))?;
        }
        Ok((opening, position))
    }

    // Real ordinary fills provide independent boundaries. Subtract
    // prior instances and proven native copies before using them again.
    fn ordinary_changes(
        &self,
        basis: &PositionBasis,
        ordinary: &OrdinaryFills,
    ) -> Vec<(FillKey, Decimal)> {
        let mut previous = HashMap::<_, usize>::new();
        for entry in &basis.ordinary.executions {
            *previous.entry(*entry).or_default() += 1;
        }
        let mut current = Vec::new();
        for &(key, start) in &ordinary.executions {
            if let Some(count) = previous.get_mut(&(key, start))
                && *count > 0
            {
                *count -= 1;
                continue;
            }
            if !self.counts.contains_key(&key) {
                current.push((key, start));
            }
        }
        current
    }

    // With summary-only progress the account change can prove one side
    // but never the portion bought and sold between two equal readings.
    // Charge each gap between independent, newly evidenced fills against
    // the still unverified side. A previous endpoint is not a new witness.
    // Return true only if all of the summary remains after the real fills.
    fn verify_summary_changes(
        &self,
        coin: &str,
        plans: &[&PlanProgress],
        basis: &PositionBasis,
        current: &[(FillKey, Decimal)],
        ordinary_delta: Decimal,
    ) -> Result<bool, String> {
        // Only the venue's plan creation time is a lower bound on
        // execution. Keep each uncovered increment pending until that
        // time, even if the history response has already shown a total.
        let mut pending = Vec::new();
        let (mut buys, mut sells) = (Decimal::ZERO, Decimal::ZERO);
        for p in plans.iter().filter(|p| p.highest.slices.is_empty()) {
            let delta = p.delta();
            if !delta.is_zero() {
                pending.push((p.highest.started_at_ms, delta));
                buys += delta.max(Decimal::ZERO);
                sells += (-delta).max(Decimal::ZERO);
            }
        }
        if pending.is_empty() {
            return Ok(false);
        }
        pending.sort_unstable_by_key(|&(time, _)| time);
        let mut pending = pending.into_iter().peekable();
        let gap = |buy, sell| {
            format!(
                "TWAP fill gap on {coin}: missing execution boundaries for uncovered buy {buy}, sell {sell}"
            )
        };
        // A new detailed parent is also a witness. Its starting
        // position cannot be funded by a summary from a later plan.
        // Reuse the already validated same-millisecond grouping when
        // independent ordinary and native fills share an opening.
        let mut timeline = BTreeMap::<u64, Vec<(Decimal, Decimal)>>::new();
        let mut groups = HashMap::new();
        let mut expected = ordinary_delta;
        for plan in plans
            .iter()
            .filter(|p| !p.delta().is_zero() && !p.highest.slices.is_empty())
        {
            let row = &plan.highest;
            expected += plan.delta();
            for i in plan.verified_children..row.slices.len() {
                let key = FillKey::child(row, i);
                let start = row.slices[i].start_position;
                let trades = timeline.entry(key.time).or_default();
                groups.insert((key.time, start, key.side), trades.len());
                trades.push((start, key.signed()));
            }
        }
        for &(key, start) in current {
            let trades = timeline.entry(key.time).or_default();
            if let Some(&index) = groups.get(&(key.time, start, key.side)) {
                trades[index].1 += key.signed();
            } else {
                trades.push((start, key.signed()));
            }
        }
        // A late replacement of a previous inference carries no extra
        // quantity. Do not use an ambiguous set of copies as a boundary.
        let known: Decimal = timeline.values().flatten().map(|(_, change)| change).sum();
        if known != expected {
            if !timeline.is_empty() || (!buys.is_zero() && !sells.is_zero()) {
                return Err(gap(buys, sells));
            }
            return Ok(false);
        }
        let mut intact = true;
        let (mut available_buy, mut available_sell) = (Decimal::ZERO, Decimal::ZERO);
        let mut position = basis.net;
        for (time, trades) in timeline {
            let (start, end) = Self::segment(coin, time, trades, None, Some(position))?;
            let movement = start - position;
            // Earlier amounts of the same side are fungible here. The
            // prefix sum minus prior draws is the entire feasible amount
            // at this boundary. No later plan can extend that prefix.
            while let Some((_, delta)) = pending.next_if(|&(started, _)| started <= time) {
                available_buy += delta.max(Decimal::ZERO);
                available_sell += (-delta).max(Decimal::ZERO);
            }
            if movement > available_buy || -movement > available_sell {
                return Err(format!(
                    "TWAP fill gap on {coin}: group at {time} starts at {start}, reachable {} to {} with parents already started",
                    position - available_sell,
                    position + available_buy
                ));
            }
            intact &= movement.is_zero();
            available_buy -= movement.max(Decimal::ZERO);
            available_sell -= (-movement).max(Decimal::ZERO);
            buys -= movement.max(Decimal::ZERO);
            sells -= (-movement).max(Decimal::ZERO);
            position = end;
        }
        if !buys.is_zero() && !sells.is_zero() {
            return Err(gap(buys, sells));
        }
        Ok(intact)
    }

    // A venue timestamp may predate the local send clock. Newly observed
    // children still constrain the account, even in that case. Historical
    // copies already identified in ordinary fills are counted by that stream.
    fn has_new_distinct_child(&self, plans: &[&PlanProgress], ordinary: &OrdinaryFills) -> bool {
        plans.iter().any(|p| {
            (p.verified_children..p.highest.slices.len()).any(|i| {
                let key = FillKey::child(&p.highest, i);
                self.counts[&key] > ordinary.trades.get(&key).copied().unwrap_or_default()
            })
        })
    }

    // Match complete streams by cumulative offset in venue order. A
    // partial stream lacks that offset: only an unambiguous placement
    // inside an independently confirmed range can replace a summary.
    fn replacements(
        &self,
        coin: &str,
        intervals: &[CoveredInterval],
    ) -> Result<Vec<Vec<Replacement>>, String> {
        let mut assigned: Vec<Vec<Replacement>> =
            self.executions.iter().map(|_| Vec::new()).collect();
        if intervals.is_empty() {
            return Ok(assigned);
        }
        let mut ranges = HashMap::<_, Vec<_>>::new();
        for (index, span) in intervals.iter().enumerate() {
            for part in &span.parents {
                ranges.entry(part.id).or_default().push((index, part));
            }
        }
        let mut children = HashMap::<_, Vec<_>>::new();
        for (index, &(key, start)) in self.executions.iter().enumerate() {
            let id = self.parents[&key];
            if ranges.contains_key(&id) {
                children.entry(id).or_default().push((index, key, start));
            }
        }
        for (id, mut trades) in children {
            let partial = self.missing.iter().any(|&(parent, _, _)| parent == id);
            trades.sort_unstable_by_key(|&(_, k, start)| {
                (
                    k.time,
                    if k.side == OrderSide::Buy {
                        start
                    } else {
                        -start
                    },
                )
            });
            let mut offset = Decimal::ZERO;
            for (index, key, start) in trades {
                let gap = || {
                    format!(
                        "TWAP fill gap on {coin}: cannot place parent {id} oid {} tid {} from {start} in a verified interval",
                        key.oid, key.tid
                    )
                };
                if partial {
                    let mut candidates = ranges[&id].iter().filter(|(i, part)| {
                        let span = &intervals[*i];
                        key.time >= span.after_ms.unwrap_or_default()
                            && key.qty <= part.quantity
                            && span.distance(start) >= Decimal::ZERO
                            && span.distance(start) + key.qty <= span.distance(span.to)
                    });
                    assigned[index].push(Replacement {
                        cut: candidates.next().ok_or_else(gap)?.0,
                        qty: key.qty,
                    });
                    if candidates.next().is_some() {
                        return Err(gap());
                    }
                } else {
                    // A single venue fill can supersede a smaller reported
                    // cumulative. Split its proof at each watermark, never
                    // its identity or its delivery to the ordinary stream.
                    let end = offset + key.qty;
                    let mut cursor = offset;
                    for &(cut, part) in &ranges[&id] {
                        let limit = part.before + part.quantity;
                        if cursor >= limit || end <= part.before {
                            continue;
                        }
                        if cursor < part.before
                            || assigned[index].last().is_some_and(|p| p.cut + 1 != cut)
                        {
                            return Err(gap());
                        }
                        let qty = end.min(limit) - cursor;
                        assigned[index].push(Replacement { cut, qty });
                        cursor += qty;
                    }
                }
                offset += key.qty;
            }
        }
        Ok(assigned)
    }

    // A cumulative quantity cannot prove the path between two fills. Check
    // all observed children, including covered ones and other parents, before
    // accepting any new boundary or computing cross-stream overlap.
    fn replay(
        &self,
        coin: &str,
        ordinary: &OrdinaryFills,
        local: Option<&LocalBoundary>,
    ) -> Result<Option<Replay>, String> {
        let intervals = local.map_or(&[][..], |b| b.intervals.as_slice());
        if self.executions.is_empty() && intervals.is_empty() {
            return Ok(None);
        }
        let assigned = self.replacements(coin, intervals)?;
        let mut details = vec![Vec::new(); intervals.len()];
        // An execution extending beyond its parent's last covered part
        // continues immediately at that cut, before any subsequent cut.
        let mut suffixes = vec![None; intervals.len()];
        let mut unassigned = HashMap::<u64, Vec<u64>>::new();
        let mut timeline = BTreeMap::<u64, Vec<(Decimal, Decimal)>>::new();
        let mut copies = HashMap::<_, usize>::new();
        let mut groups = HashMap::new();
        for (&(key, start), parts) in self.executions.iter().zip(assigned) {
            *copies.entry((key, start)).or_default() += 1;
            let mut remaining = key.qty;
            let mut start = start;
            let last_cut = parts.last().map(|p| p.cut);
            for Replacement { cut, qty } in parts {
                let piece = FillKey { qty, ..key };
                details[cut].push((self.parents[&key], piece, start));
                remaining -= qty;
                start += piece.signed();
                // No other fill or summary may be inserted inside one
                // real execution, even if it eventually returns to this net.
                if !remaining.is_zero() && start != intervals[cut].to {
                    return Err(format!(
                        "TWAP fill gap on {coin}: oid {} tid {} crosses verified end {} at {start}",
                        key.oid, key.tid, intervals[cut].to
                    ));
                }
            }
            if remaining.is_zero() {
                continue;
            }
            if let Some(cut) = last_cut {
                let suffix = FillKey {
                    qty: remaining,
                    ..key
                };
                if suffixes[cut].replace(suffix).is_some() {
                    return Err(format!(
                        "TWAP fill gap on {coin}: multiple trades cross one boundary"
                    ));
                }
                continue;
            }
            if !intervals.is_empty() {
                unassigned
                    .entry(self.parents[&key])
                    .or_default()
                    .push(key.time);
            }
            let key = FillKey {
                qty: remaining,
                ..key
            };
            let trades = timeline.entry(key.time).or_default();
            // Only an independent ordinary trade can join a child at the
            // same opening. Two children with that opening are ambiguous.
            if groups
                .insert((key.time, start, key.side), trades.len())
                .is_some()
            {
                return Err(format!(
                    "Ambiguous or discontinuous TWAP fills on {coin} at {}",
                    key.time
                ));
            }
            trades.push((start, key.signed()));
        }
        let mut matched = HashMap::<_, usize>::new();
        let mut peers = HashMap::new();
        let first_child = self.executions.iter().map(|(key, _)| key.time).min();
        // The latest account image includes earlier ordinary trades in
        // its quantity, but they still constrain the path of late children.
        // Re-anchoring must not discard them even before the first cut.
        let submissions = local.map_or(&[][..], |b| b.submissions.as_slice());
        let since = submissions.first().map(|s| s.at_ms);
        for &(key, start) in &ordinary.executions {
            if first_child.is_none_or(|first| key.time < first)
                && since.is_none_or(|time| key.time < time)
            {
                continue;
            }
            if let Some(count) = copies.get_mut(&(key, start))
                && *count > 0
            {
                *count -= 1;
                *matched.entry(key).or_default() += 1;
                continue;
            }
            // Imported independent trades can share a child's millisecond,
            // direction and opening image. The group's signed endpoint is
            // the next trade's opening, even on a later replay. Never fold
            // a conflicting copy, or two different child executions.
            let trades = timeline.entry(key.time).or_default();
            if since.is_some_and(|time| key.time >= time)
                && !self.counts.contains_key(&key)
                && let Some(&index) = groups.get(&(key.time, start, key.side))
            {
                trades[index].1 += key.signed();
                peers.insert(key, index);
            } else {
                trades.push((start, key.signed()));
            }
        }
        let group_ends: HashMap<_, _> = peers
            .into_iter()
            .map(|(key, index)| {
                let (start, change) = timeline[&key.time][index];
                ((key, start), start + change)
            })
            .collect();

        // Split trades can share all five fields. Do not silently count
        // a conflicting pre-fill position as an independent execution.
        for (key, count) in &self.counts {
            let common = (*count).min(ordinary.trades.get(key).copied().unwrap_or_default());
            if matched.get(key).copied().unwrap_or_default() != common {
                return Err(format!(
                    "Conflicting TWAP start position on {coin}, oid {}, tid {}",
                    key.oid, key.tid
                ));
            }
        }

        // Merge real executions with the original ordered account cuts.
        // A cut stays in the path even when the first or last child is
        // the only visible trade. Its details replace quantity in place.
        let last_ms = timeline
            .last_key_value()
            .map(|(&time, _)| time)
            .max(self.executions.iter().map(|(k, _)| k.time).max());
        let Some(last_ms) = last_ms else {
            return Ok(None);
        };
        let mut expected = None;
        // Each checkpoint belongs at the join between two steps, or
        // at the opening/end of the path. Test every join before allowing
        // credit, including when history starts before the first submit.
        let mut pending = submissions.iter().peekable();
        let mut prefix = Ok(());
        let mut cross = |position: Decimal,
                         cuts: usize,
                         time: u64,
                         between: bool,
                         last_group: Option<u64>| {
            while let Some(s) = pending.next_if(|s| s.cuts <= cuts && s.at_ms <= time) {
                if position != s.net {
                    let gap = format!(
                        "TWAP fill gap on {coin}: submission at {} verified {}, replay reached {position}",
                        s.at_ms, s.net
                    );
                    // A disagreement between two steps contradicts the
                    // path even when their signed changes cancel. At its
                    // edges a true increment can still be proved in full,
                    // but cannot be deducted as an already counted prefix.
                    // A shared opening has two observed endpoints. A
                    // checkpoint at the private fill can precede the
                    // complete group, but cannot credit the missing child.
                    let private_tip = s.ordinary_tip.is_some_and(|entry| {
                        Some(entry.0.time) == last_group
                            && group_ends.get(&entry) == Some(&position)
                    });
                    if between && !private_tip {
                        return Err(gap);
                    }
                    if private_tip && pending.peek().is_some() {
                        continue;
                    }
                    if prefix.is_ok() {
                        prefix = Err(gap);
                    }
                }
            }
            Ok(())
        };
        let mut previous_ms = 0;
        let mut last_group = None;
        let mut steps = intervals
            .iter()
            .zip(details)
            .enumerate()
            .map(|(index, (span, fills))| (index, span, fills, span.follows(&unassigned)))
            .peekable();
        let mut real = timeline.into_iter().peekable();
        while steps.peek().is_some() || real.peek().is_some() {
            let next = real.peek().map(|&(time, _)| time);
            if let Some((index, span, fills, _)) = steps.next_if(|(_, _, _, after)| {
                next.is_none_or(|time| after.is_none_or(|last| last < time))
            }) {
                if let Some(position) = expected
                    && position != span.from
                {
                    return Err(format!(
                        "TWAP fill gap on {coin}: covered interval starts at {}, previous end {position}",
                        span.from
                    ));
                }
                cross(
                    span.from,
                    index,
                    u64::MAX,
                    expected.is_some(),
                    last_group.take(),
                )?;
                previous_ms = span.verify(coin, fills, previous_ms)?;
                let mut end = span.to;
                if let Some(tail) = suffixes[index] {
                    if previous_ms != tail.time {
                        return Err(format!(
                            "TWAP fill gap on {coin}: another execution interrupts oid {} tid {}",
                            tail.oid, tail.tid
                        ));
                    }
                    end += tail.signed();
                }
                expected = Some(end);
                continue;
            }
            let (time, trades) = real.next().expect("remaining trades");
            if time < previous_ms {
                return Err(format!(
                    "TWAP fill gap on {coin}: group at {time} precedes verified interval ending no earlier than {previous_ms}"
                ));
            }
            // A closed group has no source vertex. Only the already
            // established net at or before this group can select its start.
            let cuts = steps.peek().map_or(intervals.len(), |step| step.0);
            let fallback = expected.or_else(|| {
                submissions
                    .iter()
                    .rev()
                    .find(|s| s.at_ms <= time && s.cuts <= cuts)
                    .map(|s| s.net)
            });
            let (start, position) = Self::segment(coin, time, trades, expected, fallback)?;
            cross(start, cuts, time, expected.is_some(), last_group)?;
            last_group = Some(time);
            expected = Some(position);
            previous_ms = time;
        }
        let net = expected.expect("nonempty ledger");
        cross(net, intervals.len(), u64::MAX, false, last_group)?;
        Ok(Some(Replay {
            last_ms,
            prefix,
            net,
        }))
    }

    fn complete_replay<'a>(
        &self,
        coin: &str,
        replay: Option<&'a Replay>,
    ) -> Result<&'a Replay, String> {
        if let Some((id, _, qty)) = self.missing.first() {
            return Err(format!(
                "Missing initial TWAP slices for {id} on {coin}: {qty} uncovered"
            ));
        }
        replay.ok_or_else(|| format!("No initial TWAP boundary for {coin}"))
    }
}

struct PlanProgress {
    highest: VenueTwap,
    // Only advanced by a successfully verified account image.
    covered: Decimal,
    // Children are append-only. A newly proved execution can expose a
    // gap or an overlap conflict even at an unchanged parent cumulative.
    verified_children: usize,
}

impl PlanProgress {
    fn needs_verification(&self) -> bool {
        self.highest.slices.len() != self.verified_children || !self.delta().is_zero()
    }

    fn delta(&self) -> Decimal {
        let qty = self.highest.executed_quantity - self.covered;
        if self.highest.side == OrderSide::Buy {
            qty
        } else {
            -qty
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HoldSource {
    Local,
    // A first read during close protects openings immediately, without
    // assigning any of the existing position to the external plan.
    Observed,
    // Recovery established an account-level reservation. Its owner is
    // unknown, so it still competes with exits until terminal verification.
    Restored,
}

struct TwapHold {
    order: ProposedRiskOrder,
    coin: String,
    minutes: u32,
    randomize: bool,
    last: Option<VenueTwap>,
    source: HoldSource,
}

impl TwapHold {
    fn external(row: VenueTwap, order: ProposedRiskOrder, source: HoldSource) -> Self {
        Self {
            order,
            coin: row.coin.clone(),
            minutes: row.minutes,
            randomize: row.randomize,
            last: Some(row),
            source,
        }
    }

    fn matches(&self, row: &VenueTwap) -> bool {
        row.coin == self.coin
            && row.quantity == self.order.quantity
            && row.side == self.order.side
            && row.reduce_only == self.order.reduce_only
            && row.minutes == self.minutes
            && row.randomize == self.randomize
            && self.last.as_ref().is_none_or(|prev| {
                prev.started_at_ms == row.started_at_ms
                    && prev.updated_at_ms <= row.updated_at_ms
                    && prev.executed_quantity <= row.executed_quantity
            })
    }
}

struct PendingTwap {
    hold: TwapHold,
    before: HashSet<u64>,
    candidates: HashSet<u64>,
    submitted_ms: u64,
    unknown_ms: Option<u64>,
    cancel_on_ack: bool,
}

impl PendingTwap {
    fn candidate(&self, row: &VenueTwap, until: u64) -> bool {
        row.twap_id != 0
            && !self.before.contains(&row.twap_id)
            && (self.submitted_ms..=until).contains(&row.started_at_ms)
            && self.hold.matches(row)
    }
}

fn same_plan(a: &VenueTwap, b: &VenueTwap) -> bool {
    a.started_at_ms == b.started_at_ms
        && a.coin == b.coin
        && a.side == b.side
        && a.quantity == b.quantity
        && a.reduce_only == b.reduce_only
        && a.minutes == b.minutes
        && a.randomize == b.randomize
}

fn merge_slices(prev: &mut VenueTwap, row: &VenueTwap) -> bool {
    if !row.slices.is_empty() {
        let mut known: HashSet<_> = prev.slices.iter().copied().collect();
        let before = known.len();
        prev.slices
            .extend(row.slices.iter().copied().filter(|s| known.insert(*s)));
        if known.len() > before {
            let total: Decimal = prev.slices.iter().map(|s| s.qty).sum();
            if total > prev.executed_quantity {
                prev.executed_quantity = total;
                prev.executed_notional = prev.slices.iter().map(|s| s.qty * s.price).sum();
                let observed = if same_plan(prev, row) {
                    row.updated_at_ms
                } else {
                    // Do not import a conflicting history timestamp.
                    row.slices.iter().map(|s| s.time).max().unwrap_or_default()
                };
                prev.updated_at_ms = prev.updated_at_ms.max(observed);
            }
            return true;
        }
    }
    false
}

impl TwapBook {
    // Evidence belongs to the attempt. Recording an observation never consumes
    // the attempt or releases risk, even if the following account read fails.
    fn observe(&mut self, history: &[VenueTwap]) {
        for row in history {
            if let Some(p) = &mut self.pending
                && p.candidate(
                    row,
                    p.unknown_ms
                        .unwrap_or_else(|| get_atomic_clock_realtime().get_time_ms()),
                )
                && p.candidates.insert(row.twap_id)
            {
                self.observation += 1;
            }
            let Some(progress) = self.progress.get_mut(&row.twap_id) else {
                self.progress.insert(
                    row.twap_id,
                    PlanProgress {
                        highest: row.clone(),
                        covered: Decimal::ZERO,
                        verified_children: 0,
                    },
                );
                self.observation += 1;
                continue;
            };
            let prev = &mut progress.highest;
            if !same_plan(prev, row) {
                // Invalidate an in-flight read without mixing two identities.
                self.conflicts.insert(row.twap_id);
                self.observation += 1;
                continue;
            }
            if self.conflicts.remove(&row.twap_id) {
                self.observation += 1;
            }
            self.observation += merge_slices(prev, row) as u64;
            let advanced = row.executed_quantity > prev.executed_quantity;
            let ended = prev.is_active() && !row.is_active();
            if advanced {
                prev.executed_quantity = row.executed_quantity;
                prev.executed_notional = row.executed_notional;
            }
            if ended {
                prev.status.clone_from(&row.status);
            }
            if advanced || ended {
                prev.updated_at_ms = prev.updated_at_ms.max(row.updated_at_ms);
                self.observation += 1;
            }
        }
    }

    // A zero/partial terminal row can race its last child. Sample once
    // more after release even when the history itself did not change.
    fn terminal_follow_up(&self) -> bool {
        self.slice_read.as_ref().is_some_and(|last| !last.retried)
            && self
                .progress
                .values()
                .any(|p| !p.highest.is_active() && p.highest.executed_quantity < p.highest.quantity)
    }

    fn has_uncovered_terminal(&self) -> bool {
        self.progress
            .values()
            .any(|p| !p.highest.is_active() && p.needs_verification())
    }

    pub(super) fn unconfirmed_count(&self) -> u32 {
        self.pending.is_some().into()
    }

    fn mark_for_cancel(&mut self, scope: Option<InstrumentId>) -> bool {
        if let Some(pending) = &mut self.pending
            && scope.is_none_or(|id| id == pending.hold.order.instrument_id)
        {
            pending.cancel_on_ack = true;
            return true;
        }
        false
    }

    // Hyperliquid has no TWAP CLOID. Never match on market, price or quantity
    // alone. Only consider IDs new to this serialized submission, with every
    // immutable request field and venue start inside the dispatch interval.
    fn recovery_binding(&self, history: &[VenueTwap]) -> Option<(ClientOrderId, u64)> {
        let pending = self.pending.as_ref()?;
        let until = pending.unknown_ms?;
        let mut candidates = history.iter().filter(|row| {
            pending.candidate(row, until)
                && pending.candidates.iter().all(|&id| id == row.twap_id)
                && !self.live.contains_key(&row.twap_id)
                && !self.terminal.contains(&row.twap_id)
        });
        let row = candidates.next()?;
        candidates
            .next()
            .is_none()
            .then_some((pending.hold.order.client_order_id, row.twap_id))
    }

    fn unclaimed_active(&self) -> impl Iterator<Item = &VenueTwap> {
        self.progress.values().map(|p| &p.highest).filter(|r| {
            r.is_active()
                && !self.live.contains_key(&r.twap_id)
                && !self.terminal.contains(&r.twap_id)
        })
    }

    pub(super) fn has_unclaimed_active(&self) -> bool {
        self.unclaimed_active().next().is_some()
    }

    fn changed(&self, history: &[VenueTwap]) -> bool {
        self.has_unclaimed_active()
            || self.has_uncovered_terminal()
            || !self.conflicts.is_empty()
            || self.progress.values().any(|p| {
                (p.highest.is_active() && p.needs_verification())
                    || (p.highest.slices_truncated
                        && p.highest.executed_quantity < p.highest.quantity)
            })
            || self.recovery_binding(history).is_some()
            || history.iter().any(|row| {
                if self.terminal.contains(&row.twap_id) {
                    return !same_plan(&self.progress[&row.twap_id].highest, row);
                }
                self.live.get(&row.twap_id).map_or_else(
                    || row.is_active(),
                    |hold| !row.is_active() || !hold.matches(row),
                )
            })
    }
}

pub(super) struct TwapSnapshot {
    has_progress: bool,
    history: Vec<VenueTwap>,
    restored: HashMap<u64, ProposedRiskOrder>,
    binding: Option<(ClientOrderId, u64)>,
    observation: u64,
    settled: HashMap<String, PositionBasis>,
}

impl TwapSnapshot {
    pub(super) fn needs_fresh_positions(&self) -> bool {
        // Neither history timestamps nor the age of an HTTP response prove coverage.
        self.has_progress
    }
}

fn attempt_id() -> ClientOrderId {
    ClientOrderId::from(format!("TWAP-{}", UUID4::new()).as_str())
}

fn check_position(
    side: OrderSide,
    qty: Decimal,
    position: Option<(OrderSide, Decimal)>,
) -> Result<(), CommandError> {
    let Some((direction, size)) = position else {
        return Err(CommandError::new(
            "no_open_position",
            "Reduce-only TWAP requires an open position",
        ));
    };
    if direction == side || qty > size {
        return Err(invalid(
            "Reduce-only TWAP must oppose the position and cannot exceed its size",
        ));
    }
    Ok(())
}

fn check_quote(
    quote: QuoteTick,
    id: InstrumentId,
    now: u64,
    budget: Duration,
) -> Result<Duration, CommandError> {
    if quote.instrument_id != id
        || !quote.bid_price.is_positive()
        || quote.bid_price > quote.ask_price
        || quote.ts_event.as_u64() > now
    {
        return Err(CommandError::new(
            "quote_invalid",
            "Invalid TWAP reference quote",
        ));
    }
    quote_budget_remaining(&quote, now, budget)
        .filter(|left| !left.is_zero())
        .ok_or_else(|| CommandError::new("quote_stale", "TWAP reference quote expired"))
}

fn plan_size(
    inst: &InstrumentAny,
    amount: Amount,
    quote: QuoteTick,
    side: OrderSide,
) -> Result<Decimal, CommandError> {
    let price = if side == OrderSide::Buy {
        quote.ask_price
    } else {
        quote.bid_price
    };
    let base = match amount {
        Amount::Base(n) => Some(n),
        Amount::QuoteUsd(n) => n.checked_div(price.as_decimal()),
        Amount::Percent(_) => None,
    }
    .filter(|n| *n > Decimal::ZERO)
    .ok_or_else(|| invalid("TWAP requires a positive quantity or USD amount"))?;
    let qty = inst
        .try_make_qty_from_decimal(base, Some(true))
        .map_err(invalid)?;
    let size = qty.as_decimal();
    if qty.is_zero()
        || (matches!(amount, Amount::Base(_)) && size != base)
        || inst.min_quantity().is_some_and(|min| qty < min)
        || inst.max_quantity().is_some_and(|max| qty > max)
    {
        return Err(invalid(
            "TWAP quantity must be on the instrument size grid and within its limits",
        ));
    }
    if size
        .checked_mul(price.as_decimal())
        .is_none_or(|n| n < Decimal::from(100))
    {
        return Err(invalid(
            "Native TWAP requires at least 100 USD after rounding to the quantity step",
        ));
    }
    Ok(size)
}

fn proposed(
    quote: QuoteTick,
    request: VenueTwapRequest,
) -> Result<ProposedRiskOrder, CommandError> {
    // Reserve the whole schedule with the venue's 3% slice slippage allowance.
    // A TWAP has no fixed price for the full duration.
    let price = if request.side == OrderSide::Buy {
        quote.ask_price
    } else {
        quote.bid_price
    };
    let notional = price
        .as_decimal()
        .checked_mul(Decimal::new(103, 2))
        .and_then(|p| p.checked_mul(request.quantity))
        .ok_or_else(|| invalid("TWAP notional overflow"))?;
    Ok(ProposedRiskOrder {
        client_order_id: attempt_id(),
        instrument_id: quote.instrument_id,
        strategy_id: None,
        side: request.side,
        price,
        quantity: request.quantity,
        reduce_only: request.reduce_only,
        notional: Some(notional),
        is_resting_limit: false,
    })
}

impl LiveNodeContext {
    fn external_reservation(
        &self,
        row: &VenueTwap,
        id: InstrumentId,
        quote: QuoteTick,
    ) -> Result<ProposedRiskOrder, CommandError> {
        let book = self.order_book_freshness(id, Some(quote));
        check_quote(
            quote,
            id,
            book.now_ns,
            self.execution
                .risk_gate
                .price_freshness_budget()
                .unwrap_or(Duration::from_secs(10)),
        )?;
        let request = VenueTwapRequest {
            side: row.side,
            quantity: row.quantity,
            minutes: row.minutes,
            randomize: row.randomize,
            reduce_only: row.reduce_only,
        };
        proposed(quote, request)
    }

    // A protective exit must not require proof of every active parent's
    // fills. On a held instrument, reserve the entire schedule immediately
    // from a fresh quote, without marking any fill covered. Ambiguity or
    // missing prices fall back to the normal blocked recovery path.
    fn reserve_before_exit(&self) {
        let Ok(_guard) = self.execution.reconcile_lock.try_lock() else {
            return;
        };
        if self.require_current_account().is_err() || self.is_nuke_in_progress() {
            return;
        }
        let mut book = self.execution.twaps.borrow_mut();
        if book.pending.is_some() || !book.conflicts.is_empty() {
            return;
        }
        let rows: Vec<_> = book.unclaimed_active().cloned().collect();
        for row in rows {
            let Ok(inst) = self.resolve_instrument(&row.coin) else {
                continue;
            };
            let id = inst.id();
            let net: Decimal = self
                .node
                .cache
                .borrow()
                .positions_open_refs(None, Some(&id), None, Some(&self.account_id), None)
                .iter()
                .map(|p| p.signed_decimal_qty())
                .sum();
            // A competing schedule already vetoes this exit. Leave it
            // unclaimed under the opening block until full recovery.
            if inst.raw_symbol().as_str() != row.coin
                || net.is_zero()
                || (row.executed_quantity < row.quantity
                    && (row.side == OrderSide::Sell) == net.is_sign_positive())
            {
                continue;
            }
            let Ok(order) = self
                .cached_quote(&inst)
                .and_then(|q| self.external_reservation(&row, id, q))
            else {
                continue;
            };
            self.execution.risk_gate.restore_native_reservation(&order);
            book.live.insert(
                row.twap_id,
                TwapHold::external(row, order, HoldSource::Observed),
            );
        }
    }

    // A new opening-only hold with no executable remainder cannot
    // consume exit capacity. Never waive a restored account reservation.
    pub(super) fn exhausted_observed_twap(&self, cid: ClientOrderId) -> bool {
        let book = self.execution.twaps.borrow();
        book.live.iter().any(|(id, hold)| {
            hold.source == HoldSource::Observed
                && hold.order.client_order_id == cid
                && !book.conflicts.contains(id)
                && book.progress.get(id).is_some_and(|p| {
                    let row = &p.highest;
                    row.is_active() && hold.matches(row) && row.executed_quantity == row.quantity
                })
        })
    }

    // Native schedules are absent from the ordinary open-order endpoint.
    // Check for an external exit that arrived since the last account sync.
    pub(super) async fn unverified_close_twaps(
        &self,
    ) -> Result<HashSet<(String, OrderSide)>, CommandError> {
        if !self.venue.live_execution_enabled || self.venue.adapter.is_none() {
            return Ok(HashSet::new());
        }
        self.twap_history(true).await?;
        // A close can be the very first reader, even when the account is
        // flat. Resolve a newly discovered hold through the normal account
        // snapshot before sizing exits. A terminal observation by itself
        // cannot remove a previously restored hold from close capacity.
        let reconcile = {
            let book = self.execution.twaps.borrow();
            book.live.iter().any(|(id, hold)| {
                hold.source != HoldSource::Local
                    && book
                        .progress
                        .get(id)
                        .is_some_and(|p| !p.highest.is_active())
            })
        };
        if reconcile {
            self.request_twap_sync();
            self.reconcile_account_recovery_if_needed()
                .await
                .map_err(|e| CommandError::new("recovery_in_progress", e))?;
        }
        let book = self.execution.twaps.borrow();
        if let Some(id) = book.conflicts.iter().next() {
            return Err(invalid(format!("Conflicting TWAP identity {id}")));
        }
        // History is bounded. Absence on a later read cannot revoke an
        // observed competing exit. Local holds are already sized by risk.
        let unverified = book
            .progress
            .values()
            .map(|p| &p.highest)
            .filter(|row| {
                row.is_active()
                    && row.executed_quantity < row.quantity
                    && !book.terminal.contains(&row.twap_id)
                    && !book
                        .live
                        .get(&row.twap_id)
                        .is_some_and(|h| h.source == HoldSource::Local && h.matches(row))
            })
            .map(|r| (r.coin.clone(), r.side))
            .collect();
        if book.has_uncovered_terminal() {
            self.request_twap_sync();
        }
        Ok(unverified)
    }

    pub(super) fn local_reduce_twaps(
        &self,
        id: InstrumentId,
        side: OrderSide,
    ) -> HashMap<ClientOrderId, Decimal> {
        let book = self.execution.twaps.borrow();
        book.live
            .iter()
            .map(|(id, hold)| {
                (
                    hold,
                    book.progress.get(id).map_or(Decimal::ZERO, |p| p.covered),
                )
            })
            .chain(book.pending.iter().map(|p| (&p.hold, Decimal::ZERO)))
            .filter(|(h, _)| {
                h.source == HoldSource::Local
                    && h.order.instrument_id == id
                    && h.order.side == side
                    && h.order.reduce_only
            })
            // An observed slice still competes with other exits until the
            // corresponding position movement has been verified.
            .map(|(h, covered)| (h.order.client_order_id, h.order.quantity - covered))
            .collect()
    }

    pub(crate) fn twap_in_flight(&self) -> bool {
        self.execution.twaps.borrow().pending.is_some()
    }

    pub(crate) fn cancel_pending_twap(&self, scope: Option<InstrumentId>) -> bool {
        self.execution.twaps.borrow_mut().mark_for_cancel(scope)
    }

    fn require_live_twap(&self) -> Result<(), CommandError> {
        if !self.venue.live_execution_enabled || self.venue.adapter.is_none() {
            return Err(CommandError::new(
                "unsupported_venue",
                "Native TWAP requires a live Hyperliquid account",
            ));
        }
        Ok(())
    }

    fn start_history_read(&self) -> HistoryRead<'_> {
        let mut book = self.execution.twaps.borrow_mut();
        book.readers += 1;
        book.observation += 1;
        HistoryRead(self)
    }

    async fn twap_history(&self, closing: bool) -> Result<Vec<VenueTwap>, CommandError> {
        self.require_live_twap()?;
        let _reading = self.start_history_read();
        let history = venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_twap_history(),
            "exchange_query_timeout",
            "TWAP history timed out",
        )
        .await?;
        self.record_twap_evidence(&history);
        if closing {
            self.reserve_before_exit();
        }
        self.guard_unclaimed_twaps();
        Ok(history)
    }

    pub(super) async fn query_twaps(
        &self,
        instrument: Option<&InstrumentAny>,
        id: Option<u64>,
    ) -> Result<Vec<TwapHistoryEntry>, CommandError> {
        if id == Some(0) {
            return Err(invalid("TWAP ID must be positive"));
        }
        self.require_live_twap()?;
        let _reading = self.start_history_read();
        let history = venue_query(
            self.read_twap_progress(
                self.venue.require_adapter(self.primary_venue)?.as_ref(),
                true,
            ),
            "exchange_query_timeout",
            "TWAP progress query timed out",
        )
        .await?;
        self.request_sync_if_changed(&history);
        Ok(history
            .into_iter()
            .filter(|r| {
                id.is_none_or(|id| id == r.twap_id)
                    && instrument.is_none_or(|i| i.raw_symbol().as_str() == r.coin)
            })
            .take(50)
            .map(|r| TwapHistoryEntry {
                twap_id: r.twap_id,
                coin: r.coin,
                status: r.status,
                side: if r.side == OrderSide::Buy {
                    Side::Buy
                } else {
                    Side::Sell
                },
                size: r.quantity,
                executed_size: r.executed_quantity,
                executed_notional: r.executed_notional,
                minutes: r.minutes,
                randomize: r.randomize,
                reduce_only: r.reduce_only,
                ts_ms: r.updated_at_ms,
            })
            .collect())
    }

    pub(super) async fn execute_twap(
        &self,
        cmd: &TwapCmd,
        inst: &InstrumentAny,
    ) -> Result<ExchangeResult, CommandError> {
        self.require_live_twap()?;
        match cmd {
            TwapCmd::Buy(args) => self.place_twap(inst, Side::Buy, args).await,
            TwapCmd::Sell(args) => self.place_twap(inst, Side::Sell, args).await,
            TwapCmd::Cancel { twap_id, .. } => self.cancel_twap(inst, *twap_id).await,
        }
    }

    fn admit_twap(
        &self,
        quote: QuoteTick,
        request: VenueTwapRequest,
        book: &velo_engine_core::risk_guard::OrderBookFreshness,
    ) -> Result<ProposedRiskOrder, CommandError> {
        let risk = proposed(quote, request)?;
        let check = OpeningPriceCheck {
            instrument_id: risk.instrument_id,
            side: risk.side,
            quantity: request.quantity,
            reduce_only: request.reduce_only,
            worst_exec_price: risk.price.as_decimal()
                * Decimal::new(
                    if request.side == OrderSide::Buy {
                        103
                    } else {
                        97
                    },
                    2,
                ),
        };
        self.execution.risk_gate.admit_with_price_guard(
            std::slice::from_ref(&risk),
            &[check],
            Some(book),
            1,
        )?;
        Ok(risk)
    }

    fn require_no_pending_twap(&self) -> Result<(), CommandError> {
        if let Some(pending) = &self.execution.twaps.borrow().pending {
            let reason = if pending.candidates.len() > 1 {
                "Multiple venue plans match this request and its identity remains ambiguous."
            } else {
                "Unconfirmed TWAP submission."
            };
            return Err(CommandError::new(
                "twap_unconfirmed",
                format!("{reason} Check query twap and positions. Do not resubmit automatically."),
            ));
        }
        Ok(())
    }

    async fn place_twap(
        &self,
        inst: &InstrumentAny,
        side: Side,
        args: &TwapArgs,
    ) -> Result<ExchangeResult, CommandError> {
        if !(TWAP_MIN_MINUTES..=TWAP_MAX_MINUTES).contains(&args.minutes) {
            return Err(invalid("TWAP duration must be 5 to 10080 whole minutes"));
        }
        // Report the unresolved original attempt even when that same
        // ambiguity is keeping the general opening gate closed.
        self.require_no_pending_twap()?;
        self.require_current_account()?;
        let adapter = self.venue.require_adapter(self.primary_venue)?;
        let handle = adapter.execution_handle().ok_or_else(|| {
            CommandError::new("execution_unavailable", "Missing TWAP execution connection")
        })?;
        let quote = self.query_venue_quote(inst).await?;
        // Serialize admission and binding with account snapshots. Never hold a
        // Cache or TWAP book borrow across the exchange acknowledgement.
        let _lock = self.execution.reconcile_lock.lock().await;
        self.require_current_account()?;
        if self.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Emergency stop in progress",
            ));
        }
        self.require_no_pending_twap()?;
        let history = self.twap_history(false).await?;
        self.request_sync_if_changed(&history);
        let before = {
            let book = self.execution.twaps.borrow();
            book.progress
                .keys()
                .chain(book.live.keys())
                .copied()
                .collect()
        };
        self.require_current_account()?;
        if self.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Emergency stop in progress",
            ));
        }
        let book = self.order_book_freshness(inst.id(), Some(quote));
        let remaining = check_quote(
            quote,
            inst.id(),
            book.now_ns,
            self.execution
                .risk_gate
                .price_freshness_budget()
                .unwrap_or(Duration::from_secs(10)),
        )?;
        let deadline = Instant::now() + remaining;
        let size = plan_size(inst, args.amount, quote, side.into())?;
        if args.reduce_only {
            check_position(
                side.into(),
                size,
                self.sizing_inputs(inst, false, true)?.position,
            )?;
        }
        let request = VenueTwapRequest {
            side: side.into(),
            quantity: size,
            reduce_only: args.reduce_only,
            minutes: args.minutes,
            randomize: args.randomize,
        };
        let guard = handle
            .gates
            .acquire_order_guard(!args.reduce_only)
            .and_then(|guard| guard.with_pre_send_deadline(deadline, OrderDenial::QuoteStale))
            .map_err(|e| venue_err_to_cmd(e.into()))?;
        // Validate the baseline before reserving risk. The private stream
        // may already have advanced by the time the ACK arrives.
        let basis = {
            let cache = self.node.cache.borrow();
            let positions = cache.positions_open_refs(
                None,
                Some(&inst.id()),
                None,
                Some(&self.account_id),
                None,
            );
            let net = positions.iter().map(|p| p.signed_decimal_qty()).sum();
            let owner = match positions.as_slice() {
                [p] if args.reduce_only
                    && velo_engine_core::risk_guard::verified_position_owner(&cache, p) =>
                {
                    Some(ReductionOwner {
                        retired: HashSet::new(),
                        pid: p.id,
                        opening: p.opening_order_id,
                        since_ns: get_atomic_clock_realtime().get_time_ns().as_u64(),
                        adjustment: Decimal::ZERO,
                        last_repair: None,
                    })
                }
                _ => None,
            };
            let mut ordinary = self
                .ordinary_fills(inst.id())
                .map_err(|e| CommandError::new("recovery_in_progress", e))?;
            let book = self.execution.twaps.borrow();
            let symbol = inst.raw_symbol();
            let coin = symbol.as_str();
            let mut children = SliceLedger::default();
            let basis = book.position_basis.get(coin);
            let prior = basis.and_then(|b| b.local.as_ref());
            // Re-anchor only after the fresh history and opening gate have
            // ruled out unverified changes. Concurrent plans must retain the
            // original reduction proof, including already applied repairs.
            let owner = if book
                .live
                .values()
                .any(|h| h.order.instrument_id == inst.id())
            {
                basis.and_then(|b| b.owner.clone())
            } else {
                owner
            };
            let mut submissions = prior.map(|b| b.submissions.clone()).unwrap_or_default();
            submissions.push(Submission {
                at_ms: get_atomic_clock_realtime().get_time_ms(),
                net,
                cuts: prior.map_or(0, |b| b.intervals.len()),
                ordinary_tip: ordinary.tip(net),
            });
            let mut local = LocalBoundary {
                submissions,
                intervals: prior.map(|b| b.intervals.clone()).unwrap_or_default(),
                earlier: book
                    .live
                    .iter()
                    .filter(|(_, h)| h.order.instrument_id == inst.id())
                    .map(|(id, _)| *id)
                    .collect(),
            };
            for progress in book.progress.values().filter(|p| p.highest.coin == coin) {
                local.earlier.insert(progress.highest.twap_id);
                children
                    .add(&progress.highest, prior)
                    .map_err(|e| CommandError::new("recovery_in_progress", e))?;
            }
            children
                .verify(coin, &mut ordinary, prior)
                .map_err(|e| CommandError::new("recovery_in_progress", e))?;
            PositionBasis {
                net,
                local: Some(local),
                ordinary,
                owner,
            }
        };
        let risk = self.admit_twap(quote, request, &book)?;
        let cid = risk.client_order_id;
        self.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert(inst.raw_symbol().to_string(), basis);
        self.execution.twaps.borrow_mut().pending = Some(PendingTwap {
            hold: TwapHold {
                order: risk,
                coin: inst.raw_symbol().to_string(),
                minutes: args.minutes,
                randomize: args.randomize,
                last: None,
                source: HoldSource::Local,
            },
            before,
            submitted_ms: get_atomic_clock_realtime().get_time_ms(),
            candidates: HashSet::new(),
            unknown_ms: None,
            cancel_on_ack: false,
        });
        let audit = |action: &str, id| {
            self.execution
                .audit_log
                .record(AuditRecord::now(AuditEvent::NativeTwap {
                    action: action.to_owned(),
                    attempt_id: Some(cid.to_string()),
                    twap_id: id,
                    instrument_id: inst.id().to_string(),
                    side: side.to_string(),
                    qty: size.to_string(),
                    minutes: args.minutes,
                    randomize: args.randomize,
                    reduce_only: args.reduce_only,
                }))
        };
        audit("submit", None);
        let id = match adapter.submit_twap(inst, request, guard).await {
            Ok(id) => id,
            Err(err) => {
                if matches!(err, VenueError::OutcomeUnknown { .. }) {
                    self.execution
                        .twaps
                        .borrow_mut()
                        .pending
                        .as_mut()
                        .expect("serialized TWAP")
                        .unknown_ms = Some(get_atomic_clock_realtime().get_time_ms());
                    audit("unknown", None);
                    self.request_twap_sync();
                } else {
                    self.execution.twaps.borrow_mut().pending = None;
                    self.execution.risk_gate.release(&cid);
                    audit("rejected", None);
                }
                return Err(venue_err_to_cmd(err));
            }
        };
        let canceled_during_submission = {
            let mut book = self.execution.twaps.borrow_mut();
            let pending = book.pending.take().expect("serialized TWAP");
            if book.live.contains_key(&id)
                || book.terminal.contains(&id)
                || pending.before.contains(&id)
            {
                book.pending = Some(pending);
                audit("conflicting_ack", Some(id));
                self.request_twap_sync();
                return Err(CommandError::new(
                    "twap_unconfirmed",
                    "Venue returned an already known TWAP ID",
                ));
            }
            book.local_ids.insert(id);
            book.live.insert(id, pending.hold);
            pending.cancel_on_ack
        };
        audit("accepted", Some(id));
        // The emergency sweep may predate the first visible history row, or
        // may even have finished by the time this acknowledgement arrives.
        if canceled_during_submission {
            let result = adapter.cancel_twap(inst, id).await;
            self.request_twap_sync();
            let outcome = if result.is_ok() {
                "cancel acknowledged"
            } else {
                "cancel unconfirmed"
            };
            audit(outcome, Some(id));
            return Err(CommandError::new(
                "twap_interrupted",
                format!(
                    "TWAP {id} was accepted during an emergency stop ({outcome}). Check query twap {id} and positions."
                ),
            ));
        }
        Ok(ExchangeResult::TwapPlaced(TwapPlaced {
            twap_id: id,
            instrument: inst.id(),
            side,
            size,
            minutes: args.minutes,
            randomize: args.randomize,
            reduce_only: args.reduce_only,
        }))
    }

    async fn cancel_twap(
        &self,
        inst: &InstrumentAny,
        id: u64,
    ) -> Result<ExchangeResult, CommandError> {
        if id == 0 {
            return Err(invalid("TWAP ID must be positive"));
        }
        let local = self
            .execution
            .twaps
            .borrow()
            .live
            .get(&id)
            .map(|hold| hold.order.instrument_id);
        let matches_market = if let Some(instrument) = local {
            instrument == inst.id()
        } else {
            let history = self.twap_history(false).await?;
            self.request_sync_if_changed(&history);
            let row = history.iter().find(|r| r.twap_id == id).ok_or_else(|| {
                CommandError::new("twap_not_found", "TWAP ID not found on this account")
            })?;
            if !row.is_active() {
                return Err(CommandError::new(
                    "twap_terminal",
                    "The TWAP has already ended",
                ));
            }
            row.coin == inst.raw_symbol().as_str()
        };
        if !matches_market {
            return Err(CommandError::new(
                "instrument_mismatch",
                "TWAP belongs to another instrument",
            ));
        }
        self.execution.risk_gate.admit_cancel(1)?;
        self.venue
            .require_adapter(self.primary_venue)?
            .cancel_twap(inst, id)
            .await
            .map_err(venue_err_to_cmd)?;
        self.execution
            .audit_log
            .record(AuditRecord::now(AuditEvent::NativeTwapCancel {
                instrument_id: inst.id().to_string(),
                twap_id: id,
            }));
        // ACK alone says nothing about fills racing the cancellation.
        self.request_twap_sync();
        Ok(ExchangeResult::TwapCancel(TwapCancel {
            twap_id: id,
            instrument: inst.id(),
        }))
    }

    pub(crate) fn tracked_twap_ids(&self, scope: Option<InstrumentId>) -> Vec<u64> {
        self.execution
            .twaps
            .borrow()
            .live
            .iter()
            .filter_map(|(id, hold)| {
                scope
                    .is_none_or(|s| s == hold.order.instrument_id)
                    .then_some(*id)
            })
            .collect()
    }

    fn request_twap_sync(&self) {
        if let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        {
            self.execution.risk_gate.set_reconcile_blocking(true);
            handle.gates.account_activity.notify_one();
        }
    }

    // Record before any lookup, scope filter, network wait or early return.
    // Until recovery takes ownership of every active ID, no ordinary opener
    // can safely rely on the current reservations. Emergency reads already
    // run under the latch and must keep their account generation intact.
    pub(crate) fn record_twap_evidence(&self, history: &[VenueTwap]) {
        let mut book = self.execution.twaps.borrow_mut();
        let before = book.observation;
        book.observe(history);
        if book.observation != before {
            book.slice_read = None;
        }
    }

    pub(crate) fn guard_unclaimed_twaps(&self) {
        if !self.is_nuke_in_progress()
            && !self.execution.risk_gate.reconcile_blocking()
            && self.execution.twaps.borrow().has_unclaimed_active()
        {
            self.request_twap_sync();
        }
    }

    pub(crate) async fn read_twap_progress(
        &self,
        adapter: &HyperliquidAdapter,
        notify: bool,
    ) -> Result<Vec<VenueTwap>, VenueError> {
        let mut history = adapter.query_twap_history().await?;
        self.record_twap_evidence(&history);
        if notify {
            self.request_sync_if_changed(&history);
        }
        self.refresh_twap_slices(adapter, &mut history).await?;
        Ok(history)
    }

    // All callers record raw history before awaiting children. Missing
    // identities participate only in fill verification, never in binding,
    // release, conflict resolution or cancellation confirmation.
    pub(crate) async fn refresh_twap_slices(
        &self,
        adapter: &HyperliquidAdapter,
        history: &mut [VenueTwap],
    ) -> Result<(), VenueError> {
        let visible: HashSet<_> = history.iter().map(|r| r.twap_id).collect();
        let mut retained: Vec<_> = self
            .execution
            .twaps
            .borrow()
            .progress
            .values()
            .filter(|p| !visible.contains(&p.highest.twap_id))
            .map(|p| p.highest.clone())
            .collect();
        adapter
            .query_twap_slices_with_retained(history, &mut retained)
            .await?;
        let mut book = self.execution.twaps.borrow_mut();
        for row in history.iter().chain(&retained) {
            let prev = &mut book
                .progress
                .get_mut(&row.twap_id)
                .expect("observed")
                .highest;
            // The outer ID, market and side bind the observed children.
            // A conflicting history row cannot change the stored parent
            // identity or make one of its children disappear on the next read.
            if prev.coin == row.coin && prev.side == row.side {
                let changed = merge_slices(prev, row);
                let window_changed =
                    same_plan(prev, row) && prev.slices_truncated != row.slices_truncated;
                if window_changed {
                    prev.slices_truncated = row.slices_truncated;
                }
                if changed || window_changed {
                    book.observation += 1;
                }
            }
        }
        Ok(())
    }

    fn request_sync_if_changed(&self, history: &[VenueTwap]) {
        if self.execution.twaps.borrow().changed(history) {
            self.request_twap_sync();
        }
    }

    pub(super) async fn monitor_twaps(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(6)).await;
            let due = {
                let book = self.execution.twaps.borrow();
                !book.live.is_empty()
                    || book.pending.is_some()
                    || book.terminal_follow_up()
                    || book.has_unclaimed_active()
            };
            if !due || self.execution.risk_gate.reconcile_blocking() || self.is_nuke_in_progress() {
                continue;
            }
            // Keep reservations on read failures. Monitoring never resubmits an action.
            if let Ok(history) = self.twap_progress().await {
                self.request_sync_if_changed(&history);
            }
        }
    }

    // The slice endpoint charges by returned row. Refresh at a new
    // boundary, on reconnect/private execution, or periodically for plans
    // which can advance without any change to their history row.
    async fn twap_progress(&self) -> Result<Vec<VenueTwap>, CommandError> {
        let _reading = self.start_history_read();
        let mut history = self.twap_history(false).await?;
        let generation = self
            .venue
            .connection_gate
            .as_ref()
            .map_or(0, |g| g.state().generation);
        let revision = self.execution.execution_revision.get();
        let visible: HashSet<_> = history.iter().map(|r| r.twap_id).collect();
        let (refresh, retry) = {
            let book = self.execution.twaps.borrow();
            // Ambiguous, terminal zero-fill candidates cannot bind or
            // release the pending hold. They do not justify a slice read alone.
            let ambiguous_only = book
                .pending
                .as_ref()
                .is_some_and(|p| p.candidates.len() > 1)
                && book.live.is_empty()
                && history
                    .iter()
                    .all(|r| !r.is_active() && r.executed_quantity.is_zero())
                && !book.has_uncovered_terminal();
            let incomplete = book.progress.values().any(|p| {
                p.highest.slices_truncated
                    || (!p.delta().is_zero()
                        && p.highest.slices.iter().map(|s| s.qty).sum::<Decimal>()
                            < p.highest.executed_quantity)
            });
            let may_advance = book
                .progress
                .values()
                .any(|p| p.highest.executed_quantity < p.highest.quantity);
            let retry = (incomplete && book.slice_read.is_some()) || book.terminal_follow_up();
            let due = book.slice_read.as_ref().is_none_or(|last| {
                last.visible != visible
                    || last.connection != generation
                    || (may_advance
                        && (last.revision != revision
                            || last.at.elapsed() >= Duration::from_secs(30)))
                    || (retry && (!last.retried || last.at.elapsed() >= Duration::from_secs(6)))
            });
            (!book.progress.is_empty() && !ambiguous_only && due, retry)
        };
        if refresh {
            // Leave a failed or cancelled read dirty for the retry.
            self.execution.twaps.borrow_mut().slice_read = None;
            venue_query(
                self.refresh_twap_slices(
                    self.venue.require_adapter(self.primary_venue)?.as_ref(),
                    &mut history,
                ),
                "exchange_query_timeout",
                "TWAP slices timed out",
            )
            .await?;
            self.execution.twaps.borrow_mut().slice_read = Some(SliceRead {
                visible,
                at: Instant::now(),
                connection: generation,
                revision,
                retried: retry,
            });
        }
        let book = self.execution.twaps.borrow();
        for row in &mut history {
            let highest = &book.progress[&row.twap_id].highest;
            if same_plan(highest, row) {
                row.executed_quantity = highest.executed_quantity;
                row.executed_notional = highest.executed_notional;
                row.updated_at_ms = highest.updated_at_ms.max(row.updated_at_ms);
            }
        }
        Ok(history)
    }

    pub(super) async fn twap_snapshot(&self) -> Result<TwapSnapshot, CommandError> {
        self.prepare_twap_snapshot(self.twap_progress().await?)
            .await
    }

    async fn prepare_twap_snapshot(
        &self,
        mut history: Vec<VenueTwap>,
    ) -> Result<TwapSnapshot, CommandError> {
        let (binding, observation) = {
            let book = self.execution.twaps.borrow();
            // Only a fresh row can bind an unknown ACK. A previously seen
            // active plan missing from this bounded read still needs risk
            // coverage before account recovery can unblock openings.
            let binding = book.recovery_binding(&history);
            let visible: HashSet<_> = history.iter().map(|r| r.twap_id).collect();
            for row in book
                .unclaimed_active()
                .filter(|r| !visible.contains(&r.twap_id))
            {
                if book
                    .pending
                    .as_ref()
                    .is_some_and(|p| p.candidates.contains(&row.twap_id))
                {
                    // Keep the original reservation and admission block.
                    // A missing candidate must not take a second risk ID.
                    continue;
                }
                if book.conflicts.contains(&row.twap_id) {
                    return Err(invalid(format!(
                        "Cannot verify missing active TWAP {}",
                        row.twap_id
                    )));
                }
                history.push(row.clone());
            }
            (binding, book.observation)
        };
        let mut restored = HashMap::new();
        for row in &history {
            {
                let book = self.execution.twaps.borrow();
                if !same_plan(&book.progress[&row.twap_id].highest, row) {
                    return Err(invalid(format!(
                        "Conflicting TWAP identity {}",
                        row.twap_id
                    )));
                }
                if let Some(hold) = book.live.get(&row.twap_id) {
                    if !hold.matches(row) {
                        return Err(invalid(format!(
                            "Conflicting or stale TWAP history for {}",
                            row.twap_id
                        )));
                    }
                    continue;
                }
                if book.terminal.contains(&row.twap_id)
                    || !row.is_active()
                    || binding.is_some_and(|(_, id)| id == row.twap_id)
                {
                    continue;
                }
            }
            let inst = self.resolve_instrument(&row.coin)?;
            if inst.raw_symbol().as_str() != row.coin {
                return Err(invalid("Unresolved native TWAP market"));
            }
            let quote = self.query_venue_quote(&inst).await?;
            restored.insert(
                row.twap_id,
                self.external_reservation(row, inst.id(), quote)?,
            );
        }
        Ok(TwapSnapshot {
            has_progress: !self.execution.twaps.borrow().progress.is_empty(),
            history,
            restored,
            binding,
            observation,
            settled: HashMap::new(),
        })
    }

    pub(super) fn twap_snapshot_current(&self, snapshot: &TwapSnapshot) -> bool {
        let book = self.execution.twaps.borrow();
        !self.is_nuke_in_progress() && book.readers == 0 && book.observation == snapshot.observation
    }

    // Preserve order cumulatives for imported partials. Only surviving real
    // events can match children: a voided inference and its replacement are
    // a single economic fill, even when the cumulative quantity is unchanged.
    fn ordinary_fills(&self, id: InstrumentId) -> Result<OrdinaryFills, String> {
        let cache = self.node.cache.borrow();
        let handle = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle());
        let mut fills = OrdinaryFills::default();
        for o in cache.orders_refs(None, Some(&id), None, Some(&self.account_id), None) {
            let cid = o.client_order_id();
            if o.is_open() {
                fills.resting.insert(cid);
            }
            if o.filled_qty().is_zero() || position_repair(&o)?.is_some() {
                continue;
            }
            let qty = o.filled_qty().as_decimal();
            fills.totals.insert(
                cid,
                if o.order_side() == OrderSide::Buy {
                    qty
                } else {
                    -qty
                },
            );
            if o.init_event().reconciliation {
                fills.external.insert(cid);
            }
            let substitutions = self
                .execution
                .twaps
                .borrow()
                .projection_identities(&o, |f| {
                    handle
                        .as_ref()
                        .and_then(|h| h.native_fill_boundary(f))
                        .is_some_and(|(tid, _, _)| tid != 0)
                });
            let ids = o.trade_ids();
            let mut seen = HashSet::new();
            let mut matched = Decimal::ZERO;
            for event in o.events().into_iter().rev() {
                let OrderEventAny::Filled(f) = event else {
                    continue;
                };
                // Swap identities only. The authoritative total above stays unchanged.
                if ids.contains(&&f.trade_id) == substitutions.contains(&f.event_id)
                    || !seen.insert(f.trade_id)
                {
                    continue;
                }
                if f.account_id != self.account_id
                    || f.instrument_id != id
                    || f.order_side != o.order_side()
                {
                    return Err(format!("Conflicting ordinary fill {cid}"));
                }
                let Ok(oid) = f.venue_order_id.as_str().parse() else {
                    continue;
                };
                let Some((tid, parent, start)) = handle
                    .as_ref()
                    .and_then(|h| h.native_fill_boundary(f))
                    .filter(|&(tid, _, _)| tid != 0)
                else {
                    fills.unidentified.insert(oid);
                    continue;
                };
                let key = FillKey {
                    oid,
                    time: f.ts_event.as_millis(),
                    tid,
                    side: f.order_side,
                    qty: f.last_qty.as_decimal(),
                };
                if let Some(parent) = parent {
                    fills.parent_hints.push((key, parent));
                }
                fills.executions.push((key, start));
                matched += key.qty;
                *fills.trades.entry(key).or_default() += 1;
            }
            if matched > qty {
                return Err(format!("Unresolved ordinary fill replacement {cid}"));
            }
        }
        Ok(fills)
    }

    // Nautilus books a net position repair under the manual desk, even for
    // a single strategy position. It is a debit against the proven owner,
    // never a second executable leg. Reject actual opposing orders or any
    // unknown event, reused PID, multiple owners or mismatched delta.
    pub(super) fn verified_twap_offset(&self, id: InstrumentId) -> Option<(PositionId, Decimal)> {
        let cache = self.node.cache.borrow();
        let inst = cache.instrument(&id)?;
        let book = self.execution.twaps.borrow();
        let proof = book
            .position_basis
            .get(inst.raw_symbol().as_str())?
            .owner
            .as_ref()?;
        if proof.adjustment.is_zero() {
            return None;
        }
        let positions =
            cache.positions_open_refs(None, Some(&id), None, Some(&self.account_id), None);
        if positions.len() != 2 {
            return None;
        }
        let owner = positions.iter().find(|p| p.id == proof.pid)?;
        let repair = positions.iter().find(|p| p.id != proof.pid)?;
        if owner.opening_order_id != proof.opening
            || !velo_engine_core::risk_guard::verified_position_owner(&cache, owner)
            || owner.signed_decimal_qty().is_sign_positive() == proof.adjustment.is_sign_positive()
            || owner.quantity.as_decimal() < proof.adjustment.abs()
            || proof.repair_id(&cache, repair)? != proof.last_repair?
        {
            return None;
        }
        Some((repair.id, proof.adjustment.abs()))
    }

    pub(super) fn verify_twap_positions(
        &self,
        snapshot: &mut TwapSnapshot,
        mass: &ExecutionMassStatus,
    ) -> Result<(), String> {
        let mut net = HashMap::new();
        for (id, rows) in mass.position_reports() {
            if rows
                .iter()
                .any(|r| r.account_id != self.account_id || r.instrument_id != id)
            {
                return Err(format!("Foreign position in TWAP image for {id}"));
            }
            net.insert(id, rows.iter().map(|r| r.signed_decimal_qty).sum());
        }
        snapshot.settled = self.verify_twap_net(&net, None, false)?;
        Ok(())
    }

    // Nuke can validate the same evidence without releasing a reservation
    // or mutating the reconciliation basis. Last account sync remains authoritative.
    pub(crate) fn verify_nuke_twaps(
        &self,
        net: &HashMap<InstrumentId, Decimal>,
        scope: Option<InstrumentId>,
        observation: u64,
    ) -> Result<(), String> {
        let book = self.execution.twaps.borrow();
        if book.readers != 0 || observation != book.observation {
            return Err("TWAP progress changed during emergency verification".into());
        }
        self.verify_twap_net(net, scope, true).map(|_| ())
    }

    pub(crate) fn uncovered_twaps(&self, scope: Option<InstrumentId>) -> Vec<String> {
        let cache = self.node.cache.borrow();
        let symbol = scope.and_then(|id| cache.instrument(&id).map(Instrument::raw_symbol));
        self.execution
            .twaps
            .borrow()
            .progress
            .values()
            .filter(|p| !p.delta().is_zero() && symbol.is_none_or(|s| s.as_str() == p.highest.coin))
            .map(|p| {
                format!(
                    "TWAP {} on {}: uncovered {} (observed {}, verified {})",
                    p.highest.twap_id,
                    p.highest.coin,
                    p.delta(),
                    p.highest.executed_quantity,
                    p.covered
                )
            })
            .collect()
    }

    pub(crate) fn twap_observation(&self) -> u64 {
        self.execution.twaps.borrow().observation
    }

    fn verify_twap_net(
        &self,
        net: &HashMap<InstrumentId, Decimal>,
        scope: Option<InstrumentId>,
        emergency: bool,
    ) -> Result<HashMap<String, PositionBasis>, String> {
        let book = self.execution.twaps.borrow();
        let cache = self.node.cache.borrow();
        let scope = scope
            .map(|id| {
                cache
                    .instrument(&id)
                    .map(Instrument::raw_symbol)
                    .ok_or_else(|| format!("Missing TWAP instrument {id}"))
            })
            .transpose()?;
        let mut settled = HashMap::new();
        let coins: HashSet<_> = book
            .progress
            .values()
            .map(|p| p.highest.coin.as_str())
            .filter(|coin| scope.is_none_or(|symbol| symbol.as_str() == *coin))
            .collect();
        for coin in coins {
            let prior = book.position_basis.get(coin);
            let plans: Vec<_> = book
                .progress
                .values()
                .filter(|p| p.highest.coin == coin)
                .collect();
            let terminal = plans
                .iter()
                .any(|p| !p.highest.is_active() && p.needs_verification());
            let changed = plans.iter().any(|p| p.needs_verification());
            let local = prior.and_then(|basis| basis.local.as_ref());
            let mut children = SliceLedger::default();
            for p in &plans {
                let row = &p.highest;
                if book.conflicts.contains(&row.twap_id) || (emergency && row.is_active()) {
                    return Err(format!("Unconfirmed TWAP {} on {coin}", row.twap_id));
                }
                children.add(row, local)?;
            }
            let instrument = self.resolve_instrument(coin).map_err(|e| e.message)?.id();
            let actual = net.get(&instrument).copied().unwrap_or_default();
            let mut ordinary = self.ordinary_fills(instrument)?;
            let replay = children.verify(coin, &mut ordinary, local)?;
            if !changed && prior.is_some() {
                continue;
            }
            let delta: Decimal = plans.iter().map(|p| p.delta()).sum();
            let mut next_cut = None;
            let expected = match (prior, local) {
                (Some(basis), Some(anchor)) => {
                    children.check_ambiguity(coin, &ordinary, &basis.ordinary)?;
                    let ordinary_delta = basis.ordinary_delta(&ordinary)?;
                    let cumulative = basis.net + ordinary_delta + delta;
                    let current = children.ordinary_changes(basis, &ordinary);
                    let submission = anchor.latest();
                    let earlier = |p: &&PlanProgress| {
                        let row = &p.highest;
                        !p.delta().is_zero()
                            && anchor.earlier.contains(&row.twap_id)
                            && (!book.local_ids.contains(&row.twap_id)
                                || row.slices.iter().any(|s| s.time < submission.at_ms))
                    };
                    // A previously seen external parent with no children
                    // still lacks proof of which side of submission it filled on.
                    if !plans
                        .iter()
                        .any(|p| earlier(p) && p.highest.slices.is_empty())
                    {
                        next_cut = CoveredInterval::propose(
                            basis,
                            &plans,
                            &ordinary,
                            &current,
                            ordinary_delta,
                            replay.as_ref(),
                        );
                    }
                    // A proven prefix belongs to the submission image.
                    // Verify the independent executions from there to the
                    // proposed opening before checking the new summary.
                    let summaries;
                    let (increments, change) = if let Some(cut) = &next_cut {
                        summaries = plans
                            .iter()
                            .copied()
                            .filter(|p| p.highest.slices.is_empty())
                            .collect::<Vec<_>>();
                        (summaries.as_slice(), cut.from - basis.net)
                    } else {
                        (plans.as_slice(), ordinary_delta)
                    };
                    if !children
                        .verify_summary_changes(coin, increments, basis, &current, change)?
                    {
                        // Part of the summary was needed before a real fill.
                        // Never replay that amount again as a trailing cut.
                        next_cut = None;
                    }
                    if let Some(cut) = &next_cut {
                        if let Some(path) = &replay
                            && children.has_new_distinct_child(&plans, &ordinary)
                            && path.net != cut.from
                        {
                            return Err(format!(
                                "TWAP fill gap on {coin}: prior detail ends at {}, expected {}",
                                path.net, cut.from
                            ));
                        }
                        cut.to
                    } else if plans.iter().any(earlier) {
                        // A covered summary from an earlier interval does
                        // not need to supply new evidence. Require all
                        // currently changing parents for a prefix credit.
                        if plans
                            .iter()
                            .any(|p| !p.delta().is_zero() && p.highest.slices.is_empty())
                        {
                            return Err(format!("Missing TWAP slices for late prefix on {coin}"));
                        }
                        let path = replay
                            .as_ref()
                            .ok_or_else(|| format!("No late TWAP boundary for {coin}"))?;
                        // Time selects a candidate prefix, never proof of
                        // coverage. Its signed endpoint must reproduce the
                        // actual pre-submit net before replacing a delta.
                        if path.net != cumulative {
                            path.prefix.as_ref().map_err(Clone::clone)?;
                            if path.net != cumulative - basis.late_prefix(anchor, &plans) {
                                return Err(format!(
                                    "Cannot verify late TWAP prefix on {coin} at local net {}",
                                    submission.net
                                ));
                            }
                        }
                        path.net
                    } else {
                        // A summary-only parent contributes its signed delta
                        // to cumulative, never a waiver for another child's
                        // start or end position. Already covered summaries
                        // contribute zero. A historical prefix must not hide
                        // a new execution on this side of the boundary.
                        if let Some(path) = &replay
                            && path.net != cumulative
                            && (children.has_new_distinct_child(&plans, &ordinary)
                                || (path.last_ms >= submission.at_ms
                                    && plans.iter().any(|p| {
                                        !p.delta().is_zero() && !p.highest.slices.is_empty()
                                    })))
                        {
                            return Err(format!(
                                "TWAP fill gap on {coin}: replay ends at {}, expected {cumulative}",
                                path.net
                            ));
                        }
                        cumulative
                    }
                }
                _ if changed => children.complete_replay(coin, replay.as_ref())?.net,
                _ => actual,
            };
            if actual != expected {
                if terminal || emergency || local.is_none() {
                    return Err(format!(
                        "TWAP fills not reflected in {coin} position: expected {expected}, observed {actual}, uncovered {delta}"
                    ));
                }
                // Active plans keep their whole hold and the prior basis.
                continue;
            }
            let mut owner = prior.and_then(|basis| basis.owner.clone());
            for p in &plans {
                if p.delta().is_zero() {
                    continue;
                }
                let Some(proof) = owner.as_mut() else { break };
                let id = p.highest.twap_id;
                if !proof.retired.contains(&id)
                    && !book.live.get(&id).is_some_and(|h| {
                        h.source == HoldSource::Local
                            && h.order.reduce_only
                            && h.matches(&p.highest)
                    })
                {
                    owner = None;
                    break;
                }
                proof.adjustment += p.delta();
            }
            if let Some(proof) = owner.as_mut() {
                proof.last_repair = cache
                    .positions_open_refs(
                        None,
                        Some(&instrument),
                        None,
                        Some(&self.account_id),
                        None,
                    )
                    .iter()
                    .find_map(|p| proof.repair_id(&cache, p));
            }
            let mut local = local.cloned();
            if let (Some(anchor), Some(interval)) = (&mut local, next_cut) {
                anchor.intervals.push(interval);
            }
            settled.insert(
                coin.to_owned(),
                PositionBasis {
                    net: actual,
                    ordinary,
                    owner,
                    local,
                },
            );
        }
        Ok(settled)
    }

    // Called under reconcile_lock only after the causal account snapshot was
    // verified. Missing rows in bounded history cannot release any reservation.
    pub(super) fn apply_twap_snapshot(&self, mut snapshot: TwapSnapshot) {
        let mut book = self.execution.twaps.borrow_mut();
        if let Some((cid, id)) = snapshot.binding
            && book.recovery_binding(&snapshot.history) == Some((cid, id))
            && let Some(pending) = book.pending.take()
        {
            let hold = pending.hold;
            self.execution
                .audit_log
                .record(AuditRecord::now(AuditEvent::NativeTwap {
                    action: "recovered".into(),
                    attempt_id: Some(cid.to_string()),
                    twap_id: Some(id),
                    instrument_id: hold.order.instrument_id.to_string(),
                    side: if hold.order.side == OrderSide::Buy {
                        Side::Buy
                    } else {
                        Side::Sell
                    }
                    .to_string(),
                    qty: hold.order.quantity.to_string(),
                    minutes: hold.minutes,
                    randomize: hold.randomize,
                    reduce_only: hold.order.reduce_only,
                }));
            book.local_ids.insert(id);
            book.live.insert(id, hold);
        }
        for p in book.progress.values_mut() {
            if snapshot.settled.contains_key(&p.highest.coin) {
                p.covered = p.highest.executed_quantity;
                p.verified_children = p.highest.slices.len();
            }
        }
        book.position_basis.extend(snapshot.settled);
        for row in snapshot.history {
            let id = row.twap_id;
            if book.terminal.contains(&id) {
                continue;
            }
            if !row.is_active() {
                if let Some(hold) = book.live.remove(&id) {
                    if hold.source == HoldSource::Local
                        && hold.order.reduce_only
                        && hold.matches(&row)
                        && let Some(proof) = book
                            .position_basis
                            .get_mut(&row.coin)
                            .and_then(|b| b.owner.as_mut())
                    {
                        proof.retired.insert(id);
                    }
                    self.execution
                        .risk_gate
                        .release(&hold.order.client_order_id);
                }
                book.terminal.insert(id);
                continue;
            }
            if let Some(hold) = book.live.get_mut(&id) {
                if hold.source == HoldSource::Observed {
                    hold.source = HoldSource::Restored;
                }
                hold.last = Some(row);
            } else if let Some(order) = snapshot.restored.remove(&id) {
                book.live
                    .insert(id, TwapHold::external(row, order, HoldSource::Restored));
            }
        }
        // Re-key by the original attempt, including after a cold projection
        // rebuild. Re-inserting an existing CID replaces its entry atomically.
        for hold in book
            .live
            .values()
            .chain(book.pending.iter().map(|p| &p.hold))
        {
            self.execution
                .risk_gate
                .restore_native_reservation(&hold.order);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::types::{Price, Quantity};
    use velo_engine_core::risk_guard::VeloRiskGuard;
    use velo_venues::HyperliquidAdapter;

    fn quote(id: InstrumentId) -> QuoteTick {
        QuoteTick::new(
            id,
            Price::from("49950"),
            Price::from("50000"),
            Quantity::from("1"),
            Quantity::from("1"),
            1.into(),
            1.into(),
        )
    }

    #[test]
    fn twap_validates_size_grid_notional_and_quote_deadline() {
        let instrument =
            velo_venues_core::default_decoder_for_venue(HyperliquidAdapter::venue_id())
                .unwrap()
                .instrument()
                .clone();
        let q = quote(instrument.id());
        let budget = Duration::from_nanos(100);
        assert_eq!(
            check_quote(q, instrument.id(), 51, budget).unwrap(),
            Duration::from_nanos(50)
        );
        assert_eq!(
            check_quote(q, instrument.id(), 101, budget)
                .unwrap_err()
                .code,
            "quote_stale"
        );
        assert!(check_quote(q, instrument.id(), 0, budget).is_err());
        let size = |amount| plan_size(&instrument, amount, q, OrderSide::Buy);
        assert_eq!(
            size(Amount::QuoteUsd(Decimal::from(100))).unwrap(),
            Decimal::new(2, 3)
        );
        assert!(size(Amount::QuoteUsd(Decimal::from(99))).is_err());
        assert!(size(Amount::Base(Decimal::new(2000001, 9))).is_err());
        assert!(size(Amount::Percent(Decimal::from(100))).is_err());
    }

    #[test]
    fn twap_reduce_only_must_close_in_the_right_direction_and_size() {
        let pos = Some((OrderSide::Buy, Decimal::ONE));
        assert!(check_position(OrderSide::Buy, Decimal::ONE, pos).is_err());
        assert!(check_position(OrderSide::Sell, Decimal::TWO, pos).is_err());
        assert!(check_position(OrderSide::Sell, Decimal::ONE, None).is_err());
        check_position(OrderSide::Sell, Decimal::ONE, pos).unwrap();
    }

    #[test]
    fn twap_reserves_the_entire_schedule_once_even_when_restored() {
        let q = quote(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"));
        let request = VenueTwapRequest {
            side: OrderSide::Buy,
            quantity: Decimal::new(2, 3),
            minutes: 5,
            reduce_only: false,
            randomize: false,
        };
        let guard = VeloRiskGuard::in_memory_with_config(velo_storage::PersistedRiskConfig {
            max_market_exposure: Some(Decimal::from(125)),
            ..Default::default()
        })
        .unwrap();
        let order = proposed(q, request).unwrap();
        guard.admit(std::slice::from_ref(&order)).unwrap();
        assert_eq!(guard.status().total_open_notional, Decimal::from(103));
        guard.restore_native_reservation(&order);
        assert_eq!(guard.status().open_orders_count, 1);
        assert_eq!(guard.status().total_open_notional, Decimal::from(103));
        assert_eq!(
            guard
                .admit(&[proposed(q, request).unwrap()])
                .unwrap_err()
                .code,
            "risk_market_limit"
        );
        guard.release(&order.client_order_id);
        assert_eq!(guard.status().total_open_notional, Decimal::ZERO);
        guard.admit(&[proposed(q, request).unwrap()]).unwrap();
    }

    fn pending(id: InstrumentId) -> PendingTwap {
        let request = VenueTwapRequest {
            side: OrderSide::Buy,
            quantity: Decimal::new(2, 3),
            minutes: 5,
            randomize: false,
            reduce_only: false,
        };
        PendingTwap {
            hold: TwapHold {
                order: proposed(quote(id), request).unwrap(),
                coin: "BTC".into(),
                minutes: request.minutes,
                randomize: request.randomize,
                last: None,
                source: HoldSource::Local,
            },
            before: HashSet::from([7]),
            submitted_ms: 1000,
            candidates: HashSet::new(),
            unknown_ms: None,
            cancel_on_ack: false,
        }
    }

    fn active(id: u64) -> VenueTwap {
        VenueTwap {
            twap_id: id,
            coin: "BTC".into(),
            side: OrderSide::Buy,
            quantity: Decimal::new(2, 3),
            executed_quantity: Decimal::ZERO,
            executed_notional: Decimal::ZERO,
            reduce_only: false,
            minutes: 5,
            randomize: false,
            started_at_ms: 1050,
            updated_at_ms: 1000,
            status: "activated".into(),
            slices: Vec::new(),
            slices_truncated: false,
        }
    }

    #[test]
    fn opposing_summaries_need_a_new_unambiguous_boundary_in_either_delivery_order() {
        let one = Decimal::new(1, 3);
        let parent = |id, side| PlanProgress {
            highest: VenueTwap {
                side,
                executed_quantity: one * Decimal::TWO,
                ..active(id)
            },
            covered: Decimal::ZERO,
            verified_children: 0,
        };
        let buy = parent(42, OrderSide::Buy);
        let sell = parent(43, OrderSide::Sell);
        let mut ledger = SliceLedger::default();
        ledger.add(&buy.highest, None).unwrap();
        ledger.add(&sell.highest, None).unwrap();
        let key = FillKey {
            oid: 7,
            time: buy.highest.started_at_ms,
            tid: 1,
            side: OrderSide::Buy,
            qty: one,
        };
        let mut basis = PositionBasis {
            net: Decimal::ZERO,
            ordinary: OrdinaryFills::default(),
            owner: None,
            local: None,
        };
        let check = |basis: &PositionBasis, ordinary: &OrdinaryFills, delta| {
            let changes = ledger.ordinary_changes(basis, ordinary);
            ledger.verify_summary_changes("BTC", &[&buy, &sell], basis, &changes, delta)
        };
        // Same oid, same time. The two buys prove a 0.002 -> 0.004
        // segment, irrespective of which trade the private stream delivered first.
        let mut now = OrdinaryFills {
            executions: vec![
                (key, one * Decimal::TWO),
                (FillKey { tid: 2, ..key }, one * Decimal::from(3)),
            ],
            ..Default::default()
        };
        check(&basis, &now, one * Decimal::TWO).unwrap();
        now.executions.reverse();
        check(&basis, &now, one * Decimal::TWO).unwrap();
        now.executions[0].1 += one;
        assert!(check(&basis, &now, one * Decimal::TWO).is_err());
        now.executions[0].1 -= one;
        basis.ordinary.executions.clone_from(&now.executions);
        assert!(check(&basis, &now, Decimal::ZERO).is_err());
    }

    #[test]
    fn summary_amounts_are_eligible_once_and_only_after_venue_creation() {
        let unit = Decimal::new(1, 3);
        let parent = |id, side, start, covered| PlanProgress {
            highest: VenueTwap {
                side,
                started_at_ms: start,
                executed_quantity: unit * Decimal::TWO,
                ..active(id)
            },
            covered,
            verified_children: 0,
        };
        let buy1 = parent(11, OrderSide::Buy, 20, unit);
        let buy2 = parent(12, OrderSide::Buy, 40, unit);
        let sell = parent(13, OrderSide::Sell, 70, Decimal::ZERO);
        let basis = PositionBasis {
            net: Decimal::ZERO,
            ordinary: OrdinaryFills::default(),
            owner: None,
            local: None,
        };
        let first = FillKey {
            oid: 7,
            tid: 1,
            time: 20,
            side: OrderSide::Buy,
            qty: unit,
        };
        let ledger = SliceLedger::default();
        let check = |time, start| {
            let current = OrdinaryFills {
                executions: vec![
                    (
                        FillKey {
                            time,
                            tid: 2,
                            ..first
                        },
                        start,
                    ),
                    (first, unit),
                ],
                ..Default::default()
            };
            ledger.verify_summary_changes(
                "BTC",
                &[&sell, &buy2, &buy1],
                &basis,
                &ledger.ordinary_changes(&basis, &current),
                unit * Decimal::TWO,
            )
        };
        // The first group consumes all eligible buys. Neither its
        // previous draw nor the already covered quantity can be reused.
        assert!(check(39, unit * Decimal::from(3)).is_err());
        check(40, unit * Decimal::from(3)).unwrap();
        assert!(check(41, unit * Decimal::TWO).is_err());
        // The sell is still ineligible even when both buys have started.
        assert!(check(69, Decimal::ZERO).is_err());
        check(70, Decimal::ZERO).unwrap();
    }

    #[test]
    fn overlap_is_per_trade_across_covered_boundaries_and_inference_replacement() {
        let fill = FillKey {
            oid: 43,
            time: 1700000001000,
            tid: 1,
            side: OrderSide::Buy,
            qty: Decimal::new(1, 3),
        };
        let other = FillKey { tid: 2, ..fill };
        let qty = fill.qty;
        let cid = ClientOrderId::from("43");
        let children = HashMap::from([(fill, 1), (other, 1)]);
        let mut basis = PositionBasis {
            net: qty * Decimal::TWO,
            ordinary: OrdinaryFills::default(),
            owner: None,
            local: None,
        };
        // Both slices were covered before any ordinary report. The
        // first late trade and the next one on that OID cost zero.
        let mut now = OrdinaryFills::default();
        for key in [fill, other] {
            *now.totals.entry(cid).or_default() += qty;
            now.trades.insert(key, 1);
            now.match_slices(&children);
            assert_eq!(basis.ordinary_delta(&now).unwrap(), Decimal::ZERO);
        }
        basis.ordinary = now;
        let mut replay = OrdinaryFills::default();
        replay.totals.insert(cid, qty * Decimal::from(3));
        replay.trades.extend(basis.ordinary.trades.clone());
        replay.trades.insert(FillKey { tid: 3, ..fill }, 1);
        replay.match_slices(&children);
        assert_eq!(basis.ordinary_delta(&replay).unwrap(), qty);
        // An inference was included in the opening net. Real evidence
        // ties it to the first newly observed child, with no new order qty.
        basis.ordinary = OrdinaryFills::default();
        basis.ordinary.totals.insert(cid, qty);
        basis.ordinary.unidentified.insert(fill.oid);
        let mut real = OrdinaryFills::default();
        real.totals.insert(cid, qty);
        real.trades.insert(fill, 1);
        real.match_slices(&children);
        assert_eq!(basis.ordinary_delta(&real).unwrap() + qty, Decimal::ZERO);
        // Same order, same size, different trade or time is independent.
        for independent in [
            FillKey { tid: 4, ..fill },
            FillKey {
                time: fill.time + 1,
                ..fill
            },
            FillKey { oid: 44, ..fill },
            FillKey {
                side: OrderSide::Sell,
                ..fill
            },
            FillKey {
                qty: qty * Decimal::TWO,
                ..fill
            },
        ] {
            real.trades = HashMap::from([(independent, 1)]);
            real.match_slices(&children);
            assert!(real.overlap.is_zero());
        }
    }

    #[test]
    fn an_execution_crossing_watermarks_keeps_one_cross_stream_identity() {
        let unit = Decimal::new(5, 4);
        let key = FillKey {
            oid: 842,
            tid: 942,
            time: 20,
            side: OrderSide::Buy,
            qty: unit * Decimal::from(4),
        };
        let mut ledger = SliceLedger::default();
        ledger.parents.insert(key, 42);
        ledger.counts.insert(key, 1);
        ledger.executions.push((key, Decimal::ZERO));
        let mut anchor = LocalBoundary {
            submissions: vec![Submission {
                at_ms: 10,
                net: Decimal::ZERO,
                cuts: 0,
                ordinary_tip: None,
            }],
            earlier: HashSet::new(),
            intervals: vec![],
        };
        let mut ordinary = OrdinaryFills::default();
        ordinary.trades.insert(key, 1);
        ordinary.executions.push((key, Decimal::ZERO));
        // Each shorter cumulative is a covered prefix of the same real
        // trade. There is no second copy for the still-uncovered suffix.
        for i in 0..4 {
            let from = unit * Decimal::from(i);
            anchor.intervals.push(CoveredInterval {
                from,
                to: from + unit,
                after_ms: None,
                predecessors: HashSet::new(),
                submitted_ms: 0,
                parents: vec![CoveredPart {
                    id: 42,
                    started_ms: 10,
                    before: from,
                    quantity: unit,
                }],
            });
            let replay = ledger
                .verify("BTC", &mut ordinary, Some(&anchor))
                .unwrap()
                .unwrap();
            assert_eq!(replay.net, key.qty);
            assert_eq!(ordinary.overlap, key.qty);
        }
        // A round trip by other parents cannot be inserted into that
        // execution even if the boundaries on either side both match.
        for (id, from, to) in [(43, unit, Decimal::ZERO), (44, Decimal::ZERO, unit)] {
            anchor.intervals.insert(
                (id - 42) as usize,
                CoveredInterval {
                    from,
                    to,
                    after_ms: None,
                    predecessors: HashSet::new(),
                    submitted_ms: 0,
                    parents: vec![CoveredPart {
                        id,
                        started_ms: 10,
                        before: Decimal::ZERO,
                        quantity: unit,
                    }],
                },
            );
        }
        assert!(ledger.verify("BTC", &mut ordinary, Some(&anchor)).is_err());
    }

    #[test]
    fn a_round_trip_must_agree_with_every_intermediate_submission() {
        let qty = Decimal::new(2, 3);
        let sale = FillKey {
            oid: 41,
            tid: 1,
            time: 20,
            side: OrderSide::Sell,
            qty,
        };
        let buy = FillKey {
            oid: 42,
            tid: 2,
            time: 40,
            side: OrderSide::Buy,
            qty,
        };
        let mut ledger = SliceLedger::default();
        ledger
            .executions
            .extend([(buy, -qty), (sale, Decimal::ZERO)]);
        let flat = |at_ms| Submission {
            at_ms,
            net: Decimal::ZERO,
            cuts: 0,
            ordinary_tip: None,
        };
        let mut anchor = LocalBoundary {
            submissions: vec![flat(10), flat(30), flat(50)],
            earlier: HashSet::from([41, 42]),
            intervals: vec![],
        };
        let ordinary = OrdinaryFills::default();
        // The first and last net, and even the signed total, agree.
        // The checkpoint between the trades is independently binding.
        let result = ledger.replay("BTC", &ordinary, Some(&anchor));
        assert!(result.unwrap_err().contains("submission at 30"));
        anchor.submissions[1].net = -qty;
        let path = ledger
            .replay("BTC", &ordinary, Some(&anchor))
            .unwrap()
            .unwrap();
        assert!(path.prefix.is_ok() && path.net.is_zero());
    }

    #[test]
    fn a_submission_can_observe_the_private_part_of_a_shared_opening() {
        let qty = Decimal::new(1, 3);
        let private = FillKey {
            oid: 43,
            tid: 4301,
            time: 20,
            side: OrderSide::Buy,
            qty,
        };
        let peer = FillKey {
            tid: 4309,
            ..private
        };
        let tail = FillKey {
            oid: 44,
            tid: 4401,
            time: 40,
            qty: qty * Decimal::TWO,
            ..private
        };
        let mut ordinary = OrdinaryFills::default();
        ordinary.executions.push((private, Decimal::ZERO));
        ordinary.trades.insert(private, 1);
        let mut submissions = vec![
            Submission {
                at_ms: 10,
                net: Decimal::ZERO,
                cuts: 0,
                ordinary_tip: None,
            },
            Submission {
                at_ms: 30,
                net: qty,
                cuts: 0,
                ordinary_tip: ordinary.tip(qty),
            },
        ];
        let mut ledger = SliceLedger::default();
        ledger
            .executions
            .extend([(tail, qty * Decimal::TWO), (peer, Decimal::ZERO)]);
        ledger.counts.extend([(peer, 1), (tail, 1)]);
        let replay = |points: &[Submission]| {
            let anchor = LocalBoundary {
                submissions: points.to_vec(),
                earlier: HashSet::from([42]),
                intervals: vec![],
            };
            ledger.replay("BTC", &ordinary, Some(&anchor))
        };
        let path = replay(&submissions).unwrap().unwrap();
        assert_eq!(path.net, qty * Decimal::from(4));
        assert!(path.prefix.is_err(), "the other tid is incremental");
        // Both the identity and the opening have to match the actual
        // private execution in the account image at submission.
        for tip in [None, Some((peer, Decimal::ZERO)), Some((private, qty))] {
            submissions[1].ordinary_tip = tip;
            assert!(replay(&submissions).is_err());
        }
    }

    #[test]
    fn a_cycle_requires_a_unique_start_before_the_group() {
        let qty = Decimal::new(2, 3);
        let sale = FillKey {
            oid: 41,
            tid: 1,
            time: 20,
            side: OrderSide::Sell,
            qty,
        };
        let buy = FillKey {
            oid: 42,
            tid: 2,
            side: OrderSide::Buy,
            ..sale
        };
        let mut ledger = SliceLedger::default();
        ledger
            .executions
            .extend([(buy, -qty), (sale, Decimal::ZERO)]);
        let ordinary = OrdinaryFills::default();
        let mut anchor = LocalBoundary {
            submissions: vec![Submission {
                at_ms: 30,
                net: Decimal::ZERO,
                cuts: 0,
                ordinary_tip: None,
            }],
            earlier: HashSet::from([41, 42]),
            intervals: vec![],
        };
        assert!(ledger.replay("BTC", &ordinary, None).is_err());
        assert!(ledger.replay("BTC", &ordinary, Some(&anchor)).is_err());
        anchor.submissions.insert(
            0,
            Submission {
                at_ms: 10,
                net: Decimal::ZERO,
                cuts: 0,
                ordinary_tip: None,
            },
        );
        assert!(ledger.replay("BTC", &ordinary, Some(&anchor)).is_ok());
        ledger
            .executions
            .extend([(buy, Decimal::ZERO), (sale, qty)]);
        assert!(ledger.replay("BTC", &ordinary, Some(&anchor)).is_err());
    }

    #[test]
    fn cold_replay_verifies_start_positions_of_duplicate_and_opposite_trades() {
        let qty = Decimal::new(1, 3);
        let first = FillKey {
            oid: 42,
            tid: 1,
            time: 1,
            side: OrderSide::Buy,
            qty,
        };
        let second = FillKey {
            tid: 2,
            time: 2,
            ..first
        };
        let sell = FillKey {
            oid: 43,
            side: OrderSide::Sell,
            tid: 3,
            time: 3,
            ..first
        };
        let mut slices = SliceLedger::default();
        slices
            .executions
            .extend([(first, -qty), (second, Decimal::ZERO)]);
        slices.counts.extend([(first, 1), (second, 1)]);
        let mut ordinary = OrdinaryFills::default();
        ordinary.executions.extend([(sell, qty), (first, -qty)]);
        ordinary.trades.extend([(sell, 1), (first, 1)]);
        assert_eq!(
            slices.replay("BTC", &ordinary, None).unwrap().unwrap().net,
            Decimal::ZERO
        );
        ordinary.executions[1].1 = Decimal::ZERO;
        assert!(
            slices
                .replay("BTC", &ordinary, None)
                .unwrap_err()
                .contains("Conflicting TWAP start")
        );
    }

    #[test]
    fn unresolved_parent_or_child_is_not_an_overlap() {
        let key = FillKey {
            oid: 43,
            time: 1700000001000,
            tid: 1,
            side: OrderSide::Buy,
            qty: Decimal::new(1, 3),
        };
        let mut ledger = SliceLedger::default();
        let cid = ClientOrderId::from("NEW");
        let mut ordinary = OrdinaryFills::default();
        ordinary.parent_hints.push((key, 42));
        ordinary.external.insert(cid);
        ordinary.totals.insert(cid, key.qty);
        ledger.missing.push((42, key.side, key.qty));
        let before = OrdinaryFills::default();
        assert!(ledger.check_parents("BTC", &ordinary).is_err());
        assert!(ledger.check_ambiguity("BTC", &ordinary, &before).is_err());
        ledger.parents.insert(key, 43);
        assert!(ledger.check_parents("BTC", &ordinary).is_err());
        ledger.parents.insert(key, 42);
        ledger.counts.insert(key, 1);
        ledger.missing.clear();
        ledger.check_parents("BTC", &ordinary).unwrap();
        ordinary.unidentified.insert(43);
        assert!(ledger.check_ambiguity("BTC", &ordinary, &before).is_err());
        ordinary.unidentified.clear();
        ledger.check_ambiguity("BTC", &ordinary, &before).unwrap();
    }

    fn paper() -> crate::live_host::LiveNodeHost {
        crate::live_host::LiveNodeHost::build_paper(
            nautilus_model::identifiers::TraderId::from("TRADER-TWAP"),
            HyperliquidAdapter::venue_id(),
            nautilus_model::types::Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap()
    }

    #[test]
    fn an_idle_background_waiter_cannot_substitute_for_recovery() {
        let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(tokio::task::LocalSet::new().run_until(async {
            let host = paper();
            let ctx = &host.ctx;
            let gate = ctx.risk_gate();
            let prior = ctx.execution.reconcile_lock.lock().await;
            gate.set_reconcile_blocking(true);
            let mut background = std::pin::pin!(ctx.reconcile_account_recovery_if_needed());
            assert!(futures_util::poll!(&mut background).is_pending());
            gate.set_reconcile_blocking(false);
            drop(prior);

            // The background task owns the next FIFO permit, but the
            // previous request already cleared its reason to read.
            let mut next = std::pin::pin!(ctx.reconcile_account_recovery());
            assert!(futures_util::poll!(&mut next).is_pending());
            background.await.unwrap();
            // The paper recovery has one observable effect. It must run
            // despite the intervening permit handoff.
            gate.set_reconcile_blocking(true);
            next.await.unwrap();
            assert!(!gate.reconcile_blocking());
        }));
    }

    async fn stage_history(
        ctx: &LiveNodeContext,
        rows: Vec<VenueTwap>,
    ) -> Result<TwapSnapshot, CommandError> {
        ctx.record_twap_evidence(&rows);
        ctx.prepare_twap_snapshot(rows).await
    }

    #[test]
    fn unknown_ack_reuses_original_reservation_until_verified_terminal_snapshot() {
        let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(tokio::task::LocalSet::new().run_until(async {
            let host = paper();
            let ctx = &host.ctx;
            let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let gate = ctx.risk_gate();
            let verify = |n: u32| {
                let status = gate.status();
                assert_eq!(status.total_open_notional, Decimal::from(103 * n));
                assert_eq!(status.open_orders_count as u32, n);
            };
            for (n, status) in [(8, "terminated"), (9, "finished")] {
                let mut attempt = pending(id);
                let cid = attempt.hold.order.client_order_id;
                gate.admit(std::slice::from_ref(&attempt.hold.order))
                    .unwrap();
                attempt.unknown_ms = Some(1100);
                ctx.execution.twaps.borrow_mut().pending = Some(attempt);
                verify(1);
                let row = active(n);
                let staged = stage_history(ctx, vec![row.clone()]).await.unwrap();
                assert!(
                    ctx.twap_in_flight(),
                    "discarding a failed account sync must not consume the attempt"
                );
                drop(staged);
                for _ in 0..3 {
                    let staged = stage_history(ctx, vec![row.clone()]).await.unwrap();
                    gate.sync_account_from_cache(
                        &ctx.node.cache.borrow(),
                        &ctx.primary_venue,
                        &ctx.account_id,
                    )
                    .unwrap();
                    ctx.apply_twap_snapshot(staged);
                    assert!(!ctx.twap_in_flight());
                    assert_eq!(
                        ctx.execution.twaps.borrow().live[&n].order.client_order_id,
                        cid
                    );
                    assert_eq!(ctx.tracked_twap_ids(None), [n]);
                    verify(1);
                }
                ctx.apply_twap_snapshot(stage_history(ctx, vec![]).await.unwrap());
                verify(1);
                let end = VenueTwap {
                    status: status.into(),
                    updated_at_ms: 2000,
                    ..row.clone()
                };
                for conflict in [
                    VenueTwap {
                        started_at_ms: 1049,
                        ..end.clone()
                    },
                    VenueTwap {
                        randomize: true,
                        ..end.clone()
                    },
                    VenueTwap {
                        minutes: 10,
                        ..end.clone()
                    },
                ] {
                    assert!(stage_history(ctx, vec![conflict]).await.is_err());
                    verify(1);
                }
                let terminal = stage_history(ctx, vec![end.clone()]).await.unwrap();
                assert!(terminal.needs_fresh_positions());
                verify(1);
                ctx.apply_twap_snapshot(terminal);
                verify(0);
                for replay in [end, row] {
                    ctx.apply_twap_snapshot(stage_history(ctx, vec![replay]).await.unwrap());
                    verify(0);
                    assert!(ctx.tracked_twap_ids(None).is_empty());
                }
            }
        }));
    }

    #[test]
    fn recovery_does_not_merge_distinct_or_ambiguous_requests() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut book = TwapBook {
            pending: Some(pending(id)),
            ..Default::default()
        };
        let row = active(8);
        assert!(book.recovery_binding(std::slice::from_ref(&row)).is_none());
        book.pending.as_mut().unwrap().unknown_ms = Some(1100);
        for other in [
            active(7),
            VenueTwap {
                started_at_ms: 999,
                ..row.clone()
            },
            VenueTwap {
                started_at_ms: 1101,
                ..row.clone()
            },
            VenueTwap {
                quantity: Decimal::ONE,
                ..row.clone()
            },
            VenueTwap {
                coin: "ETH".into(),
                ..row.clone()
            },
            VenueTwap {
                side: OrderSide::Sell,
                ..row.clone()
            },
            VenueTwap {
                minutes: 10,
                ..row.clone()
            },
            VenueTwap {
                randomize: true,
                ..row.clone()
            },
            VenueTwap {
                reduce_only: true,
                ..row.clone()
            },
        ] {
            assert!(book.recovery_binding(&[other]).is_none());
        }
        assert_eq!(
            book.recovery_binding(&[row.clone(), active(7)]).unwrap().1,
            8
        );
        book.observe(&[row.clone(), active(9)]);
        assert!(book.recovery_binding(&[row, active(9)]).is_none());
        // Even a failed account read cannot erase prior ambiguity. Only C
        // remains in the bounded window and neither A nor B was committed.
        book.observe(&[active(10)]);
        assert!(book.recovery_binding(&[active(10)]).is_none());
    }

    fn assert_twap_mark_halt(daily: bool) {
        use nautilus_common::msgbus;
        use nautilus_model::{data::MarkPriceUpdate, enums::TradingState};
        use velo_engine_core::risk_guard::RiskLimitUpdate;
        let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(tokio::task::LocalSet::new().run_until(async {
            let host = paper();
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
                let gate = ctx.risk_gate();
                // Running can precede the host watcher installing its bus
                // subscriptions. Wait for that installation, not a fixed delay.
                tokio::time::timeout(Duration::from_secs(3), async {
                    while !gate.has_global_event_sync() {
                        tokio::task::yield_now().await;
                    }
                })
                .await?;
                gate.configure(
                    RiskLimitUpdate {
                        max_daily_loss: daily.then_some(Decimal::from(100)),
                        max_drawdown_pct: (!daily).then_some(Decimal::ONE),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
                let t2 = get_atomic_clock_realtime().get_time_ns().as_u64();
                let t0 = t2 - 2;
                gate.sync_from_snapshot(&[(id, Decimal::ONE, 50000.into())], &[]);
                gate.on_equity_at(100000.into(), t0 / 1_000_000);
                let mark = |value: &str, t: u64| {
                    msgbus::publish_mark_price(
                        msgbus::switchboard::get_mark_price_topic(id),
                        &MarkPriceUpdate::new(id, Price::from(value), t.into(), t.into()),
                    )
                };
                mark("50000", t0);
                let mut q = quote(id);
                q.ts_event = t2.into();
                q.ts_init = t2.into();
                let request = VenueTwapRequest {
                    side: OrderSide::Buy,
                    quantity: Decimal::new(2, 3),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                };
                ctx.admit_twap(q, request, &ctx.order_book_freshness(id, Some(q)))
                    .unwrap();
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                assert_eq!(
                    ctx.node.risk_engine.borrow().trading_state(),
                    TradingState::Active
                );
                mark("48000", t2 - 1);
                let risk = gate.status();
                assert_eq!(risk.current_equity, Some(98000.into()));
                assert!(risk.paused);
                assert!(risk.halt_reason.unwrap().contains(if daily {
                    "max_daily_loss"
                } else {
                    "max_drawdown_pct"
                }));
                assert_eq!(
                    ctx.node.risk_engine.borrow().trading_state(),
                    TradingState::Reducing
                );
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn native_twap_admission_does_not_hide_daily_loss() {
        assert_twap_mark_halt(true);
    }

    #[test]
    fn native_twap_admission_does_not_hide_drawdown() {
        assert_twap_mark_halt(false);
    }

    #[test]
    fn twap_emergency_stop_marks_only_the_matching_inflight_submission() {
        let mut book = TwapBook::default();
        assert!(!book.mark_for_cancel(None));
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        book.pending = Some(pending(btc));
        assert_eq!(book.unconfirmed_count(), 1);
        assert!(!book.mark_for_cancel(Some(InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"))));
        assert!(!book.pending.as_ref().unwrap().cancel_on_ack);
        assert!(book.mark_for_cancel(Some(btc)));
        assert!(book.pending.take().unwrap().cancel_on_ack);
        assert_eq!(book.unconfirmed_count(), 0);
    }
}
