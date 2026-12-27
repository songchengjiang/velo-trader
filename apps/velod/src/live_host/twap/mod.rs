//! Native plans execute on Hyperliquid, independently of the daemon and ordinary order cache.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::{
        Bound::{Excluded, Unbounded},
        RangeInclusive,
    },
    rc::Rc,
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
    identifiers::{ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::Position,
    reports::{ExecutionMassStatus, OrderStatusReport},
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use velo_command::{
    command::{Amount, Side, TWAP_MAX_MINUTES, TWAP_MIN_MINUTES, TwapArgs, TwapCmd},
    protocol::{CommandError, ExchangeResult, TwapCancel, TwapHistoryEntry, TwapPlaced},
};
use velo_engine_core::risk_guard::{OpeningPriceCheck, ProposedRiskOrder, quote_budget_remaining};
use velo_storage::{AuditEvent, AuditRecord};
use velo_venues::{HyperliquidAdapter, OrderDenial, VenueError, VenueTwap, VenueTwapRequest};

use super::{LiveNodeContext, venue_err_to_cmd, venue_query};

mod commands;
mod interval;
mod ledger;
mod projection;
mod sync;
#[cfg(test)]
mod tests;

#[cfg(test)]
use commands::{check_position, check_quote, plan_size, proposed};
use interval::*;
use ledger::*;
use projection::RestingProjection;

pub(super) fn is_reconciliation_order(order: &OrderAny) -> bool {
    order.init_event().reconciliation
        && order
            .tags()
            .is_some_and(|tags| tags.iter().any(|t| t.as_str() == RECONCILIATION_ORDER_TAG))
}

fn invalid(reason: impl std::fmt::Display) -> CommandError {
    CommandError::new("invalid_input", reason.to_string())
}

#[derive(Default)]
pub(super) struct TwapBook {
    // Local reservation keys never go on the wire. Keep the original key
    // through recovery, even when the first venue ID arrives via history.
    pending: Option<PendingTwap>,
    // Earliest matching venue start per new ID during the serialized submit.
    // Discarded on every reply, including a direct ACK or rejection.
    pre_ack_starts: HashMap<u64, u64>,
    live: HashMap<u64, TwapHold>,
    // This session's unknown submissions claimed after an emergency sweep.
    // A cancel receipt cannot retire them. Only a committed terminal can.
    recovery_cancels: HashMap<u64, RecoveryCancel>,
    // Actual sweep targets of the one serialized, not-yet-bound attempt.
    pending_sweeps: HashSet<(ClientOrderId, u64)>,
    // A terminal observation alone cannot retire a reservation.
    terminal: HashSet<u64>,
    // A cancel ACK can beat the private terminal event and its REST image.
    awaiting_terminal: HashMap<u64, std::sync::Arc<velo_venues::hyperliquid::TwapCancelWatch>>,
    // Keep provenance after a hold is retired. Later local submissions
    // can encounter new external parents alongside old local ones.
    local_ids: HashSet<u64>,
    // Session-only close authority. Never persisted or used by risk attribution.
    certified_position_fills: HashMap<InstrumentId, HashMap<PositionFillId, CertifiedTwapFill>>,
    pending_repairs: HashMap<InstrumentId, sync::PendingRepairAnchor>,
    // Exchange time of the preceding committed non-flat image, per market.
    clearinghouse_times_ns: HashMap<InstrumentId, u64>,
    // This book belongs to one execution account. The venue ID and
    // immutable plan identity must agree across all reads on that account.
    progress: HashMap<u64, PlanProgress>,
    // Unknown IDs at or below this watermark may have been evicted.
    // Non-monotonic issuance costs availability, never a second credit.
    evicted_through: Option<u64>,
    // Signed net at the covered quantities, including pre-existing positions.
    position_basis: HashMap<String, PositionBasis>,
    observation: u64,
    // Account-wide completion sequence shared by all recovery callers. A
    // TWAP observation can change without an account read and vice versa.
    pub(super) completed_recoveries: u64,
    pub(super) completed_target: u64,
    pub(super) completed_start_observation: u64,
    pub(super) completed_generation: crate::nuke_manager::AccountGeneration,
    // A failed attempt can finish before the reconnect stream is ready.
    // Only publication advances the native opening recovery boundary.
    pub(super) published_generation: crate::nuke_manager::AccountGeneration,
    pub(super) readers: usize,
    pub(super) query_readers: usize,
    pub(super) non_query_readers_idle: Rc<tokio::sync::Notify>,
    state_changed: Rc<tokio::sync::Notify>,
    query_flight: std::rc::Weak<QueryFlight>,
    snapshot_in_flight: bool,
    recovery_query: Option<(RecoveryRead, HashMap<u64, VenueTwap>)>,
    recovery_progress: Rc<tokio::sync::Notify>,
    quiet_history: Option<(TwapStream, u64)>,
    active_read: Option<ActiveRead>,
    overlapping_reads: u64,
    slice_read: Option<SliceRead>,
    // A failed or cancelled read invalidates even a successful response
    // that was already in flight. One proven contradiction suffices.
    failed_reads: u64,
    invalid_window: Option<u64>,
    conflicts: HashSet<u64>,
    projections: HashMap<UUID4, RestingProjection>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct TwapStream {
    connection: u64,
    private: u64,
    mirror: (u64, u64),
}

#[derive(Clone, Copy, PartialEq)]
struct RecoveryRead {
    generation: crate::nuke_manager::AccountGeneration,
    private: u64,
    activity: u64,
    execution: u64,
    failures: u64,
    epoch: u64,
    recovery: u64,
    observation: u64,
}

// Bound the published observation to its owner even when a recovery
// future is dropped before it can report success or failure.
pub(super) struct RecoveryQueries<'a>(pub(super) &'a LiveNodeContext);

impl Drop for RecoveryQueries<'_> {
    fn drop(&mut self) {
        let mut book = self.0.execution.twaps.borrow_mut();
        // A reconnect can enter recovery before the private stream has
        // replayed fills. That early gate check did not attempt a snapshot.
        if book.snapshot_in_flight || book.recovery_query.is_some() {
            book.snapshot_in_flight = false;
            book.recovery_query = None;
            book.recovery_progress.notify_waiters();
        }
    }
}

// One observation of a committed partial plan may be joined by an
// immediate ID query. Never publish it to admission, cancel or close.
struct ActiveRead {
    ids: HashSet<u64>,
    stream: TwapStream,
    observation: u64,
    execution: u64,
    epoch: u64,
    at: tokio::time::Instant,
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
struct QueryFlight {
    generation: (Option<u64>, Option<u64>, u64),
    result: tokio::sync::watch::Sender<Option<Result<Vec<VenueTwap>, CommandError>>>,
}

struct HistoryRead<'a> {
    ctx: &'a LiveNodeContext,
    query: bool,
}

impl Drop for HistoryRead<'_> {
    fn drop(&mut self) {
        let mut book = self.ctx.execution.twaps.borrow_mut();
        book.readers -= 1;
        book.query_readers -= usize::from(self.query);
        if !self.query && book.readers == book.query_readers {
            book.non_query_readers_idle.notify_waiters();
        }
    }
}

struct PlanProgress {
    highest: VenueTwap,
    // Only raw parent events establish these bounds. In particular, a late
    // slice advances highest but cannot move a previously observed end.
    parents: ParentBounds,
    // invalid_window names the first bad plan for account verification.
    // Cancellation needs every affected ID, even after a clean reread.
    contradictory: bool,
    // Only advanced by a successfully verified account image.
    covered: Decimal,
    // Children are append-only. A newly proved execution can expose a
    // gap or an overlap conflict even at an unchanged parent cumulative.
    verified_children: usize,
    archived: bool,
    archived_last_ms: u64,
    archived_digest: [u8; 32],
    // The whole-set digest cannot identify a single reassigned child.
    // Keep only ownership keys, released with this parent on eviction.
    archived_claims: Box<[(FillKey, Decimal)]>,
}

// Keep the first and last raw event time per distinct cumulative.
// Replays at the same fill level do not grow the book. The two phases
// have different tie rules; terminal status stays in highest.
#[derive(Default)]
struct ParentBounds {
    last_active: (u64, bool),
    active: BTreeMap<Decimal, (u64, u64)>,
    terminal: BTreeMap<Decimal, (u64, u64)>,
}

impl ParentBounds {
    fn observe(&mut self, row: &VenueTwap) {
        let time = row.updated_at_ms;
        let fills = if row.is_active() {
            // Only activation may tie a terminal timestamp.
            self.last_active = self.last_active.max((time, row.status != "activated"));
            &mut self.active
        } else {
            &mut self.terminal
        };
        let (first, last) = fills.entry(row.executed_quantity).or_insert((time, time));
        *first = (*first).min(time);
        *last = (*last).max(time);
    }

    fn contradicts(&self, row: &VenueTwap) -> bool {
        let time = row.updated_at_ms;
        let qty = row.executed_quantity;
        let active = row.is_active();
        let fills = if active {
            if let Some((&least, &(first, _))) = self.terminal.first_key_value()
                && ((time, row.status != "activated") > (first, false) || qty > least)
            {
                return true;
            }
            &self.active
        } else {
            if self.last_active > (time, false)
                || self
                    .active
                    .last_key_value()
                    .is_some_and(|(&max, _)| max > qty)
            {
                return true;
            }
            &self.terminal
        };
        // The intervals are ordered until a conflict latches. Only active
        // events may report different quantities at the same instant.
        let reversed = |a, b| a > b || (!active && a == b);
        fills
            .range(..qty)
            .next_back()
            .is_some_and(|(_, &(_, last))| reversed(last, time))
            || fills
                .range((Excluded(qty), Unbounded))
                .next()
                .is_some_and(|(_, &(first, _))| reversed(time, first))
    }
}

impl PlanProgress {
    // A hold records the account snapshot time. A verified child can
    // advance that time beyond the latest raw parent (and vice versa).
    // Never write this projection back into ParentBounds.
    fn snapshot_time(&self, row: &VenueTwap) -> u64 {
        self.highest
            .updated_at_ms
            .max(self.parents.last_active.0)
            .max(row.updated_at_ms)
    }

    fn project_snapshot(&self, row: &mut VenueTwap) {
        let highest = &self.highest;
        if same_plan(highest, row) {
            row.executed_quantity = highest.executed_quantity;
            row.executed_notional = highest.executed_notional;
            row.updated_at_ms = self.snapshot_time(row);
        }
    }

    fn contradicts(&self, row: &VenueTwap) -> bool {
        same_plan(&self.highest, row)
            && (contradicts_terminal(&self.highest, row) || self.parents.contradicts(row))
    }

    fn last_evidence_ms(&self) -> u64 {
        let row = &self.highest;
        row.slices
            .iter()
            .map(|s| s.time)
            .fold(row.updated_at_ms.max(self.archived_last_ms), u64::max)
    }

    // Hash the entire multiset after the adapter has deduplicated wire
    // retransmissions. Fixed-width fields make the encoding unambiguous.
    // An absent window is not a claim about the old children. A nonempty
    // window must prove the complete set, including multiplicity.
    fn slice_digest(row: &VenueTwap) -> [u8; 32] {
        let mut slices: Vec<_> = row.slices.iter().collect();
        slices.sort_unstable_by_key(|s| {
            (
                s.time,
                s.oid,
                s.tid,
                s.side as u8,
                s.qty,
                s.start_position,
                s.price,
            )
        });
        let mut digest = Sha256::new();
        digest.update((slices.len() as u64).to_le_bytes());
        for s in slices {
            digest.update(s.time.to_le_bytes());
            digest.update(s.oid.to_le_bytes());
            digest.update(s.tid.to_le_bytes());
            digest.update([s.side as u8]);
            for value in [s.qty, s.start_position, s.price] {
                digest.update(value.normalize().serialize());
            }
        }
        digest.finalize().into()
    }

    fn matches_archive(&self, row: &VenueTwap) -> bool {
        let prev = &self.highest;
        same_plan(prev, row)
            && prev.status == row.status
            && prev.executed_quantity == row.executed_quantity
            && prev.executed_notional == row.executed_notional
            && prev.updated_at_ms == row.updated_at_ms
            && (row.slices.is_empty() || Self::slice_digest(row) == self.archived_digest)
    }

    fn complete_children(&self) -> bool {
        // Archiving a settled summary is safe for the net ledger, but the
        // archive itself cannot supply evidence of missing executions.
        let quantity: Decimal = if self.archived {
            self.archived_claims.iter().map(|(key, _)| key.qty).sum()
        } else {
            self.highest.slices.iter().map(|s| s.qty).sum()
        };
        !self.contradictory
            && !self.highest.slices_truncated
            && quantity == self.highest.executed_quantity
    }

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

#[derive(Clone)]
struct TwapHold {
    order: ProposedRiskOrder,
    coin: String,
    minutes: u32,
    randomize: bool,
    start_window: Option<RangeInclusive<u64>>,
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
            start_window: None,
            last: Some(row),
            source,
        }
    }

    // A raw replay can precede the last snapshot, which can also include
    // newer child fills. Compare raw progress only against raw parents.
    fn matches(&self, row: &VenueTwap) -> bool {
        row.coin == self.coin
            && row.quantity == self.order.quantity
            && row.side == self.order.side
            && row.reduce_only == self.order.reduce_only
            && row.minutes == self.minutes
            && row.randomize == self.randomize
            && self
                .start_window
                .as_ref()
                .is_none_or(|w| w.contains(&row.started_at_ms))
            && self
                .last
                .as_ref()
                .is_none_or(|prev| prev.started_at_ms == row.started_at_ms)
    }

    fn recovery_audit(&self, id: u64, action: &str) -> AuditRecord {
        AuditRecord::now(AuditEvent::NativeTwap {
            action: action.into(),
            attempt_id: Some(self.order.client_order_id.to_string()),
            twap_id: Some(id),
            instrument_id: self.order.instrument_id.to_string(),
            side: if self.order.side == OrderSide::Buy {
                Side::Buy
            } else {
                Side::Sell
            }
            .to_string(),
            qty: self.order.quantity.to_string(),
            minutes: self.minutes,
            randomize: self.randomize,
            reduce_only: self.order.reduce_only,
        })
    }

    fn matches_snapshot(&self, row: &VenueTwap) -> bool {
        self.matches_as_of(row, row.updated_at_ms)
    }

    fn matches_as_of(&self, row: &VenueTwap, updated_at_ms: u64) -> bool {
        self.matches(row)
            && self.last.as_ref().is_none_or(|prev| {
                prev.updated_at_ms <= updated_at_ms
                    && prev.executed_quantity <= row.executed_quantity
            })
    }
}

// Only a queued send needs the original dispatch window and pre-submit IDs.
// Every state continues to count as unconfirmed until terminal commit.
enum RecoveryCancel {
    Queued(Rc<PendingTwap>),
    Withheld,
    Attempted,
}

struct PendingTwap {
    hold: TwapHold,
    before: HashSet<u64>,
    candidates: HashSet<u64>,
    pre_ack_conflicts: HashSet<u64>,
    submitted_ms: u64,
    unknown_ms: Option<u64>,
    cancel_on_ack: bool,
}

impl PendingTwap {
    fn remember_conflict(&mut self, id: u64) {
        // An external identity conflict can clear on a matching reread.
        // Keep disputes about a candidate even after the ACK timed out.
        if (self.unknown_ms.is_none() || self.candidates.contains(&id))
            && id != 0
            && !self.before.contains(&id)
        {
            self.pre_ack_conflicts.insert(id);
        }
    }

    fn matches_submission(&self, row: &VenueTwap) -> bool {
        row.twap_id != 0
            && !self.before.contains(&row.twap_id)
            && row.started_at_ms >= self.submitted_ms
            && self.hold.matches(row)
    }

    fn candidate(&self, row: &VenueTwap, until: u64) -> bool {
        row.started_at_ms <= until && self.matches_submission(row)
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

fn contradicts_terminal(prev: &VenueTwap, row: &VenueTwap) -> bool {
    if prev.is_active() || !same_plan(prev, row) {
        return false;
    }
    if !row.is_active() {
        return row.status != prev.status;
    }
    // Only activation can share the terminal timestamp. Even an older
    // event cannot be a replay if it proves a higher cumulative fill.
    row.executed_quantity > prev.executed_quantity
        || row.updated_at_ms > prev.updated_at_ms
        || (row.updated_at_ms == prev.updated_at_ms && row.status != "activated")
}

fn child_claims(row: &VenueTwap) -> impl Iterator<Item = (FillKey, Decimal)> {
    row.slices
        .iter()
        .enumerate()
        .map(|(i, child)| (FillKey::child(row, i), child.start_position))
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
    fn finish_submission(&mut self, unknown_ms: Option<u64>) {
        let starts = std::mem::take(&mut self.pre_ack_starts);
        if let Some(until) = unknown_ms {
            let pending = self.pending.as_mut().expect("serialized TWAP");
            pending.unknown_ms = Some(until);
            for (id, start) in starts {
                if start <= until {
                    pending.candidates.insert(id);
                }
            }
        }
    }

    fn bind_ack(&mut self, id: u64, pending: PendingTwap, ack_ms: u64) {
        // History can carry seconds as well as milliseconds. Allow one
        // coarse tick of rounding/clock skew at either end of the actual
        // dispatch interval. A late history read must never extend it.
        const START_TOLERANCE_MS: u64 = 1_000;
        let mut hold = pending.hold;
        let reversed = ack_ms < pending.submitted_ms;
        hold.start_window = Some(if reversed {
            // Never turn an inverted local clock interval into a valid one.
            pending.submitted_ms..=ack_ms
        } else {
            pending.submitted_ms.saturating_sub(START_TOLERANCE_MS)
                ..=ack_ms.saturating_add(START_TOLERANCE_MS)
        });
        // A concurrent read may have recorded this ID before its ACK.
        // Keep the original reservation even if that evidence conflicts.
        let conflict = reversed
            || pending.pre_ack_conflicts.contains(&id)
            || self.conflicts.contains(&id)
            || self
                .progress
                .get(&id)
                .is_some_and(|p| !hold.matches(&p.highest));
        self.local_ids.insert(id);
        self.live.insert(id, hold);
        if conflict {
            self.record_contradiction(id);
            self.slice_read = None;
        }
    }

    fn record_identity_conflict(&mut self, id: u64) {
        if self
            .live
            .get(&id)
            .is_some_and(|h| h.source == HoldSource::Local)
        {
            self.record_contradiction(id);
        } else {
            // A matching reread can clear an external conflict before the
            // ACK arrives. Remember it only for this submission's ID check.
            if let Some(p) = &mut self.pending {
                p.remember_conflict(id);
            }
            // An external identity can still be restored by a matching read.
            self.conflicts.insert(id);
            self.observation += 1;
        }
    }

    fn record_contradiction(&mut self, id: u64) {
        if self.possibly_evicted(id) {
            self.record_replay(id);
        } else {
            let first = *self.invalid_window.get_or_insert(id);
            if let Some(plan) = self.progress.get_mut(&id) {
                plan.contradictory = true;
                self.conflicts.insert(id);
            } else {
                // One untracked witness suffices for the account, but any
                // new ID in this response could be the pending order's ACK.
                if let Some(p) = &mut self.pending {
                    p.remember_conflict(id);
                }
                if id == first || self.live.contains_key(&id) {
                    self.conflicts.insert(id);
                }
            }
        }
        self.observation += 1;
    }

    // Evidence belongs to the attempt. Recording an observation never consumes
    // the attempt or releases risk, even if the following account read fails.
    fn observe(&mut self, history: &[VenueTwap]) {
        for row in history {
            if self.possibly_evicted(row.twap_id) {
                // One sticky conflict is sufficient even for a replay flood.
                self.record_replay(row.twap_id);
                self.observation += 1;
                continue;
            }
            if let Some(p) = &mut self.pending {
                if let Some(until) = p.unknown_ms {
                    if p.candidate(row, until) && p.candidates.insert(row.twap_id) {
                        self.observation += 1;
                    }
                } else if p.matches_submission(row)
                    && self
                        .pre_ack_starts
                        .get(&row.twap_id)
                        .is_none_or(|&start| row.started_at_ms < start)
                {
                    // The venue clock can lead this read. With the lower
                    // bound already checked, the earliest matching start
                    // decides whether any observation fits the final window.
                    self.pre_ack_starts.insert(row.twap_id, row.started_at_ms);
                    self.observation += 1;
                }
            }
            // A queued cancel is still deciding ownership. Inspect the row
            // before rejecting a changed identity: the old external plan
            // can be restored later, but this send cannot be reauthorized.
            for (&id, state) in &mut self.recovery_cancels {
                if let RecoveryCancel::Queued(pending) = state
                    && id != row.twap_id
                    && let Some(until) = pending.unknown_ms
                    && pending.candidate(row, until)
                {
                    *state = RecoveryCancel::Withheld;
                }
            }
            // An ACK binds the local reservation before the venue supplies
            // its first timestamp. Never seed progress with a different plan.
            if self.live.get(&row.twap_id).is_some_and(|h| !h.matches(row)) {
                self.record_identity_conflict(row.twap_id);
                continue;
            }
            let Some(progress) = self.progress.get_mut(&row.twap_id) else {
                let mut parents = ParentBounds::default();
                parents.observe(row);
                self.progress.insert(
                    row.twap_id,
                    PlanProgress {
                        highest: row.clone(),
                        parents,
                        contradictory: self.conflicts.contains(&row.twap_id),
                        covered: Decimal::ZERO,
                        verified_children: 0,
                        archived: false,
                        archived_last_ms: 0,
                        archived_digest: [0; 32],
                        archived_claims: Box::default(),
                    },
                );
                self.observation += 1;
                continue;
            };
            if !same_plan(&progress.highest, row) {
                // Invalidate an in-flight read without mixing two identities.
                self.record_identity_conflict(row.twap_id);
                continue;
            }
            // A later matching identity cannot resolve contradictory parent
            // evidence. Invalidate any verification already reading positions.
            if progress.contradicts(row) {
                self.record_contradiction(row.twap_id);
                continue;
            }
            progress.parents.observe(row);
            if progress.archived {
                if !progress.matches_archive(row) {
                    self.conflicts.insert(row.twap_id);
                    self.observation += 1;
                }
                continue;
            }
            let prev = &mut progress.highest;
            if !progress.contradictory
                && self.invalid_window != Some(row.twap_id)
                && self.conflicts.remove(&row.twap_id)
            {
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
            if advanced || ended || (!row.is_active() && row.updated_at_ms > prev.updated_at_ms) {
                prev.updated_at_ms = prev.updated_at_ms.max(row.updated_at_ms);
                self.observation += 1;
            }
        }
    }

    // A zero/partial terminal row can race its last child. Sample once
    // more after release even when the history itself did not change.
    fn terminal_follow_up(&self) -> bool {
        self.slice_read.as_ref().is_some_and(|last| !last.retried)
            && self.progress.values().any(|p| {
                !self.terminal.contains(&p.highest.twap_id)
                    && !p.highest.is_active()
                    && p.highest.executed_quantity < p.highest.quantity
            })
    }

    fn has_uncovered_terminal(&self) -> bool {
        self.progress
            .values()
            .any(|p| !p.highest.is_active() && p.needs_verification())
    }

    pub(super) fn unconfirmed_count(&self) -> u32 {
        u32::try_from(self.recovery_cancels.len())
            .unwrap_or(u32::MAX)
            .saturating_add(self.pending.is_some().into())
    }

    fn mark_for_cancel(&mut self, scope: Option<InstrumentId>) -> bool {
        if let Some(pending) = &mut self.pending
            && scope.is_none_or(|id| id == pending.hold.order.instrument_id)
        {
            if !pending.cancel_on_ack {
                self.pending_sweeps.clear();
            }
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
            !self.possibly_evicted(row.twap_id)
                && pending.candidate(row, until)
                && !(pending.cancel_on_ack && pending.pre_ack_conflicts.contains(&row.twap_id))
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
                    let plan = &self.progress[&row.twap_id];
                    // Raw parents were checked before fetching slices. A
                    // child-enriched row has no raw time or quantity
                    // to compare again. New children are covered above by
                    // has_uncovered_terminal, even at unchanged cumulative.
                    return !same_plan(&plan.highest, row)
                        || (row.slices.is_empty() && plan.contradicts(row))
                        || (!row.is_active() && row.status != plan.highest.status);
                }
                self.live.get(&row.twap_id).map_or_else(
                    || row.is_active(),
                    |hold| {
                        if !row.is_active() {
                            return true;
                        }
                        let Some(plan) = self
                            .progress
                            .get(&row.twap_id)
                            .filter(|p| p.highest.is_active() && same_plan(&p.highest, row))
                        else {
                            return !hold.matches_as_of(row, row.updated_at_ms);
                        };
                        // The raw activation can still report zero after the
                        // snapshot has committed a child. Compare that replay
                        // on the same basis as project_snapshot, without
                        // projecting over a new or contradictory parent.
                        let replay = row.slices.is_empty()
                            && row.executed_quantity < plan.highest.executed_quantity
                            && hold.last.as_ref().is_some_and(|prev| {
                                row.updated_at_ms <= prev.updated_at_ms
                                    && prev.executed_quantity == plan.highest.executed_quantity
                            })
                            && !plan.contradicts(row)
                            && !plan.needs_verification()
                            && plan.complete_children();
                        !hold.matches_as_of(
                            if replay { &plan.highest } else { row },
                            plan.snapshot_time(row),
                        )
                    },
                )
            })
    }
}

struct CertifiedCoin {
    instrument: InstrumentId,
    // With an unchanged native watermark, an ordinary fill can still
    // change the verified overlap. Advance it only when the coin is idle.
    ordinary_image: Option<(Decimal, OrdinaryFills)>,
}

#[derive(Default)]
pub(super) struct TwapSnapshot {
    cold_fills: HashMap<String, Rc<ColdWindow>>,
    raced: bool,
    unsafe_to_reuse: bool,
    last_terminal_ms: Option<u64>,
    history: Vec<VenueTwap>,
    restored: HashMap<u64, ProposedRiskOrder>,
    binding: Option<(ClientOrderId, u64)>,
    observation: u64,
    settled: HashMap<String, PositionBasis>,
    certified: HashMap<String, CertifiedCoin>,
    certified_fills: HashMap<InstrumentId, Vec<(PositionFillId, CertifiedTwapFill)>>,
    pub(super) clearinghouse_times_ns: HashMap<InstrumentId, u64>,
    verified_revision: Option<u64>,
    window: Option<SliceWindow>,
    read_stream: Option<TwapStream>,
}

impl TwapSnapshot {
    pub(super) fn revision_current(&self, ctx: &LiveNodeContext) -> bool {
        self.verified_revision == Some(ctx.execution.execution_revision.get())
    }

    pub(super) fn needs_fresh_positions(
        &self,
        min_snapshot_ms: Option<u64>,
        flat: bool,
        has_open_orders: bool,
    ) -> bool {
        let Some(bound) = min_snapshot_ms else {
            return true;
        };
        self.raced
            || self.unsafe_to_reuse
            || (!flat && has_open_orders)
            || self.last_terminal_ms.is_some_and(|last| last >= bound)
            || self
                .cold_fills
                .values()
                .filter_map(|window| window.max_fill_ms())
                .any(|ms| ms >= bound)
    }
}

const MAX_ARCHIVED_TWAPS: usize = 4096;
const ARCHIVE_GRACE_MS: u64 = 24 * 60 * 60 * 1000;

// Only the caller that fetched both windows owns this proof. Never use a
// cached read, or the accumulated children in highest, as proof of absence.
pub(crate) struct SliceWindow {
    present: HashSet<u64>,
    cutoff: Option<u64>,
    observed_ms: u64,
}

impl SliceWindow {
    fn new(
        history: &[VenueTwap],
        retained: &[VenueTwap],
        cutoff: Option<u64>,
        observed_ms: u64,
    ) -> Self {
        Self {
            present: history
                .iter()
                .chain(retained.iter().filter(|row| !row.slices.is_empty()))
                .map(|r| r.twap_id)
                .collect(),
            cutoff,
            observed_ms,
        }
    }

    fn outside(&self, p: &PlanProgress) -> bool {
        let row = &p.highest;
        let last = p.last_evidence_ms();
        !self.present.contains(&row.twap_id)
            && match self.cutoff {
                Some(cutoff) => cutoff > last,
                None => self.observed_ms.saturating_sub(last) > ARCHIVE_GRACE_MS,
            }
    }
}

impl TwapBook {
    fn possibly_evicted(&self, id: u64) -> bool {
        self.evicted_through.is_some_and(|last| id <= last) && !self.progress.contains_key(&id)
    }

    fn record_replay(&mut self, id: u64) {
        if !self
            .conflicts
            .iter()
            .any(|other| self.possibly_evicted(*other))
        {
            self.conflicts.insert(id);
        }
    }

    fn observe_slices(&mut self, row: &VenueTwap) {
        let Some(progress) = self.progress.get_mut(&row.twap_id) else {
            self.record_replay(row.twap_id);
            self.observation += 1;
            return;
        };
        if progress.archived {
            if !progress.matches_archive(row) {
                self.conflicts.insert(row.twap_id);
                self.observation += 1;
            }
            return;
        }
        let prev = &mut progress.highest;
        // A conflicting parent cannot change the identity or erase observed children.
        if prev.coin == row.coin && prev.side == row.side {
            let changed = merge_slices(prev, row);
            let window_changed =
                same_plan(prev, row) && prev.slices_truncated != row.slices_truncated;
            if window_changed {
                prev.slices_truncated = row.slices_truncated;
            }
            if changed || window_changed {
                self.observation += 1;
            }
        }
    }

    fn prune_position_fills(&mut self, cache: &Cache) {
        self.certified_position_fills.retain(|id, entries| {
            let open = cache.positions_open_refs(None, Some(id), None, None, None);
            entries.retain(|(pid, _, _), proof| {
                open.iter()
                    .any(|p| p.id == *pid && p.opening_order_id == proof.opening_order_id)
            });
            !entries.is_empty()
        });
    }

    fn prune_certified(
        &mut self,
        ctx: &LiveNodeContext,
        mut certified: HashMap<String, CertifiedCoin>,
        window: Option<&SliceWindow>,
    ) {
        if self.pending.is_some()
            || self.readers != 0
            || !self.conflicts.is_empty()
            || certified.is_empty()
        {
            return;
        }
        let cache = ctx.node.cache.borrow();
        for hold in self.live.values() {
            certified.remove(&hold.coin);
        }
        for p in self.progress.values() {
            let row = &p.highest;
            // This equality also rules out truncated partials and every
            // terminal follow-up, including a zero-fill cancellation after retry.
            if row.is_active() || p.needs_verification() || row.executed_quantity != row.quantity {
                certified.remove(&row.coin);
            }
        }
        certified.retain(|coin, scope| {
            let Some(basis) = self.position_basis.get(coin) else {
                return true;
            };
            let Some(owner) = &basis.owner else {
                return true;
            };
            // Do not infer closure from failure to validate a repair. A mixed
            // or changed manual position may still contain the proven debit.
            owner.adjustment.is_zero()
                || !cache
                    .positions_open_refs(
                        None,
                        Some(&scope.instrument),
                        None,
                        Some(&ctx.account_id),
                        None,
                    )
                    .iter()
                    .any(|p| p.id != owner.pid || Some(p.opening_order_id) == owner.last_repair)
        });
        if certified.is_empty() {
            return;
        }
        self.prune_projections(
            &cache,
            &certified.values().map(|scope| scope.instrument).collect(),
        );
        for (coin, scope) in &mut certified {
            let Some(basis) = self.position_basis.get_mut(coin) else {
                continue;
            };
            if let Some((net, ordinary)) = scope.ordinary_image.take() {
                basis.net = net;
                basis.ordinary = ordinary;
            }
            basis.owner = None;
            if let Some(local) = basis.local.take() {
                basis.folded = Some(FoldedCuts {
                    opening: local.submissions[0],
                    summaries: local.intervals,
                });
            }
        }
        if let Some(window) = window {
            self.archive(&certified, window);
        }
    }

    fn archive(&mut self, certified: &HashMap<String, CertifiedCoin>, window: &SliceWindow) {
        let mut eligible = HashSet::new();
        let mut archived = 0;
        for (&id, p) in &self.progress {
            archived += usize::from(p.archived);
            let row = &p.highest;
            if self.terminal.contains(&id)
                && certified.contains_key(&row.coin)
                && self.position_basis.get(&row.coin).is_some_and(|basis| {
                    // A resting inference is in the account total but has
                    // no real execution boundary yet. Do not absorb it
                    // into the prefix and then demand it a second time.
                    basis.local.is_none() && (p.archived || !basis.ordinary.unresolved_projection)
                })
                && window.outside(p)
            {
                eligible.insert(id);
            }
        }
        // Never punch a hole in a replay or split a shared summary cut.
        // Restrict new releases to a prefix, even if a later parent happens
        // to leave both windows first. Existing archives carry no path.
        loop {
            let before = eligible.len();
            let mut protected = HashMap::new();
            for (&id, p) in &self.progress {
                if !p.archived && !eligible.contains(&id) {
                    let row = &p.highest;
                    let first = row
                        .slices
                        .iter()
                        .map(|s| s.time)
                        .min()
                        .unwrap_or(row.started_at_ms);
                    let time = protected.entry(row.coin.as_str()).or_insert(first);
                    *time = first.min(*time);
                }
            }
            eligible.retain(|id| {
                let p = &self.progress[id];
                p.archived
                    || protected
                        .get(p.highest.coin.as_str())
                        .is_none_or(|&t| p.last_evidence_ms() < t)
            });
            for coin in certified.keys() {
                if let Some(folded) = self
                    .position_basis
                    .get(coin)
                    .and_then(|b| b.folded.as_ref())
                {
                    for cut in &folded.summaries {
                        if cut.parents.iter().any(|p| !eligible.contains(&p.id)) {
                            for p in &cut.parents {
                                eligible.remove(&p.id);
                            }
                        }
                    }
                }
            }
            if before == eligible.len() {
                break;
            }
        }
        let mut changed = HashSet::new();
        let mut candidates = Vec::new();
        for id in eligible {
            let p = self.progress.get_mut(&id).expect("known parent");
            let through = p.last_evidence_ms();
            let row = &mut p.highest;
            candidates.push((row.updated_at_ms, id));
            if p.archived {
                continue;
            }
            let basis = self
                .position_basis
                .get_mut(&row.coin)
                .expect("certified basis");
            p.archived_last_ms = through;
            basis.ordinary.archived_through =
                Some(through.max(basis.ordinary.archived_through.unwrap_or_default()));
            changed.insert(row.coin.clone());
            p.archived_digest = PlanProgress::slice_digest(row);
            p.archived_claims = child_claims(row).collect();
            row.slices.clear();
            row.slices.shrink_to_fit();
            p.verified_children = 0;
            p.archived = true;
            archived += 1;
        }
        for coin in changed {
            let basis = self.position_basis.get_mut(&coin).expect("certified basis");
            if let Some(folded) = &mut basis.folded {
                folded
                    .summaries
                    .retain(|cut| cut.parents.iter().any(|p| !self.progress[&p.id].archived));
                for cut in &mut folded.summaries {
                    cut.predecessors
                        .retain(|id| self.progress.get(id).is_some_and(|p| !p.archived));
                }
                folded.summaries.shrink_to_fit();
            }
            // Both endpoints of ordinary_delta must use the SAME set of
            // children. Keep every ordinary key and rebase only the overlap.
            let mut counts = HashMap::new();
            let mut suffix = Decimal::ZERO;
            for p in self
                .progress
                .values()
                .filter(|p| !p.archived && p.highest.coin == coin)
            {
                if p.highest.side == OrderSide::Buy {
                    suffix += p.covered;
                } else {
                    suffix -= p.covered;
                }
                for i in 0..p.highest.slices.len() {
                    *counts.entry(FillKey::child(&p.highest, i)).or_default() += 1;
                }
            }
            // All remaining children are strictly later than this cut.
            // Undo the signed suffix exactly once. Ordinary copies of its
            // children contribute to both streams, so add their overlap back.
            let ordinary = &mut basis.ordinary;
            ordinary.match_slices(&counts);
            let through = ordinary.archived_through.expect("new archive");
            for (key, _) in &ordinary.executions {
                if key.time > through {
                    suffix += key.signed();
                }
            }
            ordinary.archived_net = basis.net - (suffix - ordinary.overlap);
            ordinary.verified_opening = None;
            ordinary.after_opening = 0;
            if let Some(folded) = &mut basis.folded
                && folded.opening.at_ms <= through
            {
                folded.opening = Submission {
                    at_ms: through,
                    net: ordinary.archived_net,
                    cuts: 0,
                    ordinary_tip: None,
                };
            }
        }
        if archived > MAX_ARCHIVED_TWAPS {
            candidates.sort_unstable();
            for (_, id) in candidates.into_iter().take(archived - MAX_ARCHIVED_TWAPS) {
                self.evicted_through = Some(id.max(self.evicted_through.unwrap_or_default()));
                self.progress.remove(&id);
                self.local_ids.remove(&id);
                self.terminal.remove(&id);
            }
        }
    }
}

#[test]
fn hidden_candidate_uses_the_final_closed_window_in_either_observation_order() {
    const FROM: u64 = 4_102_444_800_000;
    const UNTIL: u64 = FROM + 100;
    let row = |twap_id, start| VenueTwap {
        twap_id,
        coin: "BTC".into(),
        side: OrderSide::Buy,
        quantity: Decimal::new(2, 3),
        executed_quantity: Decimal::ZERO,
        executed_notional: Decimal::ZERO,
        reduce_only: false,
        minutes: 5,
        randomize: false,
        started_at_ms: start,
        updated_at_ms: start,
        status: "activated".into(),
        slices: vec![],
        slices_truncated: false,
    };
    let submit = || TwapBook {
        pending: Some(PendingTwap {
            hold: TwapHold {
                order: ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("TWAP-window"),
                    instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    strategy_id: None,
                    side: OrderSide::Buy,
                    price: nautilus_model::types::Price::from("50000"),
                    quantity: Decimal::new(2, 3),
                    reduce_only: false,
                    notional: Some(Decimal::from(103)),
                    is_resting_limit: false,
                },
                coin: "BTC".into(),
                minutes: 5,
                randomize: false,
                start_window: None,
                last: None,
                source: HoldSource::Local,
            },
            before: HashSet::from([7]),
            submitted_ms: FROM,
            candidates: HashSet::new(),
            pre_ack_conflicts: HashSet::new(),
            unknown_ms: None,
            cancel_on_ack: false,
        }),
        ..Default::default()
    };

    // Only the middle reads match. Neither the original identity nor a
    // later omission should decide whether the submission was ambiguous.
    for (starts, ambiguous) in [
        ([FROM - 1, FROM - 1], false),
        ([FROM, FROM], true),
        ([UNTIL, UNTIL], true),
        ([UNTIL + 1, UNTIL + 1], false),
        ([FROM - 1, UNTIL + 1], false),
        ([FROM - 1, UNTIL], true),
        ([UNTIL, FROM - 1], true),
        ([FROM, UNTIL + 1], true),
        ([UNTIL + 1, FROM], true),
    ] {
        let mut book = submit();
        let sell = VenueTwap {
            side: OrderSide::Sell,
            ..row(43, FROM)
        };
        book.observe(std::slice::from_ref(&sell));
        for start in starts {
            book.observe(&[row(43, start)]);
        }
        book.observe(&[sell, row(7, FROM)]);
        assert!(book.conflicts.is_empty());
        book.finish_submission(Some(UNTIL));
        assert!(book.pre_ack_starts.is_empty());
        assert!(book.mark_for_cancel(None));
        let visible = [row(42, UNTIL)];
        book.observe(&visible);
        let binding = book.recovery_binding(&visible).map(|(_, id)| id);
        assert_eq!(binding, (!ambiguous).then_some(42), "{starts:?}");
    }
    let mut book = submit();
    book.observe(&[row(43, FROM)]);
    book.finish_submission(None);
    assert!(book.pre_ack_starts.is_empty());
    let attempt = book.pending.take().unwrap();
    book.bind_ack(42, attempt, UNTIL);
    assert!(book.live.contains_key(&42) && book.conflicts.is_empty());
}
