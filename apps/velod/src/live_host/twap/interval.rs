use super::*;

pub(super) struct PositionBasis {
    pub(super) net: Decimal,
    // Cumulative signed fills, keyed by local order, at the same boundary as net.
    pub(super) ordinary: OrdinaryFills,
    pub(super) local: Option<LocalBoundary>,
    pub(super) folded: Option<FoldedCuts>,
    pub(super) owner: Option<ReductionOwner>,
}

// A send anchors subsequent changes. An earlier parent (including a
// locally acknowledged one) may already be in the new account image.
#[derive(Clone)]
pub(super) struct LocalBoundary {
    pub(super) submissions: Vec<Submission>,
    pub(super) earlier: HashSet<u64>,
    pub(super) intervals: Vec<CoveredInterval>,
}

// A local net separates two portions of the execution path. Covered
// intervals are ordered by verification, not by a parent's start clock.
#[derive(Clone, Copy)]
pub(super) struct Submission {
    pub(super) at_ms: u64,
    pub(super) net: Decimal,
    pub(super) cuts: usize,
    pub(super) ordinary_tip: Option<(FillKey, Decimal)>,
}

impl LocalBoundary {
    pub(super) fn latest(&self) -> &Submission {
        self.submissions.last().expect("local submission")
    }
}

// A one-way change independently confirmed by two account images.
// Keep the exact part of each parent's cumulative quantity at this cut.
// One parent may contribute to several cuts, and vice versa.
#[derive(Clone)]
pub(super) struct CoveredPart {
    pub(super) id: u64,
    pub(super) started_ms: u64,
    pub(super) before: Decimal,
    pub(super) quantity: Decimal,
}

#[derive(Clone)]
pub(super) struct CoveredInterval {
    pub(super) after_ms: Option<u64>,
    // The first cut after a submission may start at a net that already
    // includes earlier executions missing from the then-visible history.
    pub(super) predecessors: HashSet<u64>,
    pub(super) submitted_ms: u64,
    pub(super) parents: Vec<CoveredPart>,
    pub(super) from: Decimal,
    pub(super) to: Decimal,
}

impl CoveredInterval {
    // Build a candidate cut only from a one-way, summary-only movement.
    // Older detail in the same read must reconstruct the previous image.
    // This is committed only after comparing the proposed end with the
    // independent account snapshot.
    pub(super) fn propose(
        basis: &PositionBasis,
        anchor: &LocalBoundary,
        plans: &[&PlanProgress],
        ordinary: &OrdinaryFills,
        current: &[(FillKey, Decimal)],
        ordinary_delta: Decimal,
        replay: Option<&Replay>,
    ) -> Option<Self> {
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
    pub(super) fn follows(&self, unassigned: &HashMap<u64, Vec<u64>>) -> Option<u64> {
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

    pub(super) fn distance(&self, position: Decimal) -> Decimal {
        if self.to > self.from {
            position - self.from
        } else {
            self.from - position
        }
    }

    // Reserve the actual trades first. Only the unobserved remainder
    // of this same cut may fill holes between them. Its available
    // quantity increases at each contributing parent's venue start.
    pub(super) fn verify(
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

pub(super) type PositionFillId = (PositionId, ClientOrderId, TradeId);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum CertifiedFillKind {
    Slice {
        twap_id: u64,
        key: FillKey,
        start_position: Decimal,
    },
    Repair {
        twap_ids: Box<[u64]>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CertifiedTwapFill {
    pub(super) strategy_id: StrategyId,
    pub(super) opening_order_id: ClientOrderId,
    pub(super) signed_qty: Decimal,
    pub(super) kind: CertifiedFillKind,
}

pub(super) fn signed_fill(e: &OrderFilled) -> Decimal {
    let qty = e.last_qty.as_decimal();
    if e.order_side == OrderSide::Buy {
        qty
    } else {
        -qty
    }
}

impl CertifiedTwapFill {
    pub(super) fn new(p: &Position, e: &OrderFilled, kind: CertifiedFillKind) -> Self {
        Self {
            strategy_id: p.strategy_id,
            opening_order_id: p.opening_order_id,
            signed_qty: signed_fill(e),
            kind,
        }
    }
}

impl TwapBook {
    pub(super) fn certified_event(
        &self,
        p: &Position,
        e: &OrderFilled,
        order: &OrderAny,
        reduce_only: bool,
    ) -> bool {
        let Some(proof) = self
            .certified_position_fills
            .get(&p.instrument_id)
            .and_then(|entries| entries.get(&(p.id, e.client_order_id, e.trade_id)))
        else {
            return false;
        };
        let local = |id: &u64| {
            self.local_ids.contains(id)
                && !self.conflicts.contains(id)
                && self
                    .progress
                    .get(id)
                    .is_some_and(|plan| !reduce_only || plan.highest.reduce_only)
        };
        if proof.strategy_id != p.strategy_id
            || proof.opening_order_id != p.opening_order_id
            || proof.signed_qty != signed_fill(e)
            || !order.init_event().reconciliation
        {
            return false;
        }
        match &proof.kind {
            CertifiedFillKind::Slice { twap_id, key, .. } => {
                local(twap_id)
                    && position_repair(order).is_ok_and(|r| r.is_none())
                    && order.venue_order_id() == Some(e.venue_order_id)
                    && e.venue_order_id.as_str().parse() == Ok(key.oid)
                    && e.ts_event.as_millis() == key.time
                    && e.order_side == key.side
                    && e.last_qty.as_decimal() == key.qty
            }
            CertifiedFillKind::Repair { twap_ids } => {
                !twap_ids.is_empty()
                    && twap_ids.iter().all(local)
                    && position_repair(order).is_ok_and(|r| r == Some(e))
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct ReductionOwner {
    // A verified local parent may still report a late debit after its
    // reservation is released. Never carry it across a new owner basis.
    pub(super) retired: HashSet<u64>,
    pub(super) pid: PositionId,
    pub(super) opening: ClientOrderId,
    pub(super) since_ns: u64,
    pub(super) adjustment: Decimal,
    pub(super) last_repair: Option<ClientOrderId>,
}

// Claimed venue orders also have reconciliation=true, and without a CLOID
// their CID equals the OID. Even the initial fill can be inferred. Only the
// native position-repair tag AND a verified synthetic fill exempt an order.
pub(super) fn position_repair(order: &OrderAny) -> Result<Option<&OrderFilled>, String> {
    if !is_reconciliation_order(order) {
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
    pub(super) fn repair_id(
        &self,
        book: &TwapBook,
        cache: &Cache,
        p: &Position,
    ) -> Option<ClientOrderId> {
        if p.id == self.pid
            || p.strategy_id.as_str() != crate::manual_desk::MANUAL_DESK_STRATEGY_ID
            || p.signed_decimal_qty() != self.adjustment
            || p.events.iter().map(signed_fill).sum::<Decimal>() != self.adjustment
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
                || order.account_id() != Some(p.account_id)
                || order.instrument_id() != p.instrument_id
                || order.strategy_id() != p.strategy_id
                || order.order_side() != e.order_side
                || !book.certified_event(p, e, &order, true)
            {
                return None;
            }
        }
        Some(p.events.last()?.client_order_id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct FillKey {
    pub(super) oid: u64,
    pub(super) time: u64,
    pub(super) tid: u64,
    pub(super) side: OrderSide,
    pub(super) qty: Decimal,
}

impl FillKey {
    pub(super) fn native(e: &OrderFilled, tid: u64) -> Option<Self> {
        let oid = e.venue_order_id.as_str().parse().ok()?;
        (oid != 0 && tid != 0).then_some(Self {
            oid,
            tid,
            time: e.ts_event.as_millis(),
            side: e.order_side,
            qty: e.last_qty.as_decimal(),
        })
    }

    pub(super) fn child(row: &VenueTwap, index: usize) -> Self {
        let child = &row.slices[index];
        Self {
            oid: child.oid,
            time: child.time,
            tid: child.tid,
            side: child.side,
            qty: child.qty,
        }
    }

    pub(super) fn signed(self) -> Decimal {
        if self.side == OrderSide::Buy {
            self.qty
        } else {
            -self.qty
        }
    }
}

// tid alone is shared by split fills. The start is part of the identity,
// while direction, size, price and an explicit parent must agree.
type ExecutionId = (u64, u64, u64, Decimal);

impl FillKey {
    pub(super) fn identity(self, start: Decimal) -> ExecutionId {
        (self.oid, self.time, self.tid, start)
    }
}

// The post-snapshot window must be a subset of known local executions,
// and contain every new execution needed to reproduce the account image.
struct ExpectedExecution {
    price: Decimal,
    parent: Option<u64>,
    fresh: bool,
    cached: bool,
}

#[derive(Default)]
pub(super) struct RepairEvidence {
    expected: HashMap<(FillKey, Decimal), ExpectedExecution>,
    pub(super) baseline: Decimal,
    pub(super) before: Decimal,
    pub(super) actual: Decimal,
    pub(super) entry: Option<(Decimal, Decimal)>,
}

impl RepairEvidence {
    pub(super) fn child(
        &mut self,
        key: FillKey,
        start: Decimal,
        price: Decimal,
        id: u64,
        fresh: bool,
    ) -> Option<()> {
        self.expected
            .insert(
                (key, start),
                ExpectedExecution {
                    price,
                    parent: Some(id),
                    fresh,
                    cached: false,
                },
            )
            .is_none()
            .then_some(())
    }

    pub(super) fn cached(
        &mut self,
        identity: (FillKey, Decimal),
        price: Decimal,
        hint: Option<u64>,
        reconciliation: bool,
        prior: bool,
    ) -> Option<()> {
        if let Some(child) = self.expected.get_mut(&identity) {
            if !reconciliation
                || child.cached
                || child.price != price
                || hint.is_some_and(|id| Some(id) != child.parent)
            {
                return None;
            }
            child.cached = true;
        } else if !reconciliation && hint.is_none() {
            self.expected.insert(
                identity,
                ExpectedExecution {
                    price,
                    parent: None,
                    fresh: !prior,
                    cached: true,
                },
            );
        }
        Some(())
    }

    pub(super) fn matches(&self, window: &ColdWindow, signed: Decimal) -> bool {
        let mut timeline = BTreeMap::<u64, HashMap<Decimal, FillKey>>::new();
        for (id, row) in &window.rows {
            let start = id.3;
            let Some(expected) = self.expected.get(&(row.key, start)) else {
                return false;
            };
            if row.count != 1
                || expected.price != row.price
                || row.parent.is_some_and(|p| expected.parent != Some(p))
            {
                return false;
            }
            if expected.fresh
                && timeline
                    .entry(row.key.time)
                    .or_default()
                    .insert(start, row.key)
                    .is_some()
            {
                return false;
            }
        }
        let mut missing = Decimal::ZERO;
        let mut notional = Decimal::ZERO;
        let mut volume = Decimal::ZERO;
        for (&(key, start), row) in &self.expected {
            if !row.fresh {
                continue;
            }
            if !window.rows.contains_key(&key.identity(start)) {
                return false;
            }
            if !row.cached {
                missing += key.signed();
                let Some(value) = key
                    .qty
                    .checked_mul(row.price)
                    .and_then(|v| notional.checked_add(v))
                else {
                    return false;
                };
                notional = value;
                volume += key.qty;
            }
        }
        if missing != signed || signed.is_zero() || self.before + signed != self.actual {
            return false;
        }
        // Same-millisecond rows can arrive in either order. Follow only a
        // unique path, with cached changes preceding the unprojected suffix.
        let mut net = self.baseline;
        let mut repairing = false;
        for mut group in timeline.into_values() {
            while !group.is_empty() {
                let Some(key) = group.remove(&net) else {
                    return false;
                };
                if !self.expected[&(key, net)].cached {
                    if !repairing && net != self.before {
                        return false;
                    }
                    repairing = true;
                } else if repairing {
                    return false;
                }
                net += key.signed();
            }
        }
        net == self.actual
            && self.entry.is_none_or(|(avg, tick)| {
                volume == signed.abs()
                    && notional
                        .checked_div(volume)
                        .is_some_and(|vwap| (avg - vwap).abs() <= tick)
            })
    }
}

struct ColdExecution {
    key: FillKey,
    price: Decimal,
    parent: Option<u64>,
    count: usize,
}

// Immutable after the cold read. Never synthesize orders or position owners.
pub(super) struct ColdWindow {
    pub(super) native: Vec<velo_venues::hyperliquid::WsTwapSliceFillData>,
    from: u64,
    through: Option<u64>,
    rows: HashMap<ExecutionId, ColdExecution>,
    max_fill_ms: Option<u64>,
}

impl ColdWindow {
    pub(super) fn new(from: u64, through: impl Into<Option<u64>>) -> Self {
        Self {
            native: Vec::new(),
            from,
            through: through.into(),
            max_fill_ms: None,
            rows: HashMap::new(),
        }
    }

    pub(super) fn gap(&self, coin: &str, reason: impl std::fmt::Display) -> String {
        format!(
            "{reason} (verify {coin} executions [{}, {}] ms)",
            self.from,
            self.through
                .map_or_else(|| "latest".to_owned(), |ms| ms.to_string())
        )
    }

    pub(super) fn insert(
        &mut self,
        coin: &str,
        key: FillKey,
        start: Decimal,
        price: Decimal,
        parent: Option<u64>,
    ) -> Result<(), String> {
        let row = self
            .rows
            .entry(key.identity(start))
            .or_insert(ColdExecution {
                key,
                price,
                parent,
                count: 0,
            });
        if (row.key, row.price, row.parent) != (key, price, parent) {
            return Err(self.gap(
                coin,
                format!(
                    "Conflicting historical execution at {}, oid {}, tid {}",
                    key.time, key.oid, key.tid
                ),
            ));
        }
        row.count += 1;
        self.max_fill_ms = Some(self.max_fill_ms.map_or(key.time, |ms| ms.max(key.time)));
        Ok(())
    }

    pub(super) fn max_fill_ms(&self) -> Option<u64> {
        self.max_fill_ms
    }

    // A row present on both endpoints is one execution. Preserve duplicate
    // counts from the ordinary endpoint and reject ambiguous slice repeats.
    pub(super) fn insert_merged(
        &mut self,
        coin: &str,
        key: FillKey,
        start: Decimal,
        price: Decimal,
        parent: Option<u64>,
    ) -> Result<(), String> {
        if let Some(row) = self.rows.get_mut(&key.identity(start)) {
            if row.key != key
                || row.price != price
                || matches!((row.parent,parent),(Some(a),Some(b)) if a != b)
            {
                return Err(self.gap(coin, "Conflicting post-snapshot execution"));
            }
            row.parent = row.parent.or(parent);
            return Ok(());
        }
        self.insert(coin, key, start, price, parent)
    }

    // check_parents verifies the parent for each FillKey. Before committing a
    // cold window also prove the exact starting position of each tagged split.
    pub(super) fn check_splits(&self, coin: &str, children: &SliceLedger) -> Result<(), String> {
        let mut counts = HashMap::<_, usize>::new();
        for &(key, start) in &children.executions {
            *counts.entry(key.identity(start)).or_default() += 1;
        }
        for (id, row) in &self.rows {
            if let Some(parent) = row.parent
                && counts.get(id).copied().unwrap_or_default() < row.count
            {
                return Err(self.gap(
                    coin,
                    format!(
                        "Missing TWAP split for parent {parent} at {}, oid {}, tid {}, start {}",
                        row.key.time, row.key.oid, row.key.tid, id.3
                    ),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn check_execution(
        &self,
        coin: &str,
        key: FillKey,
        start: Decimal,
        price: Decimal,
    ) -> Result<(), String> {
        if let Some(row) = self.rows.get(&key.identity(start))
            && (row.key != key || row.price != price)
        {
            return Err(self.gap(
                coin,
                format!(
                    "Conflicting execution at {}, oid {}, tid {}",
                    key.time, key.oid, key.tid
                ),
            ));
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct OrdinaryFills {
    pub(super) cold: Option<Rc<ColdWindow>>,
    pub(super) cold_net: Decimal,
    pub(super) totals: HashMap<ClientOrderId, Decimal>,
    // Multiset, since split fills may have the same five fields.
    pub(super) trades: HashMap<FillKey, usize>,
    pub(super) executions: Vec<(FillKey, Decimal)>,
    pub(super) overlap: Decimal,
    // When archived_through is set, archived_net is the signed endpoint
    // at that cut. PositionBasis::net also includes the replayable suffix.
    pub(super) archived_through: Option<u64>,
    pub(super) archived_net: Decimal,
    // Set only by a send that independently verified its opening against
    // the entire archived path. A timestamp by itself is not a proof.
    pub(super) verified_opening: Option<(u64, Decimal)>,
    // Keep the exact executions present at that opening at the front of
    // the existing vector. Only this suffix arrived later. Never duplicate
    // the account's history per submission or per parent.
    pub(super) after_opening: usize,
    pub(super) unresolved_projection: bool,
    // Transient, emergency verification only. This local full close is
    // checked against its actual order and the independent final account.
    pub(super) closing_ioc: Option<FillKey>,
    pub(super) resting: HashSet<ClientOrderId>,
    pub(super) external: HashSet<ClientOrderId>,
    pub(super) unidentified: HashSet<u64>,
    pub(super) parent_hints: Vec<(FillKey, u64)>,
}

impl OrdinaryFills {
    // Cold evidence can supply missing identities for projected quantities.
    // Only orders absent from the cache contribute additional net exposure.
    pub(super) fn merge_cold(
        &mut self,
        coin: &str,
        cold: &Rc<ColdWindow>,
        mut unmatched: HashMap<(u64, OrderSide), Decimal>,
    ) -> Result<(), String> {
        let mut seen = HashMap::<_, usize>::new();
        for &(key, start) in &self.executions {
            let id = key.identity(start);
            if let Some(row) = cold.rows.get(&id) {
                if row.key != key {
                    return Err(cold.gap(
                        coin,
                        format!(
                            "Conflicting cached execution at {}, oid {}, tid {}",
                            key.time, key.oid, key.tid
                        ),
                    ));
                }
                *seen.entry(id).or_default() += 1;
            }
        }
        let mut hints = HashMap::<_, usize>::new();
        for &hint in &self.parent_hints {
            *hints.entry(hint).or_default() += 1;
        }
        for (&id, row) in &cold.rows {
            let key = row.key;
            if let Some(parent) = row.parent {
                // Retain the hint even if the cache already supplied the trade.
                let hint = (key, parent);
                let cached = hints.entry(hint).or_default();
                self.parent_hints
                    .extend(std::iter::repeat_n(hint, row.count.saturating_sub(*cached)));
                *cached = cached.saturating_sub(row.count);
            }
            let extra = row
                .count
                .saturating_sub(seen.get(&id).copied().unwrap_or_default());
            if extra > 0 {
                let copies = Decimal::from(extra as u64);
                if let Some(remaining) = unmatched.get_mut(&(key.oid, key.side)) {
                    let qty = key.qty * copies;
                    if qty > *remaining {
                        return Err(cold.gap(
                            coin,
                            format!(
                                "Historical fills exceed cached quantity for oid {} at {}, tid {}",
                                key.oid, key.time, key.tid
                            ),
                        ));
                    }
                    *remaining -= qty;
                } else {
                    self.cold_net += key.signed() * copies;
                }
                self.executions
                    .extend(std::iter::repeat_n((key, id.3), extra));
                *self.trades.entry(key).or_default() += extra;
            }
        }
        self.cold = Some(Rc::clone(cold));
        Ok(())
    }

    pub(super) fn match_opening(&mut self, prior: &Self, coin: &str) -> Result<(), String> {
        let covered = prior.executions.len() - prior.after_opening;
        let mut counts = HashMap::<_, (usize, usize)>::new();
        for (index, &entry) in prior.executions.iter().enumerate() {
            let (opening, total) = counts.entry(entry).or_default();
            *total += 1;
            *opening += usize::from(index < covered);
        }
        let mut matched = 0;
        for i in 0..self.executions.len() {
            if let Some((opening, total)) = counts.get_mut(&self.executions[i]) {
                *total = total.saturating_sub(1);
                if *opening > 0 {
                    *opening -= 1;
                    self.executions.swap(i, matched);
                    matched += 1;
                }
            }
        }
        if counts.values().any(|&(_, n)| n > 0) {
            return Err(format!(
                "TWAP fill gap on {coin} before verified submission"
            ));
        }
        self.after_opening = self.executions.len() - matched;
        Ok(())
    }

    // A private execution can already be in the image while an independent
    // child with the same clock and opening has yet to be reported. Keep
    // the exact witness, never a guess based on size or millisecond alone.
    pub(super) fn tip(&self, net: Decimal) -> Option<(FillKey, Decimal)> {
        let last = self.executions.iter().map(|(key, _)| key.time).max()?;
        let mut tips = self.executions.iter().filter_map(|&(key, start)| {
            (key.time == last && start + key.signed() == net).then_some((key, start))
        });
        let tip = tips.next()?;
        tips.next().is_none().then_some(tip)
    }

    pub(super) fn match_slices(&mut self, slices: &HashMap<FillKey, usize>) {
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
    pub(super) fn late_prefix(&self, anchor: &LocalBoundary, plans: &[&PlanProgress]) -> Decimal {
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

    pub(super) fn ordinary_delta(&self, current: &OrdinaryFills) -> Result<Decimal, String> {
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
            + (current.cold_net - self.ordinary.cold_net)
            - (current.overlap - self.ordinary.overlap))
    }
}

// A same-millisecond cycle and an independent private fill sharing a
// child's opening both depend on the original start, not the clock of the
// later account snapshot. Keep one opening plus any cuts whose parents
// may still supply replacement details, never the submission history.
pub(super) struct FoldedCuts {
    pub(super) opening: Submission,
    pub(super) summaries: Vec<CoveredInterval>,
}

impl PositionBasis {
    pub(super) fn folded_anchor(&self) -> Option<LocalBoundary> {
        let folded = self.folded.as_ref()?;
        Some(LocalBoundary {
            submissions: vec![folded.opening],
            earlier: HashSet::new(),
            intervals: folded.summaries.clone(),
        })
    }
}
