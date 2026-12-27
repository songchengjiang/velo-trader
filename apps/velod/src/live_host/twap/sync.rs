use std::collections::BTreeSet;

use velo_venues::hyperliquid::StartupTwapEvidence;

use super::*;
use crate::nuke_manager::SubmittedClose;

// Arm before inspecting the latch. An event is a hint to recheck state,
// never proof in itself. Bound the entire wait, including any event-driven
// REST refresh, even if unrelated transitions keep arriving.
pub(super) async fn wait_for_cancel_history<F>(
    activity: &tokio::sync::Notify,
    history: &mut Vec<VenueTwap>,
    mut confirmed: impl FnMut(&mut Vec<VenueTwap>) -> Result<bool, CommandError>,
    mut refresh: impl FnMut() -> F,
) -> Result<(), CommandError>
where
    F: Future<Output = Result<Vec<VenueTwap>, CommandError>>,
{
    tokio::time::timeout(crate::live_host::VENUE_QUERY_TIMEOUT, async {
        loop {
            let changed = activity.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if confirmed(history)? {
                return Ok(());
            }
            changed.await;
            if confirmed(history)? {
                return Ok(());
            }
            *history = refresh().await?;
        }
    })
    .await
    .map_err(|_| invalid("TWAP cancellation terminal not confirmed"))?
}

// History may report a whole second even for a millisecond-precision start.
fn updated_upper_ms(updated: u64) -> u64 {
    if updated.is_multiple_of(1000) {
        updated.saturating_add(999)
    } else {
        updated
    }
}

impl TwapBook {
    pub(super) fn retire_verified_local(
        &mut self,
        coin: &str,
        risk: &velo_engine_core::risk_guard::VeloRiskGuard,
    ) {
        // The emergency latch is still held. Release only local plans
        // whose every new unit was attributed on this exact position.
        let retired: Vec<_> = self
            .live
            .iter()
            .filter_map(|(&parent, hold)| {
                let p = self.progress.get(&parent)?;
                (hold.source == HoldSource::Local
                    && p.highest.coin == coin
                    && !p.highest.is_active()
                    && hold.matches_snapshot(&p.highest)
                    && p.complete_children()
                    && p.covered == p.highest.executed_quantity)
                    .then_some(parent)
            })
            .collect();
        for parent in retired {
            let hold = self.live.remove(&parent).expect("verified local plan");
            self.awaiting_terminal.remove(&parent);
            self.terminal.insert(parent);
            if hold.order.reduce_only
                && let Some(proof) = self
                    .position_basis
                    .get_mut(coin)
                    .and_then(|b| b.owner.as_mut())
            {
                proof.retired.insert(parent);
            }
            risk.release(&hold.order.client_order_id);
        }
    }

    pub(in crate::live_host) fn retain_repair_generation(
        &mut self,
        connection: velo_venues::OrderGateState,
    ) {
        self.pending_repairs
            .retain(|_, a| connection.ready && a.generation == connection.generation);
    }

    // Rebuilding the ordinary ledger must preserve the exact native overlap
    // across the adapter FIFO cutoff, including an archived prefix.
    fn committed_boundary(
        &self,
        cache: &Cache,
        coin: &str,
        order: &OrderAny,
        fill: &OrderFilled,
    ) -> Option<(u64, Option<u64>, Decimal)> {
        let pid = fill.position_id?;
        let p = cache.position(&pid)?;
        let proof = self
            .certified_position_fills
            .get(&fill.instrument_id)?
            .get(&(pid, fill.client_order_id, fill.trade_id))?;
        let CertifiedFillKind::Slice {
            twap_id,
            key,
            start_position,
        } = proof.kind
        else {
            return None;
        };
        if !self.certified_event(&p, fill, order, false) {
            return None;
        }
        let hint = self
            .position_basis
            .get(coin)?
            .ordinary
            .parent_hints
            .contains(&(key, twap_id))
            .then_some(twap_id);
        Some((key.tid, hint, start_position))
    }

    pub(super) fn close_evidence_current(&self, coin: &str) -> bool {
        self.invalid_window.is_none()
            && self.conflicts.is_empty()
            && self.pending.is_none()
            && self.recovery_cancels.is_empty()
            && !self.has_unclaimed_active()
            && self
                .progress
                .values()
                .filter(|p| p.highest.coin == coin)
                .all(|p| !p.needs_verification() && p.complete_children())
    }
}

#[derive(Default)]
pub(super) struct LocalSlices(HashMap<(FillKey, Decimal), (u64, usize)>);

impl LocalSlices {
    pub(super) fn for_market(book: &TwapBook, snapshot: &TwapSnapshot, coin: &str) -> Option<Self> {
        let mut claims = Self::default();
        let mut owners = SliceClaims::default();
        for (&id, p) in &book.progress {
            if p.highest.coin != coin {
                continue;
            }
            if !p.complete_children()
                || (p.needs_verification() && !snapshot.settled.contains_key(coin))
            {
                return None;
            }
            for (key, start) in child_claims(&p.highest).chain(p.archived_claims.iter().copied()) {
                owners.add(id, coin, key, start);
                if snapshot.local_parent(book, id) {
                    claims.0.entry((key, start)).or_insert((id, 0)).1 += 1;
                }
            }
        }
        owners.disputed.is_empty().then_some(claims)
    }

    pub(super) fn take(&mut self, key: FillKey, start: Decimal, hint: Option<u64>) -> Option<u64> {
        let (parent, remaining) = self.0.get_mut(&(key, start))?;
        if hint.is_some_and(|h| h != *parent) {
            return None;
        }
        *remaining = remaining.checked_sub(1)?;
        Some(*parent)
    }
}

impl TwapSnapshot {
    fn local_parent(&self, book: &TwapBook, id: u64) -> bool {
        book.local_ids.contains(&id)
            || self.binding.is_some_and(|(_, parent)| {
                parent == id && book.recovery_binding(&self.history) == self.binding
            })
    }
}

// Check the same identity before consuming a slice and again on close.
pub(super) fn matches_position_order(p: &Position, e: &OrderFilled, order: &OrderAny) -> bool {
    order.client_order_id() == e.client_order_id
        && order.account_id() == Some(e.account_id)
        && order.instrument_id() == e.instrument_id
        && order.strategy_id() == e.strategy_id
        && order.order_side() == e.order_side
        && e.account_id == p.account_id
        && e.instrument_id == p.instrument_id
        && e.strategy_id == p.strategy_id
        && e.position_id.is_none_or(|pid| pid == p.id)
}

impl LiveNodeContext {
    pub(in crate::live_host) fn verified_close_position_owner(
        &self,
        cache: &Cache,
        p: &Position,
    ) -> bool {
        velo_engine_core::risk_guard::verified_position_owner(cache, p)
            || self.verified_twap_position(cache, p)
    }

    pub(super) fn verified_twap_position(&self, cache: &Cache, p: &Position) -> bool {
        if p.strategy_id.as_str() != crate::manual_desk::MANUAL_DESK_STRATEGY_ID
            || p.account_id != self.account_id
            || p.events.first().map(|e| e.client_order_id) != Some(p.opening_order_id)
            || p.events.iter().map(signed_fill).sum::<Decimal>() != p.signed_decimal_qty()
        {
            return false;
        }
        let book = self.execution.twaps.borrow();
        if !cache
            .instrument(&p.instrument_id)
            .is_some_and(|i| book.close_evidence_current(i.raw_symbol().as_str()))
        {
            return false;
        }
        let mut has_native = false;
        let mut seen = HashSet::new();
        for e in &p.events {
            let Some(order) = cache.order(&e.client_order_id) else {
                return false;
            };
            if !seen.insert((e.client_order_id, e.trade_id))
                || !matches_position_order(p, e, &order)
            {
                return false;
            }
            if order.init_event().reconciliation {
                if !book.certified_event(p, e, &order, false) {
                    return false;
                }
                has_native = true;
            }
        }
        has_native
    }

    fn stage_position_slices(&self, snapshot: &mut TwapSnapshot) {
        let book = self.execution.twaps.borrow();
        if snapshot.raced || book.invalid_window.is_some() || !book.conflicts.is_empty() {
            return;
        }
        let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        else {
            return;
        };
        let cache = self.node.cache.borrow();
        let desk = StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID);
        for (coin, market) in &snapshot.certified {
            let id = market.instrument;
            let positions = cache.positions_open_refs(
                None,
                Some(&id),
                Some(&desk),
                Some(&self.account_id),
                None,
            );
            if positions.is_empty() {
                continue;
            }
            let Some(mut claims) = LocalSlices::for_market(&book, snapshot, coin) else {
                continue;
            };
            // Reserve previously committed copies first, even after the venue's
            // bounded trade-ID registry has forgotten their native identities.
            let existing = book.certified_position_fills.get(&id);
            for proof in existing.into_iter().flat_map(|m| m.values()) {
                if let CertifiedFillKind::Slice {
                    twap_id,
                    key,
                    start_position,
                } = proof.kind
                {
                    claims.take(key, start_position, Some(twap_id));
                }
            }
            for p in positions {
                for e in &p.events {
                    let identity = (p.id, e.client_order_id, e.trade_id);
                    if existing.is_some_and(|m| m.contains_key(&identity)) {
                        continue;
                    }
                    let Some(order) = cache.order(&e.client_order_id) else {
                        continue;
                    };
                    if !order.init_event().reconciliation
                        || !position_repair(&order).is_ok_and(|r| r.is_none())
                        || !matches_position_order(&p, e, &order)
                        || order.venue_order_id() != Some(e.venue_order_id)
                    {
                        continue;
                    }
                    let Some((tid, parent, start_position)) = handle.native_fill_boundary(e) else {
                        continue;
                    };
                    let Some(key) = FillKey::native(e, tid) else {
                        continue;
                    };
                    let Some(twap_id) = claims.take(key, start_position, parent) else {
                        continue;
                    };
                    let kind = CertifiedFillKind::Slice {
                        twap_id,
                        key,
                        start_position,
                    };
                    snapshot
                        .certified_fills
                        .entry(id)
                        .or_default()
                        .push((identity, CertifiedTwapFill::new(&p, e, kind)));
                }
            }
        }
    }
}

// Capture only markets where this read could account for a new repair.
// A previous failed attempt must never turn into a fresh repair on retry.
#[derive(Default)]
pub(in crate::live_host) struct BeforeRepairs {
    positions: HashMap<InstrumentId, BeforePosition>,
    events: HashSet<PositionFillId>,
    orders: HashSet<ClientOrderId>,
}

pub(super) struct PendingRepairAnchor {
    identity: PositionFillId,
    before: BeforePosition,
    generation: u64,
    event_count: usize,
}

#[derive(Clone, Copy)]
struct BeforePosition {
    net: Decimal,
    exchange_ms: Option<u64>,
}

impl BeforePosition {
    // A new plan can bound a flat opening, but cannot bound the lifetime
    // of a position which could already have been replaced in the gap.
    fn repair_start(&self, prior: Decimal, fresh_ms: u64) -> Option<u64> {
        let from = match self.exchange_ms {
            Some(t) => t.min(fresh_ms),
            None if self.net.is_zero() && prior.is_zero() => fresh_ms,
            None => return None,
        };
        (from != 0).then_some(from)
    }
}

pub(super) struct RepairCandidate {
    pub(super) identity: PositionFillId,
    pub(super) proof: CertifiedTwapFill,
    pub(super) from: u64,
    pub(super) evidence: RepairEvidence,
}

impl TwapSnapshot {
    pub(super) fn stage_repair_history(
        &mut self,
        candidates: HashMap<String, (InstrumentId, RepairCandidate)>,
        history: Result<HashMap<String, Rc<ColdWindow>>, CommandError>,
    ) {
        // Optional authority only. Do not let timeout, retention gap or
        // malformed history discard a verified account or release an exit.
        let Ok(windows) = history else { return };
        for (coin, (id, candidate)) in candidates {
            if windows
                .get(&coin)
                .is_some_and(|w| candidate.evidence.matches(w, candidate.proof.signed_qty))
            {
                self.certified_fills
                    .entry(id)
                    .or_default()
                    .push((candidate.identity, candidate.proof));
            }
        }
    }
}

impl LiveNodeContext {
    pub(in crate::live_host) fn before_twap_repairs(
        &self,
        snapshot: &TwapSnapshot,
    ) -> BeforeRepairs {
        let mut book = self.execution.twaps.borrow_mut();
        let cache = self.node.cache.borrow();
        let mut before = BeforeRepairs::default();
        let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        else {
            return before;
        };
        let connection = handle.gates.connection.state();
        book.retain_repair_generation(connection);
        for plan in book.progress.values() {
            let row = &plan.highest;
            if plan.delta().is_zero() || !snapshot.local_parent(&book, row.twap_id) {
                continue;
            }
            let Ok(inst) = self.resolve_instrument(&row.coin) else {
                continue;
            };
            let id = inst.id();
            if before.positions.contains_key(&id) {
                continue;
            }
            let watermark = book
                .clearinghouse_times_ns
                .get(&id)
                .map(|ns| ns / 1_000_000)
                .filter(|&ms| ms != 0);
            let mut exchange_ms = watermark;
            let mut anchored = true;
            let mut net = Decimal::ZERO;
            for p in cache.positions_open_refs(None, Some(&id), None, Some(&self.account_id), None)
            {
                net += p.signed_decimal_qty();
                // Synthetic repair/projection events can carry the host clock.
                // Only native identities establish an exchange timestamp. A
                // later fill alone cannot anchor an unobserved opening.
                let mut native_opening = false;
                for e in &p.events {
                    before.events.insert((p.id, e.client_order_id, e.trade_id));
                    if handle
                        .native_fill_boundary(e)
                        .is_some_and(|(tid, _, _)| tid != 0)
                    {
                        let ms = e.ts_event.as_millis();
                        native_opening |= e.client_order_id == p.opening_order_id;
                        exchange_ms = Some(exchange_ms.map_or(ms, |t| t.min(ms)));
                    }
                }
                anchored &= watermark.is_some() || native_opening;
            }
            let position = if let Some(anchor) = book.pending_repairs.get(&id) {
                let positions =
                    cache.positions_open_refs(None, Some(&id), None, Some(&self.account_id), None);
                let [p] = positions.as_slice() else { continue };
                if p.events.len() != anchor.event_count
                    || p.events
                        .iter()
                        .filter(|e| (p.id, e.client_order_id, e.trade_id) == anchor.identity)
                        .count()
                        != 1
                    || !before.events.remove(&anchor.identity)
                {
                    continue;
                }
                anchor.before
            } else if anchored {
                BeforePosition { net, exchange_ms }
            } else {
                continue;
            };
            before.positions.insert(id, position);
            before.orders.extend(
                cache
                    .orders_refs(None, Some(&id), None, Some(&self.account_id), None)
                    .iter()
                    .map(|o| o.client_order_id()),
            );
            if let Some(anchor) = book.pending_repairs.get(&id) {
                before.orders.remove(&anchor.identity.1);
            }
        }
        before
    }

    // A missing first slice across a disconnect can be delivered before
    // NETTING projects the venue position. Require the same post-snapshot
    // two-source proof as a repair, with the stricter flat-to-open shape.
    pub(in crate::live_host) async fn restore_twap_openings(
        &self,
        snapshot: &TwapSnapshot,
        before: &mut BeforeRepairs,
        mass: &ExecutionMassStatus,
        current: impl Fn() -> bool,
    ) -> Result<(), String> {
        let mut markets = HashMap::new();
        let mut candidates = HashMap::new();
        {
            let book = self.execution.twaps.borrow();
            if snapshot.raced
                || !book.conflicts.is_empty()
                || book.invalid_window.is_some()
                || book.published_generation
                    == crate::nuke_manager::AccountGeneration::capture(self)
            {
                return Ok(());
            }
            let cache = self.node.cache.borrow();
            for (id, positions) in mass.position_reports() {
                let [position] = positions.as_slice() else {
                    continue;
                };
                let Some(start) = before.positions.get(&id) else {
                    continue;
                };
                let Some(inst) = cache.instrument(&id) else {
                    continue;
                };
                let coin = inst.raw_symbol();
                let Some(prior) = book.position_basis.get(coin.as_str()) else {
                    continue;
                };
                if !start.net.is_zero()
                    || !prior.net.is_zero()
                    || prior.local.is_none()
                    || !cache
                        .positions_open_refs(None, Some(&id), None, Some(&self.account_id), None)
                        .is_empty()
                    || !cache
                        .orders_refs(None, Some(&id), None, Some(&self.account_id), None)
                        .is_empty()
                    || book.pending_repairs.contains_key(&id)
                {
                    continue;
                }
                let mut fresh = book
                    .progress
                    .values()
                    .filter(|p| p.highest.coin == coin.as_str() && p.needs_verification());
                let Some(plan) = fresh.next() else { continue };
                let row = &plan.highest;
                if fresh.next().is_some()
                    || !book.local_ids.contains(&row.twap_id)
                    || !plan.complete_children()
                    || plan.verified_children != 0
                    || row.reduce_only
                    || plan.delta() != position.signed_decimal_qty
                    || plan.delta().is_zero()
                {
                    continue;
                }
                let mut evidence = RepairEvidence::default();
                evidence.actual = position.signed_decimal_qty;
                evidence.entry = position
                    .avg_px_open
                    .map(|p| (p, inst.price_increment().as_decimal()));
                let mut earliest = row.started_at_ms;
                let unique = child_claims(row).enumerate().all(|(i, (key, start))| {
                    earliest = earliest.min(key.time);
                    evidence
                        .child(key, start, row.slices[i].price, row.twap_id, true)
                        .is_some()
                });
                if unique && let Some(from) = start.repair_start(prior.net, earliest) {
                    markets.insert(coin.to_string(), (inst.clone(), from));
                    candidates.insert(coin.to_string(), (id, evidence, row.slices.len()));
                }
            }
        }
        if markets.is_empty() {
            return Ok(());
        }
        let windows = Box::pin(self.post_snapshot_windows(markets)).await;
        if !current() || !self.twap_snapshot_current(snapshot) {
            return Err("Execution changed during TWAP opening verification".into());
        }
        let handle = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
            .ok_or("Missing execution client")?;
        for (coin, (id, evidence, count)) in candidates {
            // A second read must never overwrite a disputed first window.
            before.positions.remove(&id);
            if let Some(window) = windows.as_ref().ok().and_then(|w| w.get(&coin))
                && window.native.len() == count
                && evidence.matches(window, evidence.actual)
            {
                let openings = handle
                    .http_client
                    .twap_opening_reports(mass, &window.native)
                    .map_err(|e| e.to_string())?;
                handle
                    .http_client
                    .deliver_twap_openings(openings)
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }

    // Called synchronously around apply_current_snapshot, before any
    // fallible verification or await. An anchor only allows replay of the
    // original candidate. All ownership evidence must be rebuilt each time.
    pub(in crate::live_host) fn remember_twap_repairs(
        &self,
        before: &BeforeRepairs,
        generation: u64,
    ) {
        let cache = self.node.cache.borrow();
        let mut book = self.execution.twaps.borrow_mut();
        for (&id, &position) in &before.positions {
            let positions =
                cache.positions_open_refs(None, Some(&id), None, Some(&self.account_id), None);
            let [p] = positions.as_slice() else { continue };
            let mut new = p.events.iter().filter(|e| {
                !before
                    .events
                    .contains(&(p.id, e.client_order_id, e.trade_id))
            });
            let Some(e) = new.next() else { continue };
            if new.next().is_some()
                || before.orders.contains(&e.client_order_id)
                || position.net + signed_fill(e) != p.signed_decimal_qty()
                || !cache
                    .order(&e.client_order_id)
                    .is_some_and(|o| position_repair(&o).ok().flatten() == Some(e))
            {
                continue;
            }
            book.pending_repairs
                .entry(id)
                .or_insert(PendingRepairAnchor {
                    identity: (p.id, e.client_order_id, e.trade_id),
                    before: position,
                    generation,
                    event_count: p.events.len(),
                });
        }
    }

    fn repair_candidate(
        &self,
        snapshot: &TwapSnapshot,
        before: &BeforeRepairs,
        inst: &InstrumentAny,
        avg_px: Option<Decimal>,
    ) -> Option<RepairCandidate> {
        let cache = self.node.cache.borrow();
        let book = self.execution.twaps.borrow();
        let id = inst.id();
        let coin = inst.raw_symbol();
        let coin = coin.as_str();
        let position = before.positions.get(&id)?;
        let local_before = position.net;
        let prior = book.position_basis.get(coin)?;
        let settled = snapshot.settled.get(coin)?;
        let actual = settled.net;
        let desk = StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID);
        let positions =
            cache.positions_open_refs(None, Some(&id), Some(&desk), Some(&self.account_id), None);
        let [p] = positions.as_slice() else {
            return None;
        };
        let mut new = p.events.iter().filter(|e| {
            !before
                .events
                .contains(&(p.id, e.client_order_id, e.trade_id))
        });
        let e = new.next()?;
        if new.next().is_some()
            || before.orders.contains(&e.client_order_id)
            || position_repair(&*cache.order(&e.client_order_id)?)
                .ok()
                .flatten()
                != Some(e)
            || local_before + signed_fill(e) != actual
        {
            return None;
        }

        if prior.local.is_none() && prior.folded.is_none() {
            return None;
        }
        let mut fresh_ms = u64::MAX;
        let mut evidence = RepairEvidence::default();
        let mut parents = BTreeSet::new();
        let mut delta = Decimal::ZERO;
        for (&parent, plan) in &book.progress {
            let row = &plan.highest;
            if row.coin != coin {
                continue;
            }
            if !plan.complete_children() {
                return None;
            }
            if !snapshot.local_parent(&book, parent) {
                if !plan.delta().is_zero() {
                    return None;
                }
                continue;
            }
            let mut change = Decimal::ZERO;
            for (i, (key, start)) in child_claims(row).enumerate() {
                let fresh = i >= plan.verified_children;
                if fresh {
                    fresh_ms = fresh_ms.min(key.time).min(row.started_at_ms);
                    parents.insert(parent);
                    change += key.signed();
                }
                evidence.child(key, start, row.slices[i].price, parent, fresh)?;
            }
            if change != plan.delta() {
                return None;
            }
            delta += change;
        }
        if delta.is_zero() {
            return None;
        }
        let handle = self.venue.adapter.as_ref()?.execution_handle()?;
        let prior_fills: HashSet<_> = prior.ordinary.executions.iter().copied().collect();
        // collect_ordinary only emits exchange-bound fill identities. Include
        // new ordinary executions before filtering the cache by the window.
        for execution in &settled.ordinary.executions {
            if !prior_fills.contains(execution) {
                fresh_ms = fresh_ms.min(execution.0.time);
            }
        }
        let from = position.repair_start(prior.net, fresh_ms)?;
        for order in cache.orders_refs(None, Some(&id), None, Some(&self.account_id), None) {
            let ids = order.trade_ids();
            for event in order.events() {
                let OrderEventAny::Filled(f) = event else {
                    continue;
                };
                if f.ts_event.as_millis() < from || !ids.contains(&&f.trade_id) {
                    continue;
                }
                let Some((tid, hint, start)) = handle.native_fill_boundary(f) else {
                    continue;
                };
                let key = FillKey::native(f, tid)?;
                if order.venue_order_id() != Some(f.venue_order_id)
                    || f.account_id != self.account_id
                    || f.instrument_id != id
                    || f.order_side != order.order_side()
                {
                    return None;
                }
                // A no-CLOID FILL_REPORT can be recorded on the order while
                // NETTING refuses to open a position from its reduce-only flag.
                // Only the position event debits the amount still to repair.
                if order.init_event().reconciliation
                    && !f.position_id.is_some_and(|pid| {
                        before
                            .events
                            .contains(&(pid, f.client_order_id, f.trade_id))
                    })
                {
                    continue;
                }
                evidence.cached(
                    (key, start),
                    f.last_px.as_decimal(),
                    hint,
                    order.init_event().reconciliation,
                    prior_fills.contains(&(key, start)),
                )?;
            }
        }
        evidence.baseline = prior.net;
        evidence.before = local_before;
        evidence.actual = actual;
        if local_before.is_zero() && p.events.len() == 1 {
            evidence.entry = Some((avg_px?, inst.price_increment().as_decimal()));
        }
        let kind = CertifiedFillKind::Repair {
            twap_ids: parents.into_iter().collect(),
        };
        Some(RepairCandidate {
            identity: (p.id, e.client_order_id, e.trade_id),
            proof: CertifiedTwapFill::new(p, e, kind),
            from,
            evidence,
        })
    }

    pub(in crate::live_host) async fn stage_twap_repairs(
        &self,
        snapshot: &mut TwapSnapshot,
        mass: &ExecutionMassStatus,
        before: BeforeRepairs,
        current: impl Fn() -> bool,
    ) {
        if snapshot.raced || before.positions.is_empty() {
            return;
        }
        let mut markets = HashMap::new();
        let mut candidates = HashMap::new();
        let reports = mass.position_reports();
        for (coin, market) in &snapshot.certified {
            let id = market.instrument;
            if !before.positions.contains_key(&id) || !snapshot.settled.contains_key(coin) {
                continue;
            }
            let Ok(inst) = self.resolve_instrument(coin) else {
                continue;
            };
            let avg = reports.get(&id).and_then(|rows| match rows.as_slice() {
                [row] => row.avg_px_open,
                _ => None,
            });
            let Some(candidate) = self.repair_candidate(snapshot, &before, &inst, avg) else {
                continue;
            };
            markets.insert(coin.clone(), (inst, candidate.from));
            candidates.insert(coin.clone(), (id, candidate));
        }
        // Read through the exchange's latest fill *after* clearinghouseState.
        // A host-clock cap could conceal a wash following the last local slice.
        let history = Box::pin(self.post_snapshot_windows(markets)).await;
        if current() && self.twap_snapshot_current(snapshot) && snapshot.revision_current(self) {
            snapshot.stage_repair_history(candidates, history);
        }
    }
}

impl SubmittedClose {
    // The successful dispatch binds the order to this invocation. The
    // original opening CID distinguishes different uses of the same PID.
    pub(super) fn matches_execution(
        &self,
        basis: &PositionBasis,
        order: &OrderAny,
        fill: &OrderFilled,
    ) -> bool {
        let Some(owner) = &basis.owner else {
            return false;
        };
        let (position, exit) = if basis.net > Decimal::ZERO {
            (OrderSide::Buy, OrderSide::Sell)
        } else {
            (OrderSide::Sell, OrderSide::Buy)
        };
        self.position_id == owner.pid
            && self.opening_order_id == owner.opening
            && self.position_side == position
            && self.qty == basis.net.abs()
            && !basis.ordinary.totals.contains_key(&self.cid)
            && self.cid == order.client_order_id()
            && self.cid == fill.client_order_id
            && self.instrument_id == order.instrument_id()
            && self.instrument_id == fill.instrument_id
            && self.strategy_id == order.strategy_id()
            && self.strategy_id == fill.strategy_id
            && order.account_id() == Some(fill.account_id)
            && order.position_id() == Some(self.position_id)
            && fill.position_id == Some(self.position_id)
            && order.venue_order_id() == Some(fill.venue_order_id)
            && !order.init_event().reconciliation
            && !fill.reconciliation
            && order.is_reduce_only()
            && order.order_type() == OrderType::Market
            && fill.order_type == OrderType::Market
            && order.time_in_force() == TimeInForce::Ioc
            && order.order_side() == exit
            && fill.order_side == exit
            && order.status() == OrderStatus::Filled
            && order.quantity() == fill.last_qty
            && order.filled_qty() == fill.last_qty
            && fill.last_qty.as_decimal() == self.qty
    }
}

impl TwapBook {
    // A cumulative parent alone cannot establish the prefix to which
    // the exceptional closing execution would be appended.
    fn proven_reduction(&self, coin: &str, basis: &PositionBasis) -> bool {
        let Some(owner) = &basis.owner else {
            return false;
        };
        let mut adjustment = Decimal::ZERO;
        for id in &owner.retired {
            let Some(plan) = self.progress.get(id) else {
                return false;
            };
            let row = &plan.highest;
            if !self.local_ids.contains(id)
                || !self.terminal.contains(id)
                || row.coin != coin
                || !row.reduce_only
                || row.is_active()
                || plan.needs_verification()
                || row.slices.iter().map(|s| s.qty).sum::<Decimal>() != plan.covered
            {
                return false;
            }
            adjustment += if row.side == OrderSide::Buy {
                plan.covered
            } else {
                -plan.covered
            };
        }
        !adjustment.is_zero() && adjustment == owner.adjustment
    }
}

#[derive(Default)]
struct VerifiedNet {
    settled: HashMap<String, PositionBasis>,
    certified: HashMap<String, CertifiedCoin>,
}

// Dropping a future at the caller's deadline must also leave its inputs
// dirty. Never allow a concurrent, older success to refresh this cache.
tokio::task_local! {
    static MONITOR_EPOCH: u64;
}

pub(super) struct EvidenceRead<'a> {
    ctx: &'a LiveNodeContext,
    failures: u64,
    complete: bool,
}

impl<'a> EvidenceRead<'a> {
    pub(super) fn begin(ctx: &'a LiveNodeContext) -> Self {
        Self {
            ctx,
            failures: ctx.execution.twaps.borrow().failed_reads,
            complete: false,
        }
    }

    pub(super) fn finish(mut self) -> Result<(), VenueError> {
        if self.ctx.execution.twaps.borrow().failed_reads != self.failures {
            return Err(VenueError::InvalidSnapshot {
                venue: self.ctx.primary_venue,
                message: "TWAP read overlapped a failed observation".into(),
            });
        }
        self.complete = true;
        Ok(())
    }
}

impl Drop for EvidenceRead<'_> {
    fn drop(&mut self) {
        if !self.complete {
            // The monitor is explicitly superseded by the emergency read.
            // Its future is dropped before it can consume a stale response.
            if MONITOR_EPOCH
                .try_with(|epoch| *epoch != self.ctx.execution.nuke_state.nuke_epoch.get())
                .unwrap_or(false)
            {
                return;
            }
            let mut book = self.ctx.execution.twaps.borrow_mut();
            book.failed_reads += 1;
            book.observation += 1;
            book.slice_read = None;
            drop(book);
            self.ctx.block_twap_conflict();
        }
    }
}

// Index only this response. A split fill can share a trade ID, and
// ownership is scoped to the account and exact venue market. Match both
// the adapter's child identity and the ordinary ledger's FillKey.
#[derive(Default)]
struct MarketClaims {
    by_start: HashMap<(u64, u64, u64, Decimal), u64>,
    by_fill: HashMap<FillKey, u64>,
}

#[derive(Default)]
struct SliceClaims {
    markets: HashMap<String, MarketClaims>,
    disputed: BTreeSet<u64>,
}

impl SliceClaims {
    fn add(&mut self, id: u64, coin: &str, key: FillKey, start: Decimal) {
        let market = self.markets.entry(coin.to_owned()).or_default();
        let wire = (key.oid, key.time, key.tid, start);
        for other in [
            market.by_start.insert(wire, id),
            market.by_fill.insert(key, id),
        ]
        .into_iter()
        .flatten()
        {
            if other != id {
                self.disputed.extend([id, other]);
            }
        }
    }

    fn check_prior(&mut self, book: &TwapBook) {
        for (&id, progress) in &book.progress {
            let row = &progress.highest;
            let Some(market) = self.markets.get(&row.coin) else {
                continue;
            };
            // Consult the accumulated children, never just the previous
            // response. A missing or truncated read cannot revoke ownership.
            for (key, start) in child_claims(row).chain(progress.archived_claims.iter().copied()) {
                let wire = (key.oid, key.time, key.tid, start);
                for &other in [market.by_start.get(&wire), market.by_fill.get(&key)]
                    .into_iter()
                    .flatten()
                {
                    if other != id {
                        self.disputed.extend([id, other]);
                    }
                }
            }
        }
    }
}

impl LiveNodeContext {
    pub(super) fn request_twap_sync(&self) {
        let mut book = self.execution.twaps.borrow_mut();
        book.observation += 1;
        book.slice_read = None;
        self.execution.risk_gate.mark_reconcile_dirty();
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
            book.state_changed.notify_one();
            book.slice_read = None;
        }
    }

    pub(super) fn block_twap_conflict(&self) {
        // The emergency latch already prohibits opening. Do not perturb
        // account generation while an emergency read is in flight.
        if !self.is_nuke_in_progress() && !self.execution.risk_gate.reconcile_blocking() {
            // The evidence writer already advanced observation for each
            // disputed identity. Publish the resulting gate transition once.
            self.execution.risk_gate.mark_reconcile_dirty();
        }
    }

    pub(crate) fn guard_unclaimed_twaps(&self) {
        let book = self.execution.twaps.borrow();
        // A possibly evicted parent is deliberately absent from progress.
        // Check conflicts even after a row disappears or a hold exists.
        if !book.conflicts.is_empty() || book.has_unclaimed_active() {
            drop(book);
            self.block_twap_conflict();
        }
    }

    pub(super) fn record_window_conflict(&self, id: u64) {
        let mut book = self.execution.twaps.borrow_mut();
        book.record_contradiction(id);
        book.slice_read = None;
        drop(book);
        self.block_twap_conflict();
    }

    // A superseded row may refute an earlier parent, but cannot advance
    // progress, bind a submission or clear an existing identity conflict.
    pub(super) fn check_terminal_evidence(&self, row: &VenueTwap) -> bool {
        let conflict = self
            .execution
            .twaps
            .borrow()
            .progress
            .get(&row.twap_id)
            .is_some_and(|p| p.contradicts(row));
        if conflict {
            self.record_window_conflict(row.twap_id);
        }
        conflict
    }

    pub(crate) async fn read_native_history(
        &self,
        adapter: &HyperliquidAdapter,
    ) -> Result<Vec<VenueTwap>, VenueError> {
        let read = EvidenceRead::begin(self);
        // A plan may first appear with multiple events. Keep one summary
        // until the adapter identifies the winner, never a list of events.
        let mut new_plans = HashMap::<u64, ParentBounds>::new();
        let history = adapter
            .query_twap_history_with_conflicts(
                |row| {
                    if self.check_terminal_evidence(row) {
                        return;
                    }
                    let mut book = self.execution.twaps.borrow_mut();
                    if book.possibly_evicted(row.twap_id) {
                        // The winner will trigger the bounded replay guard.
                        return;
                    }
                    let bounds = match book.progress.get_mut(&row.twap_id) {
                        Some(plan) if same_plan(&plan.highest, row) => &mut plan.parents,
                        Some(_) => return,
                        None => new_plans.entry(row.twap_id).or_default(),
                    };
                    bounds.observe(row);
                },
                |rows, conflicts| {
                    // Valid sibling rows may add evidence, never settle a hold.
                    self.record_twap_evidence(rows);
                    for &id in conflicts {
                        self.record_window_conflict(id);
                    }
                },
            )
            .await;
        if !new_plans.is_empty() {
            // Invalid responses have already recorded their valid winners
            // above. On success only a winner may create a progress entry.
            if let Ok(rows) = &history {
                for row in rows {
                    if new_plans.contains_key(&row.twap_id) {
                        self.record_twap_evidence(std::slice::from_ref(row));
                    }
                }
            }
            let mut book = self.execution.twaps.borrow_mut();
            for (id, mut bounds) in new_plans {
                if let Some(plan) = book.progress.get_mut(&id) {
                    bounds.observe(&plan.highest);
                    plan.parents = bounds;
                }
            }
        }
        let history = history?;
        read.finish().inspect_err(|_| {
            // As with a malformed sibling, preserve the validated facts,
            // but do not let this read settle a hold or certify the account.
            self.record_twap_evidence(&history);
        })?;
        Ok(history)
    }

    pub(crate) fn twap_stream(&self) -> Option<TwapStream> {
        let handle = self.venue.adapter.as_ref()?.execution_handle()?;
        let connection = handle.gates.connection.state();
        connection.ready.then_some(TwapStream {
            connection: connection.generation,
            private: handle.gates.twap_revision(),
            mirror: handle.ws_client.twap_mirror_revision()?,
        })
    }

    pub(crate) fn settled_twaps(&self) -> bool {
        let book = self.execution.twaps.borrow();
        book.live.is_empty()
            && book.pending.is_none()
            && book.recovery_cancels.is_empty()
            && book.awaiting_terminal.is_empty()
            && book.invalid_window.is_none()
            && book.conflicts.is_empty()
            && book.evicted_through.is_none()
            && book.progress.iter().all(|(id, p)| {
                book.terminal.contains(id)
                    && !p.highest.is_active()
                    && !p.needs_verification()
                    && p.complete_children()
            })
    }

    // The caller must cross the mirror FIFO after obtaining this stamp.
    // It can eliminate discovery, never authorize a close or verify a write.
    pub(crate) fn quiet_twap_stream(&self) -> Option<TwapStream> {
        let stamp = self.twap_stream()?;
        let book = self.execution.twaps.borrow();
        (book.quiet_history == Some((stamp, book.observation)) && self.settled_twaps())
            .then_some(stamp)
    }

    fn note_twap_read(&self, stamp: Option<TwapStream>, history: &[VenueTwap]) {
        let mut book = self.execution.twaps.borrow_mut();
        book.quiet_history = stamp
            .filter(|s| {
                Some(*s) == self.twap_stream()
                    && history
                        .iter()
                        .all(|p| !p.is_active() && !p.slices_truncated)
            })
            .map(|s| (s, book.observation));
    }

    pub(crate) async fn read_twap_progress(
        &self,
        adapter: &HyperliquidAdapter,
        notify: bool,
    ) -> Result<Vec<VenueTwap>, VenueError> {
        let stamp = self.twap_stream();
        let parent = async {
            let rows = self.read_native_history(adapter).await?;
            self.record_twap_evidence(&rows);
            if notify {
                self.notify_query_progress(&rows);
            } else {
                self.guard_unclaimed_twaps();
            }
            Ok::<_, VenueError>(rows)
        };
        // Both requests start strictly after any write. Only a completely
        // settled book can overlap transport. Still consume the parent
        // first and process every raw child, including rejected siblings.
        let before = self.twap_observation();
        let history = if !notify && self.can_overlap_children() {
            let (rows, page) = tokio::join!(parent, adapter.read_twap_slice_page());
            let mut rows = rows?;
            self.consume_twap_page(adapter, &mut rows, Some(page))
                .await?;
            if self.twap_observation() != before || stamp != self.twap_stream() {
                self.refresh_twap_slices(adapter, &mut rows).await?;
            }
            rows
        } else {
            let mut rows = parent.await?;
            self.refresh_twap_slices(adapter, &mut rows).await?;
            rows
        };
        self.note_twap_read(stamp, &history);
        Ok(history)
    }

    fn check_rejected_archives<'a>(
        &self,
        staged: impl IntoIterator<Item = &'a VenueTwap>,
        conflicts: &mut BTreeSet<u64>,
    ) {
        // A malformed sibling cannot hide a complete, different archived
        // execution set. An incomplete set on a failed read proves nothing.
        let book = self.execution.twaps.borrow();
        for row in staged {
            let id = row.twap_id;
            let Some(p) = book.progress.get(&id) else {
                continue;
            };
            if !p.archived || row.slices.is_empty() || conflicts.contains(&id) {
                continue;
            }
            let total = row
                .slices
                .iter()
                .try_fold(Decimal::ZERO, |sum, child| sum.checked_add(child.qty));
            if total == Some(p.highest.quantity) && !p.matches_archive(row) {
                conflicts.insert(id);
            }
        }
    }

    fn record_slice_claims(&self, mut claims: SliceClaims) -> BTreeSet<u64> {
        claims.check_prior(&self.execution.twaps.borrow());
        for &id in &claims.disputed {
            self.record_window_conflict(id);
        }
        claims.disputed
    }

    pub(super) fn record_rejected_slices<'a>(
        &self,
        staged: impl IntoIterator<Item = &'a VenueTwap> + Clone,
        conflicts: BTreeSet<u64>,
    ) {
        let mut claims = SliceClaims {
            disputed: conflicts,
            ..Default::default()
        };
        self.check_rejected_archives(staged.clone(), &mut claims.disputed);
        for row in staged {
            if self
                .execution
                .twaps
                .borrow()
                .progress
                .contains_key(&row.twap_id)
            {
                for (key, start) in child_claims(row) {
                    claims.add(row.twap_id, &row.coin, key, start);
                }
            }
        }
        self.record_slice_claims(claims);
    }

    pub(crate) fn can_overlap_children(&self) -> bool {
        self.settled_twaps() && !self.execution.twaps.borrow().progress.is_empty()
    }

    // All callers record raw history before awaiting children. Missing
    // identities participate only in fill verification, never in binding,
    // release, conflict resolution or cancellation confirmation.
    pub(crate) async fn refresh_twap_slices(
        &self,
        adapter: &HyperliquidAdapter,
        history: &mut [VenueTwap],
    ) -> Result<SliceWindow, VenueError> {
        self.consume_twap_page(adapter, history, None).await
    }

    pub(crate) async fn consume_twap_page(
        &self,
        adapter: &HyperliquidAdapter,
        history: &mut [VenueTwap],
        page: Option<Result<serde_json::Value, VenueError>>,
    ) -> Result<SliceWindow, VenueError> {
        self.consume_slice_page(adapter, history, page, false)
            .await
            .map(|window| window.expect("a fresh read always returns its window"))
    }

    async fn consume_slice_page(
        &self,
        adapter: &HyperliquidAdapter,
        history: &mut [VenueTwap],
        page: Option<Result<serde_json::Value, VenueError>>,
        startup: bool,
    ) -> Result<Option<SliceWindow>, VenueError> {
        let visible: HashSet<_> = history.iter().map(|r| r.twap_id).collect();
        let (mut retained, floor) = {
            let book = self.execution.twaps.borrow();
            let retained = book
                .progress
                .values()
                .filter(|p| !visible.contains(&p.highest.twap_id))
                .map(|p| p.highest.clone_without_slices())
                .collect::<Vec<_>>();
            (retained, book.evicted_through)
        };
        let read = EvidenceRead::begin(self);
        let mut claims = SliceClaims::default();
        let mut rejected = BTreeSet::new();
        let result =
            if history.is_empty() && retained.is_empty() && floor.is_none() && page.is_none() {
                Ok(None)
            } else {
                let raw = match page {
                    Some(page) => page?,
                    None => adapter.read_twap_slice_page().await?,
                };
                HyperliquidAdapter::apply_twap_slice_page(
                    history,
                    &mut retained,
                    raw,
                    floor,
                    |id, coin, child| {
                        // A raw history row below the eviction watermark can
                        // fail admission even though it appeared in this read.
                        if !self.execution.twaps.borrow().progress.contains_key(&id) {
                            return;
                        }
                        let key = FillKey {
                            oid: child.oid,
                            time: child.time,
                            tid: child.tid,
                            side: child.side,
                            qty: child.qty,
                        };
                        claims.add(id, coin, key, child.start_position);
                    },
                    |rows, ids| {
                        rejected = ids;
                        self.check_rejected_archives(rows.values(), &mut rejected);
                    },
                )
            };
        claims.disputed.extend(rejected);
        let cutoff = match result {
            Ok(cutoff) => cutoff,
            Err(error) => {
                self.record_slice_claims(claims);
                return Err(error);
            }
        };
        read.finish().inspect_err(|_| {
            // A concurrent read failed after this request began. Its
            // failure cannot erase proof from our otherwise valid window.
            self.record_rejected_slices(history.iter().chain(&retained), BTreeSet::new());
        })?;
        let disputed = self.record_slice_claims(claims);
        // A partial handoff must not seed the fresh retry with cached children.
        // Conflicting identities remain latched even when we discard the page.
        if startup
            && (!disputed.is_empty()
                || history.iter().chain(&retained).any(|row| {
                    row.is_active()
                        || row.slices_truncated
                        || row.slices.iter().map(|s| s.qty).sum::<Decimal>()
                            != row.executed_quantity
                }))
        {
            return Ok(None);
        }
        let mut book = self.execution.twaps.borrow_mut();
        let before = book.observation;
        for row in history.iter().chain(&retained) {
            // A valid sibling can still confirm its own cancellation.
            // Never merge the disputed assignment into either parent.
            if !disputed.contains(&row.twap_id) {
                book.observe_slices(row);
            }
        }
        if book.observation != before {
            book.slice_read = None;
        }
        if !book.conflicts.is_empty() {
            drop(book);
            self.block_twap_conflict();
        }
        Ok(Some(SliceWindow::new(
            history,
            &retained,
            cutoff,
            get_atomic_clock_realtime().get_time_ms(),
        )))
    }

    // An uncovered parent still needs verification on every identical
    // query until the current account read commits. Evidence writers and
    // failed reads already invalidate that read when the facts change.
    pub(super) fn notify_query_progress(&self, history: &[VenueTwap]) {
        if !self.is_nuke_in_progress() && !self.execution.risk_gate.reconcile_pending() {
            self.request_sync_if_changed(history);
        }
    }

    pub(super) fn request_sync_if_changed(&self, history: &[VenueTwap]) {
        if self.execution.twaps.borrow().changed(history) {
            self.request_twap_sync();
        }
    }

    pub(in crate::live_host) async fn monitor_twaps(&self) {
        let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        else {
            return std::future::pending().await;
        };
        let nuke = &self.execution.nuke_state;
        let mut active = nuke.subscribe();
        let changed = self.execution.twaps.borrow().state_changed.clone();
        let mut connection = handle.gates.connection.subscribe();
        let mut recovery = handle.gates.recovery.subscribe();
        let mut pending_hint = false;
        loop {
            if !pending_hint {
                let (urgent, steady) = {
                    let book = self.execution.twaps.borrow();
                    (
                        book.pending.is_some()
                            || book.terminal_follow_up()
                            || book.has_unclaimed_active(),
                        !book.live.is_empty(),
                    )
                };
                let healthy =
                    handle.gates.connection.state().ready && handle.gates.recovery.state().ready;
                tokio::select! {
                    () = handle.gates.twap_activity.notified() => pending_hint = true,
                    () = changed.notified() => continue,
                    _ = connection.changed() => continue,
                    _ = recovery.changed() => continue,
                    () = twap_watchdog(urgent, steady, healthy), if !nuke.is_in_progress() && !self.execution.risk_gate.reconcile_blocking() => {}
                }
            }
            if active.wait_for(|v| !*v).await.is_err() {
                return;
            }
            let _guard = self.execution.reconcile_lock.lock().await;
            if nuke.is_in_progress() {
                pending_hint = true;
                continue;
            }
            // A successful recovery publishes state_changed. Do not hold
            // the lock while waiting for the account monitor to do that.
            if self.execution.risk_gate.reconcile_blocking() {
                drop(_guard);
                if pending_hint {
                    changed.notified().await;
                }
                continue;
            }
            let epoch = nuke.nuke_epoch.get();
            active.borrow_and_update();
            let response = MONITOR_EPOCH
                .scope(epoch, async {
                    tokio::select! {
                        biased;
                        _ = active.changed() => None,
                        result = async {
                            if pending_hint {
                                self.twap_history(false).await
                            } else {
                                let _reading = self.history_reader(true);
                                let history = self.read_history(false).await?;
                                // The pending sync will fetch its own children after
                                // the parent. Only probe for silent slices otherwise.
                                if !self.is_nuke_in_progress()
                                    && !self.execution.risk_gate.reconcile_pending()
                                    && self.execution.twaps.borrow().changed(&history)
                                {
                                    return Ok(history);
                                }
                                self.twap_progress(history, &mut None).await.map(|(history,_)| history)
                            }
                        } => Some(result),
                    }
                })
                .await;
            if nuke.nuke_epoch.get() != epoch || nuke.is_in_progress() {
                pending_hint = true;
                continue;
            }
            pending_hint = false;
            if let Some(Ok(history)) = response {
                self.notify_query_progress(&history);
            }
        }
    }

    fn startup_evidence_current(&self, evidence: &StartupTwapEvidence) -> bool {
        let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        else {
            return false;
        };
        let state = handle.gates.connection.state();
        state.ready
            && state.generation == evidence.generation
            && handle.gates.private_revision() == evidence.private_revision
            && self.execution.twaps.borrow().awaiting_terminal.is_empty()
    }

    // The slice endpoint charges by returned row. Refresh at a new
    // boundary, on reconnect/private execution, or periodically for plans
    // which can advance without any change to their history row.
    async fn twap_progress(
        &self,
        mut history: Vec<VenueTwap>,
        startup: &mut Option<StartupTwapEvidence>,
    ) -> Result<(Vec<VenueTwap>, Option<SliceWindow>), CommandError> {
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
                !p.archived && p.highest.slices_truncated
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
                !book.awaiting_terminal.is_empty()
                    || last.visible != visible
                    || last.at.elapsed() >= Duration::from_secs(24 * 60 * 60)
                    || last.connection != generation
                    || (may_advance
                        && (last.revision != revision
                            || last.at.elapsed() >= Duration::from_secs(30)))
                    || (retry && (!last.retried || last.at.elapsed() >= Duration::from_secs(6)))
            });
            (!book.progress.is_empty() && !ambiguous_only && due, retry)
        };
        let mut window = None;
        if !refresh {
            *startup = None;
        } else {
            // Leave a failed or cancelled read dirty for the retry.
            self.execution.twaps.borrow_mut().slice_read = None;
            let adapter = self.venue.require_adapter(self.primary_venue)?;
            if let Some(evidence) = startup.as_mut()
                && self.startup_evidence_current(evidence)
                && history.iter().all(|row| {
                    !row.is_active() && updated_upper_ms(row.updated_at_ms) < evidence.fetched_at_ms
                })
            {
                let page = evidence.slices_raw.take();
                let mut staged = history.clone();
                let cached = self
                    .consume_slice_page(&adapter, &mut staged, Some(Ok(page)), true)
                    .await;
                let book = self.execution.twaps.borrow();
                if let Ok(Some(mut complete)) = cached
                    && book.conflicts.is_empty()
                    && book.invalid_window.is_none()
                    && book
                        .progress
                        .values()
                        .all(|p| p.archived || p.complete_children())
                {
                    complete.observed_ms = evidence.fetched_at_ms;
                    history = staged;
                    window = Some(complete);
                }
            }
            if window.is_none() {
                *startup = None;
                window = Some(
                    venue_query(
                        self.refresh_twap_slices(&adapter, &mut history),
                        "exchange_query_timeout",
                        "TWAP slices timed out",
                    )
                    .await?,
                );
            }
            self.execution.twaps.borrow_mut().slice_read = Some(SliceRead {
                visible,
                at: Instant::now(),
                connection: generation,
                revision,
                retried: retry,
            });
        }
        Ok((history, window))
    }

    // A directly acknowledged parent has a dispatch window and a complete
    // immutable identity even if REST still omits the new plan. Never use
    // this path to bind an unknown submission or infer an external owner.
    fn join_cancel_terminals(&self, history: &mut Vec<VenueTwap>) -> Result<bool, CommandError> {
        let handle = self
            .venue
            .require_adapter(self.primary_venue)?
            .execution_handle()
            .ok_or_else(|| invalid("Missing execution client"))?;
        let mut book = self.execution.twaps.borrow_mut();
        let mut confirmed = true;
        for (id, watch) in book.awaiting_terminal.clone() {
            let index = history.iter().position(|r| r.twap_id == id);
            if let Some(hold) = book.live.get(&id)
                && hold.source == HoldSource::Local
                && hold.start_window.is_some()
                && let Some(terminal) =
                    VenueTwap::cancel_terminal(&handle, &watch).map_err(venue_err_to_cmd)?
            {
                if terminal.twap_id != id
                    || !hold.matches(&terminal)
                    || index.is_some_and(|i| !same_plan(&history[i], &terminal))
                {
                    book.record_contradiction(id);
                } else {
                    // Compare raw cumulatives before enriching either with
                    // slices. A real child may outpace both zero summaries.
                    book.observe(std::slice::from_ref(&terminal));
                    match index {
                        None => history.push(terminal),
                        Some(i) if history[i].is_active() => history[i] = terminal,
                        Some(_) => {}
                    }
                }
            } else {
                confirmed &= index.is_some_and(|i| !history[i].is_active());
            }
            if book.conflicts.contains(&id) {
                return Err(invalid(format!(
                    "Conflicting TWAP cancellation evidence {id}"
                )));
            }
        }
        Ok(confirmed)
    }

    async fn confirm_cancellations(
        &self,
        history: &mut Vec<VenueTwap>,
    ) -> Result<(), CommandError> {
        let handle = self
            .venue
            .require_adapter(self.primary_venue)?
            .execution_handle()
            .ok_or_else(|| invalid("Missing execution client"))?;
        let mut nuke = self.execution.nuke_state.subscribe();
        let mut connection = handle.gates.connection.subscribe();
        let generation = connection.borrow().generation;
        tokio::select! {
            biased;
            _ = nuke.wait_for(|v| *v) => Err(invalid("Emergency verification in progress")),
            _ = connection.wait_for(|s| !s.ready || s.generation != generation) =>
                Err(invalid("Connection changed during TWAP cancellation")),
            result = wait_for_cancel_history(
                &handle.gates.twap_cancel_activity,
                history,
                |rows| self.join_cancel_terminals(rows),
                || self.read_history(false),
            ) => result,
        }
    }

    pub(in crate::live_host) async fn twap_snapshot(
        &self,
        observation: &mut u64,
        mut startup: Option<StartupTwapEvidence>,
    ) -> Result<TwapSnapshot, CommandError> {
        let stamp = self.twap_stream();
        let overlaps = self.execution.twaps.borrow().overlapping_reads;
        self.execution.twaps.borrow_mut().snapshot_in_flight = true;
        let mut recovery = self.recovery_read();
        let (mut history, window) = {
            let _reading = self.history_reader(false);
            // Registering this reader advances the observation itself.
            // Joiners see that advance, before any venue evidence arrives.
            *observation = self.twap_observation();
            let mut history = self.read_history(false).await?;
            if !self.execution.twaps.borrow().awaiting_terminal.is_empty() {
                startup = None;
                self.confirm_cancellations(&mut history).await?;
                // A matching private terminal may have arrived during the
                // parent read. Fence the subsequent independent slice page.
                if let (Some(key), Some(now)) = (&mut recovery, self.recovery_read()) {
                    key.activity = now.activity;
                }
                let handle = self
                    .venue
                    .require_adapter(self.primary_venue)?
                    .execution_handle()
                    .ok_or_else(|| invalid("Missing execution client"))?;
                let (progress, ()) = tokio::join!(
                    self.twap_progress(history, &mut startup),
                    handle
                        .ws_client
                        .prepare_account_mirror(&handle.account_address),
                );
                progress?
            } else {
                self.twap_progress(history, &mut startup).await?
            }
        };
        let fresh_rows = history.len();
        // Only account snapshots need cached progress. The monitor must
        // retain raw parent fields when it skips a fresh slice read.
        {
            let book = self.execution.twaps.borrow();
            for row in &mut history {
                let Some(plan) = book.progress.get(&row.twap_id) else {
                    if book.live.contains_key(&row.twap_id) && book.conflicts.contains(&row.twap_id)
                    {
                        return Err(invalid(format!(
                            "Conflicting TWAP identity {}",
                            row.twap_id
                        )));
                    }
                    return Err(invalid("Possible replay of an evicted TWAP"));
                };
                if book.awaiting_terminal.contains_key(&row.twap_id)
                    && book
                        .live
                        .get(&row.twap_id)
                        .is_some_and(|h| h.source == HoldSource::Local)
                    && (!plan.complete_children()
                        || row.slices_truncated
                        || row.slices.iter().map(|s| s.qty).sum::<Decimal>()
                            != plan.highest.executed_quantity)
                {
                    return Err(invalid(format!(
                        "Incomplete TWAP cancellation slices {}",
                        row.twap_id
                    )));
                }
                plan.project_snapshot(row);
            }
        }
        let mut snapshot = self.prepare_twap_snapshot(history).await?;
        if window.is_some()
            && self.execution.twaps.borrow().awaiting_terminal.is_empty()
            && snapshot.history.iter().all(|p| !p.slices_truncated)
        {
            snapshot.read_stream = stamp;
        }
        snapshot.cold_fills = self.cold_twap_fills(startup).await?;
        snapshot.raced = self.execution.twaps.borrow().overlapping_reads != overlaps;
        snapshot.window = window;
        // Publish only rows actually covered by this read, after all
        // fallible snapshot work, including cancellation and cold fills.
        if let Some(mut key) = recovery
            && snapshot.window.is_some()
            && !snapshot.raced
            && self.twap_snapshot_current(&snapshot)
            && snapshot.history.iter().all(|r| !r.slices_truncated)
        {
            key.observation = snapshot.observation;
            if self.recovery_read() == Some(key) {
                let mut book = self.execution.twaps.borrow_mut();
                let rows = snapshot
                    .history
                    .iter()
                    .take(fresh_rows)
                    .filter(|r| {
                        r.slices.iter().map(|s| s.qty).sum::<Decimal>() == r.executed_quantity
                            && book
                                .progress
                                .get(&r.twap_id)
                                .is_some_and(PlanProgress::complete_children)
                    })
                    .map(|r| (r.twap_id, r.clone_without_slices()))
                    .collect();
                book.recovery_query = Some((key, rows));
            }
        }
        let mut book = self.execution.twaps.borrow_mut();
        book.snapshot_in_flight = false;
        book.recovery_progress.notify_waiters();
        Ok(snapshot)
    }

    // One account read, limited to markets without an established basis. An
    // unsuccessful snapshot cannot seed a retry or emergency verification.
    async fn cold_twap_fills(
        &self,
        startup: Option<StartupTwapEvidence>,
    ) -> Result<HashMap<String, Rc<ColdWindow>>, CommandError> {
        let mut starts = HashMap::new();
        let mut end = get_atomic_clock_realtime().get_time_ms();
        {
            let book = self.execution.twaps.borrow();
            for p in book.progress.values() {
                let row = &p.highest;
                if p.archived || book.position_basis.contains_key(&row.coin) {
                    continue;
                }
                for child in &row.slices {
                    let start = starts.entry(row.coin.clone()).or_insert(child.time);
                    *start = (*start).min(child.time);
                    end = end.max(child.time);
                }
            }
        }
        let mut markets = HashMap::new();
        for (coin, start) in starts {
            let inst = self.resolve_instrument(&coin)?;
            markets.insert(coin, (inst, start));
        }
        let cached = startup
            .filter(|e| self.startup_evidence_current(e))
            .and_then(|e| Some((e.fills_from_ms?, e.fills_through_ms, e.fills_raw?)))
            .filter(|(from, through, _)| {
                markets.values().all(|(_, start)| from <= start)
                    && through.is_none_or(|ms| ms >= end)
            });
        self.read_fill_windows(markets, Some(end), cached).await
    }

    async fn post_snapshot_windows(
        &self,
        markets: HashMap<String, (InstrumentAny, u64)>,
    ) -> Result<HashMap<String, Rc<ColdWindow>>, CommandError> {
        if markets.is_empty() {
            return Ok(HashMap::new());
        }
        let adapter = self.venue.require_adapter(self.primary_venue)?;
        let (mut windows, slices) = tokio::try_join!(
            self.read_fill_windows(markets.clone(), None, None),
            venue_query(
                adapter.query_post_snapshot_twap_slices(&markets),
                "exchange_query_timeout",
                "TWAP post-snapshot history timed out"
            )
        )?;
        for (coin, rows) in slices {
            let window = windows
                .get_mut(&coin)
                .and_then(Rc::get_mut)
                .ok_or_else(|| invalid("Missing private history window"))?;
            let mut seen = HashSet::new();
            for row in rows {
                if let Some(native) = row.native_slice {
                    window.native.push(native);
                }
                let f = row.execution;
                let key = FillKey {
                    oid: f.oid,
                    time: f.time,
                    tid: f.tid,
                    side: f.side,
                    qty: f.qty,
                };
                if !seen.insert(key.identity(f.start_position)) {
                    return Err(invalid("Duplicate TWAP slice identity"));
                }
                window
                    .insert_merged(&coin, key, f.start_position, f.price, row.parent)
                    .map_err(invalid)?;
            }
        }
        Ok(windows)
    }

    async fn read_fill_windows(
        &self,
        markets: HashMap<String, (InstrumentAny, u64)>,
        end: Option<u64>,
        cached: Option<(u64, Option<u64>, Vec<serde_json::Value>)>,
    ) -> Result<HashMap<String, Rc<ColdWindow>>, CommandError> {
        if markets.is_empty() {
            return Ok(HashMap::new());
        }
        let adapter = self.venue.require_adapter(self.primary_venue)?;
        let (mut fills, end) = match cached {
            Some((from, through, rows)) => (
                adapter
                    .parse_cold_fills_rows(&markets, from, through, rows)
                    .map_err(venue_err_to_cmd)?,
                through,
            ),
            None => (
                venue_query(
                    adapter.query_cold_fills(&markets, end),
                    "exchange_query_timeout",
                    "TWAP historical executions timed out",
                )
                .await?,
                end,
            ),
        };
        let mut windows = HashMap::new();
        for (coin, (_, start)) in markets {
            let mut window = ColdWindow::new(start, end);
            for row in fills.remove(&coin).unwrap_or_default() {
                let f = row.execution;
                let key = FillKey {
                    oid: f.oid,
                    time: f.time,
                    tid: f.tid,
                    side: f.side,
                    qty: f.qty,
                };
                window
                    .insert(&coin, key, f.start_position, f.price, row.parent)
                    .map_err(invalid)?;
            }
            windows.insert(coin, Rc::new(window));
        }
        Ok(windows)
    }

    pub(super) async fn prepare_twap_snapshot(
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
                if !book
                    .progress
                    .get(&row.twap_id)
                    .is_some_and(|p| same_plan(&p.highest, row))
                {
                    return Err(invalid(format!(
                        "Conflicting TWAP identity {}",
                        row.twap_id
                    )));
                }
                if let Some(hold) = book.live.get(&row.twap_id) {
                    if !hold.matches_snapshot(row) {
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
            cold_fills: HashMap::new(),
            raced: false,
            unsafe_to_reuse: {
                let book = self.execution.twaps.borrow();
                !book.live.is_empty()
                    || book.unconfirmed_count() != 0
                    || !book.projections.is_empty()
                    || !book.conflicts.is_empty()
                    || book.invalid_window.is_some()
                    || book.progress.values().any(|p| {
                        let row = &p.highest;
                        row.is_active()
                            || row.started_at_ms == 0
                            // History may label terminal events in whole seconds
                            // while the parent start has millisecond precision.
                            || row.updated_at_ms / 1000 < row.started_at_ms / 1000
                            || !p.complete_children()
                            || row.slices.iter().any(|s| s.time == 0)
                    })
            },
            last_terminal_ms: self
                .execution
                .twaps
                .borrow()
                .progress
                .values()
                .map(|p| {
                    let upper = updated_upper_ms(p.highest.updated_at_ms);
                    p.last_evidence_ms().max(upper).max(p.highest.started_at_ms)
                })
                .max(),
            history,
            restored,
            binding,
            observation,
            settled: HashMap::new(),
            certified: HashMap::new(),
            certified_fills: HashMap::new(),
            clearinghouse_times_ns: HashMap::new(),
            verified_revision: None,
            window: None,
            read_stream: None,
        })
    }

    pub(in crate::live_host) fn twap_snapshot_current(&self, snapshot: &TwapSnapshot) -> bool {
        let book = self.execution.twaps.borrow();
        // A second private event can arrive during the account read. A
        // conflict or a newly advanced cumulative invalidates this image.
        if !book.awaiting_terminal.is_empty() {
            let Some(handle) = self
                .venue
                .adapter
                .as_ref()
                .and_then(|a| a.execution_handle())
            else {
                return false;
            };
            for (id, watch) in &book.awaiting_terminal {
                let Ok(terminal) = VenueTwap::cancel_terminal(&handle, watch) else {
                    return false;
                };
                if let Some(row) = terminal
                    && !book.progress.get(id).is_some_and(|p| {
                        same_plan(&p.highest, &row)
                            && !p.highest.is_active()
                            && !p.contradicts(&row)
                            && row.executed_quantity <= p.highest.executed_quantity
                    })
                {
                    return false;
                }
            }
        }
        !self.is_nuke_in_progress()
            && book.readers == book.query_readers
            && book.observation == snapshot.observation
    }

    // Preserve order cumulatives for imported partials. Only surviving real
    // events can match children: a voided inference and its replacement are
    // a single economic fill, even when the cumulative quantity is unchanged.
    pub(super) fn collect_ordinary(
        &self,
        id: InstrumentId,
        final_close: Option<(&PositionBasis, &SubmittedClose)>,
        coin: &str,
        cold: Option<&Rc<ColdWindow>>,
    ) -> Result<OrdinaryFills, String> {
        let cache = self.node.cache.borrow();
        let handle = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle());
        let mut fills = OrdinaryFills::default();
        let mut unmatched = HashMap::<(u64, OrderSide), Decimal>::new();
        for o in cache.orders_refs(None, Some(&id), None, Some(&self.account_id), None) {
            let cid = o.client_order_id();
            if o.is_open() {
                fills.resting.insert(cid);
            }
            let qty = o.filled_qty().as_decimal();
            if !qty.is_zero() && position_repair(&o)?.is_some() {
                continue;
            }
            // A cached order with zero fills also bounds historical evidence.
            let remaining = cold
                .and_then(|_| o.venue_order_id())
                .and_then(|oid| oid.as_str().parse::<u64>().ok())
                .map(|oid| unmatched.entry((oid, o.order_side())).or_default());
            if qty.is_zero() {
                continue;
            }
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
                if o.is_open()
                    && self
                        .execution
                        .twaps
                        .borrow()
                        .projections
                        .contains_key(&f.event_id)
                {
                    fills.unresolved_projection = true;
                }
                let Ok(oid) = f.venue_order_id.as_str().parse() else {
                    continue;
                };
                let Some((tid, parent, start)) = handle
                    .as_ref()
                    .and_then(|h| h.native_fill_boundary(f))
                    .or_else(|| {
                        self.execution
                            .twaps
                            .borrow()
                            .committed_boundary(&cache, coin, &o, f)
                    })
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
                if let Some(window) = cold {
                    window.check_execution(coin, key, start, f.last_px.as_decimal())?;
                }
                // The timestamp identifies the skewed-clock case only.
                // It cannot establish which task submitted an order.
                if let Some((basis, receipt)) = final_close
                    && let Some((sent, _)) = basis.ordinary.verified_opening
                    && key.time < sent
                    && start.is_zero()
                    && parent.is_none()
                    && receipt.matches_execution(basis, &o, f)
                {
                    fills.closing_ioc = Some(key);
                }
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
            if let Some(remaining) = remaining {
                *remaining += qty - matched;
            }
        }
        if let Some(window) = cold {
            fills.merge_cold(coin, window, unmatched)?;
        }
        Ok(fills)
    }

    // Nautilus books a net position repair under the manual desk, even for
    // a single strategy position. It is a debit against the proven owner,
    // never a second executable leg. Reject actual opposing orders or any
    // unknown event, reused PID, multiple owners or mismatched delta.
    pub(in crate::live_host) fn verified_twap_offset(
        &self,
        id: InstrumentId,
    ) -> Option<(PositionId, Decimal)> {
        let cache = self.node.cache.borrow();
        let inst = cache.instrument(&id)?;
        let book = self.execution.twaps.borrow();
        if !book.close_evidence_current(inst.raw_symbol().as_str()) {
            return None;
        }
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
            || proof.repair_id(&book, &cache, repair)? != proof.last_repair?
        {
            return None;
        }
        Some((repair.id, proof.adjustment.abs()))
    }

    pub(in crate::live_host) fn verify_twap_positions(
        &self,
        snapshot: &mut TwapSnapshot,
        mass: &ExecutionMassStatus,
    ) -> Result<(), String> {
        snapshot.settled.clear();
        snapshot.certified.clear();
        snapshot.certified_fills.clear();
        snapshot.verified_revision = None;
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
        let verified = self.verify_twap_net(&net, None, None, &snapshot.cold_fills)?;
        snapshot.settled = verified.settled;
        snapshot.certified = verified.certified;
        self.stage_position_slices(snapshot);
        snapshot.verified_revision = Some(self.execution.execution_revision.get());
        Ok(())
    }

    // An emergency image may arrive before the first account sync. Commit
    // only direct local fills backed by this image. Never bind a pending
    // parent, infer a repair or prune history during nuke.
    pub(crate) fn verify_nuke_twaps(
        &self,
        net: &HashMap<InstrumentId, Decimal>,
        scope: Option<InstrumentId>,
        observation: u64,
    ) -> Result<(), String> {
        let verified = self.verify_emergency_net(net, scope, observation, &[])?;
        if self.is_nuke_in_progress() && !verified.certified.is_empty() {
            self.commit_direct_nuke_fills(verified);
        }
        Ok(())
    }

    fn commit_direct_nuke_fills(&self, verified: VerifiedNet) {
        let mut snapshot = TwapSnapshot {
            settled: verified.settled,
            certified: verified.certified,
            ..Default::default()
        };
        self.stage_position_slices(&mut snapshot);
        let mut book = self.execution.twaps.borrow_mut();
        if book.unconfirmed_count() != 0
            || book.has_unclaimed_active()
            || !book.conflicts.is_empty()
        {
            return;
        }
        let cache = self.node.cache.borrow();
        for (coin, basis) in snapshot.settled {
            let id = snapshot.certified[&coin].instrument;
            let Some(entries) = snapshot.certified_fills.remove(&id) else {
                continue;
            };
            let positions =
                cache.positions_open_refs(None, Some(&id), None, Some(&self.account_id), None);
            let [position] = positions.as_slice() else {
                continue;
            };
            if position.signed_decimal_qty() != basis.net || basis.net.is_zero() {
                continue;
            }
            // No summary credit. Each new unit must match a distinct native
            // execution on this position from an acknowledged local parent.
            let mut matched = HashMap::<u64, Decimal>::new();
            for (_, proof) in &entries {
                if let CertifiedFillKind::Slice { twap_id, .. } = proof.kind {
                    *matched.entry(twap_id).or_default() += proof.signed_qty;
                }
            }
            if !book
                .progress
                .iter()
                .filter(|(_, p)| p.highest.coin == coin)
                .all(|(parent, p)| {
                    p.complete_children()
                        && (!p.needs_verification() || book.local_ids.contains(parent))
                        && matched.get(parent).copied().unwrap_or_default() == p.delta()
                })
            {
                continue;
            }
            for p in book
                .progress
                .values_mut()
                .filter(|p| p.highest.coin == coin)
            {
                p.covered = p.highest.executed_quantity;
                p.verified_children = p.highest.slices.len();
            }
            book.certified_position_fills
                .entry(id)
                .or_default()
                .extend(entries);
            book.position_basis.insert(coin.clone(), basis);
            book.retire_verified_local(&coin, &self.execution.risk_gate);
            book.observation += 1;
            book.state_changed.notify_one();
        }
    }

    pub(crate) fn local_nuke_terminal(&self, scope: Option<InstrumentId>) -> bool {
        let book = self.execution.twaps.borrow();
        book.unconfirmed_count() == 0
            && !book.has_unclaimed_active()
            && book.invalid_window.is_none()
            && book.conflicts.is_empty()
            && book.live.iter().any(|(id, hold)| {
                hold.source == HoldSource::Local
                    && scope.is_none_or(|s| s == hold.order.instrument_id)
                    && book.progress.get(id).is_some_and(|p| {
                        !p.highest.is_active()
                            && hold.matches_snapshot(&p.highest)
                            && p.complete_children()
                    })
            })
    }

    pub(crate) fn finish_nuke_twaps(&self) {
        let book = self.execution.twaps.borrow();
        if book.has_unclaimed_active()
            || !book.conflicts.is_empty()
            || book.has_uncovered_terminal()
            || book.live.keys().any(|id| {
                book.progress
                    .get(id)
                    .is_some_and(|p| !p.highest.is_active())
            })
        {
            self.execution.risk_gate.mark_reconcile_dirty();
        }
        book.state_changed.notify_one();
    }

    pub(crate) fn verify_nuke_with_submissions(
        &self,
        net: &HashMap<InstrumentId, Decimal>,
        scope: Option<InstrumentId>,
        observation: u64,
        submissions: &[SubmittedClose],
    ) -> Result<(), String> {
        let verified = self.verify_emergency_net(net, scope, observation, submissions)?;
        // A preflight is not sufficient for a zero-fill plan. Keep its
        // original identity and hold until the final history check, so
        // contradictory rows cannot escape the reservation fence.
        if !self.is_nuke_in_progress() {
            return Ok(());
        }
        let mut book = self.execution.twaps.borrow_mut();
        if book.unconfirmed_count() != 0
            || book.has_unclaimed_active()
            || !book.conflicts.is_empty()
        {
            return Ok(());
        }
        // On a zero-fill cancellation (or a fully covered prior image)
        // there are no new position events to stage. The scoped venue net
        // must still have been certified; never infer credit for a delta.
        for coin in verified.certified.keys() {
            if book
                .progress
                .values()
                .filter(|p| &p.highest.coin == coin)
                .all(|p| !p.needs_verification() && p.complete_children() && p.delta().is_zero())
            {
                let before = book.live.len();
                book.retire_verified_local(coin, &self.execution.risk_gate);
                if book.live.len() != before {
                    book.observation += 1;
                    book.state_changed.notify_one();
                }
            }
        }
        Ok(())
    }

    fn verify_emergency_net(
        &self,
        net: &HashMap<InstrumentId, Decimal>,
        scope: Option<InstrumentId>,
        observation: u64,
        submissions: &[SubmittedClose],
    ) -> Result<VerifiedNet, String> {
        let book = self.execution.twaps.borrow();
        if book.readers != book.query_readers || observation != book.observation {
            return Err("TWAP progress changed during emergency verification".into());
        }
        // Only a committed basis may supply cold evidence during nuke.
        self.verify_twap_net(net, scope, Some(submissions), &HashMap::new())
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

    pub(crate) fn twap_cancel_conflicted(&self, id: u64) -> bool {
        let book = self.execution.twaps.borrow();
        book.invalid_window == Some(id) || book.conflicts.contains(&id) || book.possibly_evicted(id)
    }

    pub(crate) fn invalid_twap_window(&self) -> Option<u64> {
        self.execution.twaps.borrow().invalid_window
    }

    fn verify_twap_net(
        &self,
        net: &HashMap<InstrumentId, Decimal>,
        scope: Option<InstrumentId>,
        submissions: Option<&[SubmittedClose]>,
        cold_fills: &HashMap<String, Rc<ColdWindow>>,
    ) -> Result<VerifiedNet, String> {
        let emergency = submissions.is_some();
        let scoped_flat = net
            .iter()
            .all(|(id, qty)| scope.is_some_and(|s| s != *id) || qty.is_zero());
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
        if let Some(id) = book.invalid_window {
            return Err(format!(
                "Contradictory TWAP evidence for {id}, manual review required"
            ));
        }
        if book.conflicts.iter().any(|id| book.possibly_evicted(*id)) {
            return Err("Possible replay of an evicted TWAP".into());
        }
        // Conflicts are account-wide, even when no progress row is visible.
        if let Some(id) = book.conflicts.iter().next() {
            return Err(format!("Unresolved account TWAP conflict for {id}"));
        }
        // A history read can predate its local ACK. Check the complete
        // account before a mismatched coin could escape a scoped close.
        for (id, hold) in &book.live {
            if let Some(plan) = book.progress.get(id)
                && !hold.matches(&plan.highest)
            {
                return Err(format!("Conflicting TWAP identity {id}"));
            }
        }
        if emergency && let Some(target) = scope {
            // The scoped position image cannot settle an unrelated TWAP.
            // Unverified evidence there still invalidates the account read.
            if book.has_unclaimed_active() {
                return Err("Unresolved account TWAP evidence during scoped close".into());
            }
            for p in book.progress.values() {
                let row = &p.highest;
                if row.coin != target.as_str()
                    && !p.archived
                    && (p.needs_verification()
                        || (row.slices_truncated && row.executed_quantity < row.quantity)
                        || row.slices.iter().map(|s| s.qty).sum::<Decimal>()
                            != row.executed_quantity)
                {
                    return Err(format!("Unconfirmed TWAP {} on {}", row.twap_id, row.coin));
                }
            }
        }
        let mut verified = VerifiedNet::default();
        let mut coins: HashSet<_> =
            book.progress
                .values()
                .map(|p| p.highest.coin.as_str())
                .chain(book.position_basis.iter().filter_map(|(coin, basis)| {
                    basis.ordinary.archived_through.map(|_| coin.as_str())
                }))
                .filter(|coin| scope.is_none_or(|symbol| symbol.as_str() == *coin))
                .collect();
        // Resting partials also occur on markets with no native plans.
        let mut projected = HashSet::new();
        if !emergency {
            for p in book.projections.values() {
                if let Some(inst) = cache.instrument(&p.instrument) {
                    projected.insert(inst.raw_symbol());
                }
            }
        }
        coins.extend(projected.iter().map(|s| s.as_str()));
        for coin in coins {
            let prior = book.position_basis.get(coin);
            let cold = prior.map_or_else(|| cold_fills.get(coin), |b| b.ordinary.cold.as_ref());
            let describe = |reason: String| match cold_fills.get(coin) {
                Some(window) => window.gap(coin, reason),
                None => reason,
            };
            let plans: Vec<_> = book
                .progress
                .values()
                .filter(|p| p.highest.coin == coin)
                .collect();
            let terminal = plans
                .iter()
                .any(|p| !p.highest.is_active() && p.needs_verification());
            let changed = plans.iter().any(|p| p.needs_verification());
            let folded = prior.and_then(PositionBasis::folded_anchor);
            let local = prior
                .and_then(|basis| basis.local.as_ref())
                .or(folded.as_ref());
            let mut children = SliceLedger::default();
            for p in &plans {
                let row = &p.highest;
                if emergency && row.is_active() {
                    return Err(format!("Unconfirmed TWAP {} on {coin}", row.twap_id));
                }
                if !p.archived {
                    children.add(row, local).map_err(describe)?;
                    if let Some(window) = cold {
                        for (index, child) in row.slices.iter().enumerate() {
                            window.check_execution(
                                coin,
                                FillKey::child(row, index),
                                child.start_position,
                                child.price,
                            )?;
                        }
                    }
                }
            }
            let instrument = self.resolve_instrument(coin).map_err(|e| e.message)?.id();
            let actual = net.get(&instrument).copied().unwrap_or_default();
            let final_close = submissions.and_then(|sent| {
                let mut matches = sent.iter().filter(|s| s.instrument_id == instrument);
                let receipt = matches.next()?;
                let basis = prior?;
                (matches.next().is_none()
                    && scoped_flat
                    && !changed
                    && children.missing.is_empty()
                    && book.proven_reduction(coin, basis))
                .then_some((basis, receipt))
            });
            let mut ordinary = self.collect_ordinary(instrument, final_close, coin, cold)?;
            children.check_archive(&book, coin, &mut ordinary)?;
            let replay = children
                .verify(coin, &mut ordinary, local)
                .map_err(describe)?;
            if prior.is_none()
                && let Some(window) = cold_fills.get(coin)
            {
                window.check_splits(coin, &children)?;
                for (key, count) in &children.counts {
                    if ordinary.unidentified.contains(&key.oid)
                        && ordinary.trades.get(key).copied().unwrap_or_default() < *count
                    {
                        return Err(
                            window.gap(coin, format!("Unresolved TWAP child oid {}", key.oid))
                        );
                    }
                }
            }
            if let Some(exit) = ordinary.closing_ioc
                && let Some((basis, _)) = final_close
                && (ordinary.executions.len() != basis.ordinary.executions.len() + 1
                    || ordinary.trades.get(&exit) != Some(&1)
                    || ordinary.totals.len() != basis.ordinary.totals.len() + 1
                    || basis
                        .ordinary
                        .totals
                        .iter()
                        .any(|(cid, qty)| ordinary.totals.get(cid) != Some(qty))
                    || children.ordinary_changes(basis, &ordinary) != [(exit, Decimal::ZERO)]
                    || replay.as_ref().is_none_or(|path| path.net != basis.net))
            {
                return Err(format!("Cannot link closing TWAP IOC on {coin}"));
            }
            if !changed && let Some(basis) = prior {
                if emergency
                    && actual.is_zero()
                    && !basis.net.is_zero()
                    && basis.ordinary.verified_opening.is_some()
                    && ordinary.closing_ioc.is_none()
                    && replay.as_ref().is_none_or(|path| !path.net.is_zero())
                {
                    return Err(format!("Cannot link closing TWAP IOC on {coin}"));
                }
                // No native delta does not automatically certify a new net.
                // Only an exact independent ordinary change allows collection.
                if basis
                    .ordinary_delta(&ordinary)
                    .is_ok_and(|d| basis.net + d == actual)
                    && children
                        .check_ambiguity(coin, &ordinary, &basis.ordinary)
                        .is_ok()
                {
                    verified.certified.insert(
                        coin.to_owned(),
                        CertifiedCoin {
                            instrument,
                            ordinary_image: Some((actual, ordinary)),
                        },
                    );
                } else if basis.ordinary.archived_through.is_some() {
                    return Err(format!("Cannot verify net after TWAP archive on {coin}"));
                }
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
                            anchor,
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
                (Some(basis), None) if basis.ordinary.archived_through.is_some() => {
                    children.check_ambiguity(coin, &ordinary, &basis.ordinary)?;
                    let path = children.complete_replay(coin, replay.as_ref())?;
                    let cumulative = basis.net + basis.ordinary_delta(&ordinary)? + delta;
                    if path.net != cumulative {
                        return Err(format!(
                            "TWAP fill gap on {coin}: replay ends at {}, expected {cumulative}",
                            path.net
                        ));
                    }
                    cumulative
                }
                _ if changed => {
                    children
                        .complete_replay(coin, replay.as_ref())
                        .map_err(describe)?
                        .net
                }
                _ => actual,
            };
            if actual != expected {
                if terminal || emergency || local.is_none() {
                    return Err(describe(format!(
                        "TWAP fills not reflected in {coin} position: expected {expected}, observed {actual}, uncovered {delta}"
                    )));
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
                            && h.matches_snapshot(&p.highest)
                    })
                {
                    owner = None;
                    break;
                }
                proof.adjustment += p.delta();
            }
            let mut local = local.cloned();
            if let (Some(anchor), Some(interval)) = (&mut local, next_cut) {
                anchor.intervals.push(interval);
            }
            verified.certified.insert(
                coin.to_owned(),
                CertifiedCoin {
                    instrument,
                    ordinary_image: None,
                },
            );
            if plans.is_empty() {
                continue;
            }
            verified.settled.insert(
                coin.to_owned(),
                PositionBasis {
                    net: actual,
                    ordinary,
                    folded: None,
                    owner,
                    local,
                },
            );
        }
        Ok(verified)
    }

    // Called under reconcile_lock only after the causal account snapshot was
    // verified. Missing rows in bounded history cannot release any reservation.
    pub(in crate::live_host) fn apply_twap_snapshot(&self, mut snapshot: TwapSnapshot) {
        if !self.twap_snapshot_current(&snapshot)
            || snapshot
                .verified_revision
                .is_some_and(|revision| revision != self.execution.execution_revision.get())
        {
            return;
        }
        let mut book = self.execution.twaps.borrow_mut();
        book.pending_repairs.clear();
        let can_prune =
            !snapshot.raced && snapshot.verified_revision.is_some() && book.pending.is_none();
        let mut cancel = None;
        if let Some((cid, id)) = snapshot.binding
            && book.recovery_binding(&snapshot.history) == Some((cid, id))
            && let Some(pending) = book.pending.take()
        {
            self.execution
                .audit_log
                .record(pending.hold.recovery_audit(id, "recovered"));
            book.local_ids.insert(id);
            if pending.cancel_on_ack {
                let pending = Rc::new(pending);
                let state = if book.pending_sweeps.contains(&(cid, id)) {
                    RecoveryCancel::Attempted
                } else {
                    RecoveryCancel::Queued(pending.clone())
                };
                book.pending_sweeps.clear();
                book.live.insert(id, pending.hold.clone());
                book.recovery_cancels.insert(id, state);
                cancel = Some((id, pending));
            } else {
                book.live.insert(id, pending.hold);
            }
        }
        for p in book.progress.values_mut() {
            if snapshot.settled.contains_key(&p.highest.coin) {
                p.covered = p.highest.executed_quantity;
                p.verified_children = p.highest.slices.len();
            }
        }
        {
            let cache = self.node.cache.borrow();
            book.prune_position_fills(&cache);
            if !snapshot.raced && snapshot.verified_revision.is_some() {
                book.clearinghouse_times_ns = snapshot.clearinghouse_times_ns;
                for (id, entries) in snapshot.certified_fills {
                    book.certified_position_fills
                        .entry(id)
                        .or_default()
                        .extend(entries);
                }
                for (coin, basis) in &mut snapshot.settled {
                    if let Some(proof) = basis.owner.as_mut() {
                        let id = snapshot.certified[coin].instrument;
                        proof.last_repair = cache
                            .positions_open_refs(
                                None,
                                Some(&id),
                                None,
                                Some(&self.account_id),
                                None,
                            )
                            .iter()
                            .find_map(|p| proof.repair_id(&book, &cache, p));
                    }
                }
            }
        }
        book.state_changed.notify_one();
        book.published_generation = crate::nuke_manager::AccountGeneration::capture(self);
        book.position_basis.extend(snapshot.settled);
        book.active_read = None;
        let active: HashSet<_> = snapshot
            .history
            .iter()
            .filter(|p| p.is_active())
            .map(|p| p.twap_id)
            .collect();
        for row in snapshot.history {
            let id = row.twap_id;
            if !row.is_active()
                && let Some(watch) = book.awaiting_terminal.remove(&id)
                && can_prune
                && let Some(gate) = &self.venue.connection_gate
            {
                watch.committed_terminal(gate.state().generation);
            }
            if book.terminal.contains(&id) {
                continue;
            }
            if !row.is_active() {
                if let Some(hold) = book.live.remove(&id) {
                    if hold.source == HoldSource::Local
                        && hold.order.reduce_only
                        && hold.matches_snapshot(&row)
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
                book.recovery_cancels.remove(&id);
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
        if can_prune {
            // An older staged image cannot restore a discarded ID or
            // overwrite a newly re-anchored cumulative after this commit.
            book.observation += 1;
            book.prune_certified(self, snapshot.certified, snapshot.window.as_ref());
            let stream = snapshot
                .read_stream
                .filter(|s| Some(*s) == self.twap_stream());
            book.quiet_history = stream
                .filter(|_| active.is_empty())
                .map(|s| (s, book.observation));
            book.active_read = stream
                .filter(|_| !active.is_empty())
                .map(|stream| ActiveRead {
                    ids: active,
                    stream,
                    observation: book.observation,
                    execution: self.execution.execution_revision.get(),
                    epoch: self.execution.nuke_state.nuke_epoch.get(),
                    at: tokio::time::Instant::now(),
                });
        }

        // Only consuming the original pending attempt can schedule a send.
        // A terminal in this same commit has already retired the intent.
        if let Some((id, pending)) = cancel
            && book.recovery_cancels.contains_key(&id)
        {
            drop(book);
            self.execution
                .audit_log
                .record(pending.hold.recovery_audit(id, "recovery_cancel_pending"));
            let ctx = self.clone();
            tokio::task::spawn_local(async move {
                let outcome = ctx.cancel_recovered_twap(id, &pending).await;
                ctx.execution
                    .audit_log
                    .record(pending.hold.recovery_audit(id, outcome));
            });
        }
    }
}

async fn twap_watchdog(urgent: bool, active: bool, healthy: bool) {
    if !urgent && !active {
        return std::future::pending().await;
    }
    tokio::time::sleep(Duration::from_secs(if urgent || !healthy { 6 } else { 30 })).await
}

#[tokio::test(start_paused = true)]
async fn monitor_twaps_uses_30s_steady_watchdog_and_6s_urgent_watchdog() {
    use futures_util::poll;
    let mut idle = Box::pin(twap_watchdog(false, false, true));
    assert!(poll!(&mut idle).is_pending());
    for (urgent, healthy, secs) in [(false, true, 30), (true, true, 6), (false, false, 6)] {
        let mut due = Box::pin(twap_watchdog(urgent, true, healthy));
        assert!(poll!(&mut due).is_pending());
        tokio::time::advance(Duration::from_secs(secs - 1)).await;
        assert!(poll!(&mut due).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        due.await;
        let now = tokio::time::Instant::now();
        let activity = tokio::sync::Notify::new();
        activity.notify_one();
        tokio::select! {
            ()=activity.notified()=>{},
            ()=twap_watchdog(urgent,true,healthy)=>panic!("missed activity"),
        }
        assert_eq!(now, tokio::time::Instant::now());
    }
    assert!(poll!(&mut idle).is_pending());
}
