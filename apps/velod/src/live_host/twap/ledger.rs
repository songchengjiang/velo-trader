use super::*;

#[derive(Debug)]
pub(super) struct Replay {
    pub(super) last_ms: u64,
    pub(super) prefix: Result<(), String>,
    pub(super) net: Decimal,
}

struct Replacement {
    cut: usize,
    qty: Decimal,
}

#[derive(Default)]
pub(super) struct SliceLedger {
    pub(super) counts: HashMap<FillKey, usize>,
    pub(super) parents: HashMap<FillKey, u64>,
    pub(super) executions: Vec<(FillKey, Decimal)>,
    pub(super) missing: Vec<(u64, OrderSide, Decimal)>,
}

impl SliceLedger {
    pub(super) fn add(
        &mut self,
        row: &VenueTwap,
        local: Option<&LocalBoundary>,
    ) -> Result<(), String> {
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

    // No archived child can be matched by guessing from quantity or
    // timestamp. Require the same multiset of exact ordinary identities
    // through the last discarded child. Carry forward only previously
    // proved parent links, without replaying the archived quantity.
    pub(super) fn check_archive(
        &mut self,
        book: &TwapBook,
        coin: &str,
        current: &mut OrdinaryFills,
    ) -> Result<(), String> {
        let Some(basis) = book.position_basis.get(coin) else {
            return Ok(());
        };
        let prior = &basis.ordinary;
        let Some(through) = prior.archived_through else {
            return Ok(());
        };
        current.archived_through = Some(through);
        current.archived_net = prior.archived_net;
        current.verified_opening = prior.verified_opening;
        fn prefix<T: Copy + Eq + std::hash::Hash>(
            rows: &[(FillKey, T)],
            through: u64,
        ) -> HashMap<(FillKey, T), usize> {
            let mut counts = HashMap::new();
            for &entry in rows {
                if entry.0.time <= through {
                    *counts.entry(entry).or_default() += 1;
                }
            }
            counts
        }
        if prior.verified_opening.is_some() {
            current.match_opening(prior, coin)?;
        }
        if prefix(&current.executions, through) != prefix(&prior.executions, through)
            || prefix(&current.parent_hints, through) != prefix(&prior.parent_hints, through)
            || book
                .progress
                .values()
                .filter(|p| p.highest.coin == coin)
                .any(|p| {
                    p.highest
                        .slices
                        .iter()
                        .skip(p.verified_children)
                        .any(|child| child.time <= through)
                })
        {
            return Err(format!(
                "Cannot attribute a late fill across archived TWAPs on {coin}"
            ));
        }
        for &(key, id) in &prior.parent_hints {
            if key.time <= through
                && (book.possibly_evicted(id) || book.progress.get(&id).is_some_and(|p| p.archived))
            {
                self.parents.entry(key).or_insert(id);
            }
        }
        Ok(())
    }

    pub(super) fn check_parents(&self, coin: &str, current: &OrdinaryFills) -> Result<(), String> {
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

    pub(super) fn check_ambiguity(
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

    pub(super) fn verify(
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
    pub(super) fn ordinary_changes(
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
    pub(super) fn verify_summary_changes(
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
    pub(super) fn has_new_distinct_child(
        &self,
        plans: &[&PlanProgress],
        ordinary: &OrdinaryFills,
    ) -> bool {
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
    pub(super) fn replay(
        &self,
        coin: &str,
        ordinary: &OrdinaryFills,
        local: Option<&LocalBoundary>,
    ) -> Result<Option<Replay>, String> {
        let intervals = local.map_or(&[][..], |b| b.intervals.as_slice());
        let through = ordinary.archived_through;
        if self.executions.is_empty() && intervals.is_empty() && through.is_none() {
            return Ok(None);
        }
        let first_child = self.executions.iter().map(|(key, _)| key.time).min();
        let submissions = local.map_or(&[][..], |b| b.submissions.as_slice());
        let since = submissions.first().map(|s| s.at_ms);
        // A late child before a send still needs the entire path from
        // the archive. Otherwise the verified send is the first join.
        let opening = submissions.first().filter(|s| {
            ordinary.verified_opening == Some((s.at_ms, s.net))
                && through.is_some_and(|cut| cut < s.at_ms)
                && first_child.is_none_or(|time| time >= s.at_ms)
        });
        let covered = if opening.is_some() {
            ordinary.executions.len() - ordinary.after_opening
        } else {
            0
        };
        let mut credited = HashMap::<_, usize>::new();
        for &entry in &ordinary.executions[..covered] {
            if self.counts.contains_key(&entry.0) {
                *credited.entry(entry).or_default() += 1;
            }
        }
        let mut matched = HashMap::<_, usize>::new();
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
            if let Some(n) = credited.get_mut(&(key, start))
                && *n > 0
            {
                if !parts.is_empty() {
                    return Err(format!(
                        "Ambiguous TWAP opening and covered interval on {coin}"
                    ));
                }
                *n -= 1;
                *matched.entry(key).or_default() += 1;
                continue;
            }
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
        let mut peers = HashMap::new();
        let mut private_openings = HashMap::<u64, (u64, usize)>::new();
        // Only instances proven at the opening can be skipped. This
        // includes known same-ms fills, but not a new private execution
        // stamped before the send. Match an overlapping child once.
        for (index, &(key, start)) in ordinary.executions.iter().enumerate() {
            if through.map_or_else(
                || {
                    first_child.is_none_or(|first| key.time < first)
                        && since.is_none_or(|time| key.time < time)
                },
                |cut| key.time <= cut || index < covered,
            ) || ordinary.closing_ioc == Some(key)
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
            if opening.is_some_and(|s| key.time < s.at_ms && start == s.net)
                && ordinary.external.is_empty()
                && !self.counts.contains_key(&key)
                && ordinary.trades.get(&key) == Some(&1)
            {
                // Two independent local orders can share an older private
                // snapshot. Only a balanced pair at the proven opening can
                // join as a zero-change group. Keep both real identities.
                if let Some((other, index)) = private_openings.remove(&key.time)
                    && other != key.oid
                    && trades[index] == (start, -key.signed())
                {
                    trades[index] = (start, Decimal::ZERO);
                } else {
                    private_openings.insert(key.time, (key.oid, trades.len()));
                    trades.push((start, key.signed()));
                }
            } else if since.is_some_and(|time| key.time >= time)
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
        // The first remaining group must start at the certified prefix
        // endpoint, including on an external-only book or a closed cycle.
        let mut expected = through.map(|_| opening.map_or(ordinary.archived_net, |s| s.net));
        // Each checkpoint belongs at the join between two steps, or
        // at the opening/end of the path. Test every join before allowing
        // credit, including when history starts before the first submit.
        let mut pending = submissions
            .iter()
            .skip(usize::from(opening.is_some()))
            .peekable();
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
        let mut previous_ms = through.unwrap_or_default();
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

    pub(super) fn complete_replay<'a>(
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
