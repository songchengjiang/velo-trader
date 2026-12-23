//! Incremental projection after Nautilus commits an execution.
use super::*;

impl VeloRiskGuard {
    /// Nautilus has committed both the order and its position before publishing
    /// OrderFilled. Refresh this instrument only, including zero after a close.
    /// A duplicate notification therefore cannot add the fill a second time.
    pub fn on_cached_fill(&self, cache: &Cache, fill: &OrderFilled) {
        self.project_fill(cache, fill, false, None, None);
    }

    /// True if a new halt or an unprojected execution needs host attention.
    pub fn on_live_fill(&self, cache: &Cache, fill: &OrderFilled) -> bool {
        self.on_live_fill_with_quote(cache, fill, None)
    }

    /// The host supplies a fresh top from the current feed connection. When
    /// flat, market callbacks have no position to mark before the first fill.
    pub fn on_live_fill_with_quote(
        &self,
        cache: &Cache,
        fill: &OrderFilled,
        quote: Option<&QuoteTick>,
    ) -> bool {
        self.project_fill(cache, fill, true, quote, None)
    }

    /// The execution host can prove which reconciliation fills were
    /// inferred. Callers without that proof retain the conservative path.
    pub fn on_fill_with_reports(
        &self,
        cache: &Cache,
        fill: &OrderFilled,
        live: bool,
        quote: Option<&QuoteTick>,
        inferred_ids: fn(&OrderAny) -> anyhow::Result<Vec<TradeId>>,
    ) -> bool {
        self.project_fill(cache, fill, live, quote, Some(inferred_ids))
    }

    fn project_fill(
        &self,
        cache: &Cache,
        fill: &OrderFilled,
        live: bool,
        quote: Option<&QuoteTick>,
        inferred_ids: Option<InferredIds>,
    ) -> bool {
        let id = fill.instrument_id;
        let cid = &fill.client_order_id;
        // The host's native inference query can inspect the order history.
        // Run it outside the guard. The callback holds an immutable Cache.
        let local = ExposureView::local_execution(cache, fill);
        let earlier = !local && ExposureView::earlier_partial(cache, fill);
        let inferred = ExposureView::inferred(cache, fill, inferred_ids, local || earlier);
        let reported = inferred == Some(false);
        let local_report = reported && local;
        let triggered = cache
            .order(cid)
            .and_then(|order| OpenOrderSnapshot::triggered_limit(&order));
        let mut inner = self.inner.lock().unwrap();
        let first = inner
            .ledger
            .observe_execution(cache, fill, reported, earlier);
        let day = fill.ts_event.as_millis() / 1000 / SECS_PER_DAY;
        let sid = fill.strategy_id;
        let key = ExposureView::execution_id(fill);
        let proven = (local || earlier) && (!fill.reconciliation || reported);
        let late = first && inner.ledger.before_reset(day);
        if late {
            self.review_late_trade(&mut inner, cache, fill);
        }
        if fill.reconciliation
            && !reported
            && (inner.ledger.batches.contains_key(&(sid, id))
                || matches!(
                    inner.ledger.executions.get(&key),
                    Some(ExecutionStatus::Published(..))
                ))
        {
            if self.unverified_strategy_pnl(&mut inner, sid) {
                self.checkpoint_changed(&mut inner);
            }
            return self.require_fill_verification(&mut inner);
        }
        if proven
            && let Some(p) = fill
                .position_id
                .as_ref()
                .and_then(|pid| cache.position(pid))
                .or_else(|| cache.position_for_order_ref(cid))
            && p.account_id == fill.account_id
            && p.instrument_id == id
            && p.strategy_id == sid
        {
            let verifying = inner.reconcile_blocking;
            let view = &mut inner.ledger;
            if let Some(start) = view.gap(&p)
                && !p
                    .events
                    .last()
                    .is_some_and(|e| e.causation_id == Some(fill.event_id))
            {
                if first {
                    view.queue_review(fill, start);
                }
                if let Some(last) = p.events.last() {
                    view.queue_review(last, start);
                }
                inner.awaiting_equity = true;
                return self.require_fill_verification(&mut inner);
            }
            if let Some(ExecutionStatus::Published(px, n)) = view.executions.get(&key) {
                let px = *px;
                if earlier {
                    use nautilus_model::position::PositionReplayEvent::Filled;
                    let slot = n.checked_sub(1).and_then(|i| p.replay_events.get(i));
                    if view.day_utc_index.is_some_and(|current| day != current)
                        || !matches!(slot, Some(Filled(event)) if event == fill)
                    {
                        // The account already includes this fill. An out-of-order
                        // prior day cannot safely amend its strategy basis.
                        view.queue_review(fill, day);
                        view.mark_valued(fill);
                        inner.awaiting_equity = true;
                        return self.require_fill_verification(&mut inner);
                    }
                }
                view.mark_valued(fill);
                if let Some(v) = view.value_fill(
                    cache,
                    fill,
                    ExposureView::signed_size(fill),
                    px,
                    fill.last_px.as_decimal(),
                ) {
                    self.strategy_fill(&mut inner, fill, v, reported);
                }
                return inner.strategy_paused(sid.as_str());
            }
            if earlier && first {
                view.queue_review(fill, day);
                inner.awaiting_equity = true;
                return self.require_fill_verification(&mut inner);
            }
            if let Some(cursor) = view.cursors.get(&p.id) {
                let n = p.replay_events.len();
                if cursor.reviewed
                    && n == cursor.len
                    && p.trade_ids.contains(&fill.trade_id)
                    && !late
                {
                    view.mark_valued(fill);
                    return false;
                }
                // A settled report can replay after the next partial has
                // reached Cache, even while connected. Leave its delta
                // for the outstanding callback.
                if !first
                    && view.valued(fill)
                    && cursor.len + 1 == n
                    && ((verifying && view.day_utc_index == Some(day)) || (earlier && reported))
                {
                    return false;
                }
            }
        }
        let verify_fill = live && !inner.recovering() && (!fill.reconciliation || local_report);
        let check_recovery =
            inner.reconcile_blocking || (inner.awaiting_equity && inner.ledger.pending_reset());
        let separate = if first
            && ExposureView::local_execution(cache, fill)
            && matches!(
                cache.instrument(&id),
                Some(InstrumentAny::CryptoPerpetual(_))
            )
            && let Some(reset) = inner.ledger.reset.as_mut()
            && day == reset.reset_day
            && let Some(trades) = reset.affected.get_mut(&(fill.strategy_id, id))
        {
            let size = ExposureView::signed_size(fill);
            trades.quantity += size;
            trades.proceeds -= size * fill.last_px.as_decimal();
            // A net-zero set of today's trades has a known result at any
            // mark. Otherwise wait for publication to value its exposure.
            let fee = valuation::execution_fee(fill);
            let realized = if trades.quantity.is_zero() {
                std::mem::take(&mut trades.proceeds) - fee
            } else if trades.reference.is_none() {
                -fee
            } else {
                // Do not turn an isolated fee on disputed inventory into
                // a permanent loss before its trade can be valued.
                trades.proceeds -= fee;
                Decimal::ZERO
            };
            self.strategy_fill(
                &mut inner,
                fill,
                valuation::FillValuation {
                    day,
                    daily_pnl: realized,
                    closing_pnl: Decimal::ZERO,
                },
                reported,
            );
            true
        } else {
            false
        };

        let mut unverified = Vec::new();
        let view = &mut inner.ledger;
        let mut net = Decimal::ZERO;
        let mut owned = HashMap::new();
        let mut proof = view.owners.remove(&id).unwrap_or_default();
        let mut current = HashMap::new();
        for p in cache.positions_open_refs(None, Some(&id), None, Some(&fill.account_id), None) {
            let qty = p.signed_decimal_qty();
            net += qty;
            let mut owner = proof.remove(&p.id).unwrap_or_default();
            if owner.verify(cache, &p, false) {
                *owned.entry(p.strategy_id).or_insert(Decimal::ZERO) += qty;
            }
            current.insert(p.id, owner);
        }
        if !current.is_empty() {
            view.owners.insert(id, current);
        }
        let previous_net = view.net_position_qty.get(&id).copied().unwrap_or_default();
        let change = net - previous_net;
        if verify_fill
            && (change.abs() != fill.last_qty.as_decimal()
                || (change > Decimal::ZERO) != (fill.order_side == OrderSide::Buy))
        {
            // A repeated callback has no net movement, but the position (even
            // after a close) already contains its trade. A Filled order alone
            // proves nothing when Nautilus failed to assign the position.
            let already_applied = change.is_zero()
                && fill
                    .position_id
                    .as_ref()
                    .and_then(|id| cache.position(id))
                    .or_else(|| cache.position_for_order_ref(cid))
                    .is_some_and(|p| {
                        p.account_id == fill.account_id
                            && p.instrument_id == id
                            && (p.trade_ids.contains(&fill.trade_id)
                                || view.valued(fill)
                                || (!first && view.before_reset(day) && local))
                    });
            if !already_applied {
                inner.reconcile_blocking = true;
                inner.invalidate_openings();
                inner.close_opening_gates();
                self.publish_change();
                return true;
            }
        }
        let incremental = verify_fill && !change.is_zero();
        let check_execution = (verify_fill || check_recovery)
            && (!fill.reconciliation || local_report)
            && !change.is_zero()
            && matches!(
                cache.instrument(&id),
                Some(InstrumentAny::CryptoPerpetual(_))
            );
        // Equal signed quantities do not identify a trade. In particular a
        // replay during recovery can precede the real owner's callback.
        let missing_turnover = change.is_zero()
            && first
            && (verify_fill || check_recovery)
            && !view.pending_owner(cache, fill.strategy_id, fill)
            && matches!(
                cache.instrument(&id),
                Some(InstrumentAny::CryptoPerpetual(_))
            );
        if missing_turnover
            || (check_execution
                && (view.valued(fill)
                    || !view.confirms_execution(cache, fill, change, &owned, &proof)))
        {
            if missing_turnover {
                unverified.push(fill.strategy_id);
            }
            for (&sid, qty) in &owned {
                if view.strategy_pos_qty.get(&(sid, id)) != Some(qty) {
                    unverified.push(sid);
                }
            }
            if let Some(old) = view.holders.get(&id) {
                unverified.extend(old.iter().filter(|sid| !owned.contains_key(sid)).copied());
            }
            unverified.retain(|&sid| !view.pending_owner(cache, sid, fill));
            view.defer_change(id, proof);
            for sid in unverified {
                if self.unverified_strategy_pnl(&mut inner, sid) {
                    self.checkpoint_changed(&mut inner);
                }
            }
            return self.require_fill_verification(&mut inner);
        }
        // A proven manual execution releases its own order reservation,
        // but cannot establish the strategy basis of an inherited position.
        if check_execution
            && !fill.strategy_id.is_external()
            && view.unattributed.contains(&id)
            && !view.strategy_pos_qty.contains_key(&(fill.strategy_id, id))
            && !owned.contains_key(&fill.strategy_id)
        {
            unverified.push(fill.strategy_id);
        }
        // A new-day execution can remove the last holder before the
        // valuation step advances the day. Capture the old price first.
        if check_execution && view.day_utc_index.is_some_and(|d| day > d) {
            view.remember_close_before(day);
        }
        let mut next_day_top = None;
        let mut opening_price = fill.last_px.as_decimal();
        let value_execution = (!fill.reconciliation || (local_report && first))
            && (!check_execution || first || (view.reset.is_none() && !view.valued(fill)));
        let px = view.position_mark_px.get(&id).copied();
        let unpriced = px.is_none() && view.pending_reset() && view.before_reset(day);
        if incremental
            && let Some(q) = quote
            && q.instrument_id == id
            && q.ts_event.as_millis() >= view.verified_ms
            && q.bid_price.raw() > 0
            && q.ask_price >= q.bid_price
            && view
                .last_price_ns
                .get(&id)
                .is_none_or(|&ts| q.ts_event.as_u64() >= ts)
        {
            let mid = (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
            if q.ts_event.as_millis() / 1000 / SECS_PER_DAY > day {
                // A later top can also be the first new-day price for an
                // existing position. Never overwrite a mark on a tied stamp.
                if px.is_none() || view.last_price_ns.get(&id) != Some(&q.ts_event.as_u64()) {
                    next_day_top = Some((mid, q.ts_event.as_u64()));
                }
            } else if px.is_none() {
                view.last_price_ns.insert(id, q.ts_event.as_u64());
                opening_price = mid;
            }
        }
        let px = px.unwrap_or(opening_price);
        view.update_position_qty(id, net, px);
        if let Some(old) = view.holders.remove(&id) {
            for sid in old {
                // Nautilus can project an inferred fill before we receive
                // the final image. Do not lose the previous owner silently.
                if check_recovery {
                    let old_qty = view.strategy_pos_qty[&(sid, id)];
                    let new_qty = owned.get(&sid).copied().unwrap_or_default();
                    if new_qty != old_qty
                        && !((!fill.reconciliation || reported)
                            && view.pending_owner(cache, sid, fill))
                        && ((fill.reconciliation && !local_report)
                            || sid != fill.strategy_id
                            || new_qty - old_qty != change
                            || change.abs() != fill.last_qty.as_decimal()
                            || (change > Decimal::ZERO) != (fill.order_side == OrderSide::Buy)
                            || cache.order(cid).is_none_or(|o| {
                                !local_order(&o)
                                    || o.strategy_id() != sid
                                    || o.instrument_id() != id
                                    || o.account_id() != Some(fill.account_id)
                            }))
                    {
                        unverified.push(sid);
                    }
                }
                view.update_strategy_position_qty(sid, id, Decimal::ZERO, px);
            }
        }
        for (sid, qty) in owned {
            view.update_strategy_position_qty(sid, id, qty, px);
        }
        view.refresh_ownership(id);
        self.publish_change();
        self.signals.refresh_positions(view);
        for sid in unverified {
            if self.unverified_strategy_pnl(&mut inner, sid) {
                self.checkpoint_changed(&mut inner);
            }
        }
        if net != previous_net {
            inner.liquidation_quantity_changed(id, net);
        }
        let perpetual = (live || check_recovery || !inner.strategy_state.is_empty())
            && matches!(
                cache.instrument(&id),
                Some(InstrumentAny::CryptoPerpetual(_))
            );
        // An old opening price is not today's mark. Keep the exposure,
        // but wait for a verified price before measuring any movement.
        if unpriced {
            inner.ledger.position_mark_px.remove(&id);
        }
        let value = if perpetual && value_execution {
            inner
                .ledger
                .value_fill(cache, fill, change, px, opening_price)
        } else {
            None
        };
        // A single native inference advances the position sequence only.
        // It is not a reported trade and cannot settle strategy P&L.
        if (first || (local && inferred == Some(true)))
            && let Some(p) = fill
                .position_id
                .as_ref()
                .and_then(|pid| cache.position(pid))
                .or_else(|| cache.position_for_order_ref(cid))
            && (first
                || p.replay_events.len()
                    == inner.ledger.cursors.get(&p.id).map_or(1, |c| c.len + 1))
            && p.events
                .last()
                .is_some_and(|e| ExposureView::execution_id(e) == key)
        {
            inner.ledger.cursors.insert(
                p.id,
                NativeCursor {
                    len: p.replay_events.len(),
                    reviewed: false,
                },
            );
        }
        if value.is_some() {
            inner.ledger.mark_valued(fill);
            if !inner.ledger.owners.contains_key(&id) {
                inner.ledger.retire_close(fill);
            }
        }
        let mut recheck = false;
        let mut halted = if late {
            true
        } else if check_recovery && check_execution {
            value.is_some_and(|v| {
                self.revalue_recovery_fill(&mut inner, fill.ts_event.as_millis(), v)
            })
        } else {
            live && value
                .is_some_and(|v| self.revalue_live_fill(&mut inner, fill, change, v, &mut recheck))
        };
        let order = cache.order(cid).filter(|order| {
            order.account_id() == Some(fill.account_id) && order.instrument_id() == id
        });
        if let Some(order) = &order {
            self.record_decision(&mut inner, cid, false);
            if !separate
                && let Some(value) = value
                && (!value.closing_pnl.is_zero() || !inner.strategy_state.is_empty())
                && order.strategy_id() == fill.strategy_id
                && local_order(order)
            {
                self.strategy_fill(&mut inner, fill, value, reported && first);
            }
        }
        // Account exposure also changes for fills without a local order.
        if perpetual
            && (!recheck || inner.ledger.verified_ms == inner.ledger.account_sample_ms)
            && let Some((mid, ts)) = next_day_top
        {
            halted |= self.apply_price(&mut inner, id, mid, ts, false);
        }
        if recheck {
            halted |= self.require_fill_verification(&mut inner);
        }
        let Some(order) = order else {
            return halted;
        };
        let leaves = order.leaves_qty().as_decimal();
        let previous = inner
            .ledger
            .reserve
            .open_order_notional
            .get(cid)
            .map(|o| o.remaining_qty)
            .unwrap_or_default();
        Self::apply_remaining(
            &mut inner,
            cid,
            (previous - leaves).max(Decimal::ZERO),
            order.is_closed() || leaves.is_zero(),
        );
        // Only promote an existing hold. A late fill must not recreate a
        // released reservation. The cache supplies the authoritative leaves.
        if inner.ledger.reserve.open_order_notional.contains_key(cid)
            && let Some(snapshot) = triggered
        {
            self.promote_triggered(&mut inner, snapshot);
        }
        halted
    }

    // Offline reference used only by differential fixtures.
    #[cfg(test)]
    pub fn on_order_filled(
        &self,
        cid: &ClientOrderId,
        id: InstrumentId,
        side: OrderSide,
        fill_qty: Decimal,
        fill_px: Decimal,
        closed: bool,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let order_sid = inner
            .ledger
            .reserve
            .open_order_notional
            .get(cid)
            .and_then(|e| e.strategy_id);
        let signed = match side {
            OrderSide::Buy => fill_qty.abs(),
            OrderSide::Sell => -fill_qty.abs(),
        };
        if !signed.is_zero() {
            let prev = inner
                .ledger
                .net_position_qty
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO);
            inner.ledger.update_position_qty(id, prev + signed, fill_px);
            inner.liquidation_quantity_changed(id, prev + signed);
            if let Some(sid) = order_sid {
                let sp = inner
                    .ledger
                    .strategy_pos_qty
                    .get(&(sid, id))
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                inner
                    .ledger
                    .update_strategy_position_qty(sid, id, sp + signed, fill_px);
            }
            inner.ledger.refresh_ownership(id);
        }
        self.signals.refresh_positions(&inner.ledger);
        Self::apply_remaining(&mut inner, cid, fill_qty, closed);
    }
}
