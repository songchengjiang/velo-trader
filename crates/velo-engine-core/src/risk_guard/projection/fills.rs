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
        let mut inner = self.inner.lock().unwrap();
        let reported = ExposureView::reported(cache, fill, inferred_ids);
        // Record each proven identity before any early return. Several
        // executions may already be in Cache at the first notification.
        let first = inner.ledger.observe_execution(cache, fill, reported);
        let day = fill.ts_event.as_millis() / 1000 / SECS_PER_DAY;
        let late = first && inner.ledger.before_reset(day);
        let local_report = reported && ExposureView::local_execution(cache, fill);
        if late {
            self.review_late_trade(&mut inner, cache, fill);
        } else if first
            && (live || inner.recovering())
            && inner
                .ledger
                .reset
                .as_ref()
                .is_some_and(|r| r.reset_day == day)
            && ExposureView::local_execution(cache, fill)
        {
            self.review_predecessors(&mut inner, cache, fill, inferred_ids);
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
            if owner.verify(cache, &p) {
                *owned.entry(p.strategy_id).or_insert(Decimal::ZERO) += qty;
            }
            current.insert(p.id, owner);
        }
        if !current.is_empty() {
            view.owners.insert(id, current);
        }
        let previous_net = view.net_position_qty.get(&id).copied().unwrap_or_default();
        let change = net - previous_net;
        let batch = if (verify_fill || check_recovery)
            && (!fill.reconciliation || local_report)
            && matches!(
                cache.instrument(&id),
                Some(InstrumentAny::CryptoPerpetual(_))
            ) {
            view.execution_batch(cache, fill, &owned, change, inferred_ids)
        } else {
            None
        };
        // Even on a replay, only the unvalued suffix may be booked.
        // Without a matching prefix keep the ownership check below.
        let automatic = verify_fill && batch.is_some();
        if automatic {
            self.require_fill_verification(&mut inner);
        }
        let check_recovery = check_recovery || automatic;
        let view = &mut inner.ledger;
        if verify_fill
            && !automatic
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
                                || (view.valued(fill)
                                    && ExposureView::in_position_history(cache, fill))
                                || (!first
                                    && view.before_reset(day)
                                    && cache
                                        .order(cid)
                                        .is_some_and(|o| ExposureView::order_confirms(&o, fill))))
                    });
            if !already_applied {
                inner.reconcile_blocking = true;
                inner.invalidate_openings();
                inner.close_opening_gates();
                self.publish_change();
                return true;
            }
        }
        let incremental = verify_fill && (automatic || !change.is_zero());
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
        if batch.is_none()
            && (missing_turnover
                || (check_execution
                    && (view.valued(fill)
                        || !view.confirms_execution(cache, fill, change, &owned, &proof))))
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
        if batch.is_none() && check_execution && view.day_utc_index.is_some_and(|d| day > d) {
            view.remember_close_before(day);
        }
        let mut next_day_top = None;
        let mut opening_price = fill.last_px.as_decimal();
        // The callback need not be the first execution of a proven batch.
        if let Some(events) = &batch {
            opening_price = events[0].event.last_px.as_decimal();
        }
        let value_execution = (!fill.reconciliation || (local_report && first))
            && (!check_execution || first || (view.reset.is_none() && !view.valued(fill)));
        let px = view.position_mark_px.get(&id).copied();
        let unpriced = px.is_none() && view.pending_reset() && view.before_reset(day);
        if incremental
            && let Some(q) = quote
            && q.instrument_id == id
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
        let initial_mark = px.unwrap_or(opening_price);
        let px = batch
            .as_ref()
            .and_then(|legs| legs.last()?.reopened_at)
            .unwrap_or(initial_mark);
        view.update_position_qty(id, net, px);
        if let Some(old) = view.holders.remove(&id) {
            for sid in old {
                // Nautilus can project an inferred fill before we receive
                // the final image. Do not lose the previous owner silently.
                if check_recovery {
                    let old_qty = view.strategy_pos_qty[&(sid, id)];
                    let new_qty = owned.get(&sid).copied().unwrap_or_default();
                    if new_qty != old_qty
                        && batch.is_none()
                        && !((!fill.reconciliation || reported)
                            && view.pending_owner(cache, sid, fill))
                        && ((fill.reconciliation && !local_report)
                            || sid != fill.strategy_id
                            || new_qty - old_qty != change
                            || change.abs() != fill.last_qty.as_decimal()
                            || (change > Decimal::ZERO) != (fill.order_side == OrderSide::Buy)
                            || cache.order(cid).is_none_or(|o| {
                                o.init_event().reconciliation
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
        let mut batch_halt = automatic;
        if let Some(events) = &batch {
            for leg in events {
                let event = &leg.event;
                inner
                    .ledger
                    .observe_execution(cache, event, event.reconciliation);
                if !inner.ledger.valued(event)
                    && let Some(step) = inner.ledger.value_fill(
                        cache,
                        event,
                        ExposureView::signed_size(event),
                        leg.reopened_at.unwrap_or(initial_mark),
                        leg.reopened_at.unwrap_or(opening_price),
                    )
                {
                    inner.ledger.mark_valued(event);
                    batch_halt |=
                        self.revalue_recovery_fill(&mut inner, event.ts_event.as_millis(), step);
                    self.strategy_fill(&mut inner, event, step, event.reconciliation);
                    if leg.closes_market {
                        inner.ledger.retire_close(event);
                    }
                }
            }
        }
        let value = if batch.is_none() && perpetual && value_execution {
            inner
                .ledger
                .value_fill(cache, fill, change, px, opening_price)
        } else {
            None
        };
        if value.is_some() {
            inner.ledger.mark_valued(fill);
            if !inner.ledger.owners.contains_key(&id) {
                inner.ledger.retire_close(fill);
            }
        }
        let mut halted = if late || batch_halt {
            true
        } else if check_recovery && check_execution {
            value.is_some_and(|v| {
                self.revalue_recovery_fill(&mut inner, fill.ts_event.as_millis(), v)
            })
        } else {
            live && value.is_some_and(|v| self.revalue_live_fill(&mut inner, fill, change, v))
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
                && !order.init_event().reconciliation
            {
                self.strategy_fill(&mut inner, fill, value, reported && first);
            }
        }
        // Account exposure also changes for fills without a local order.
        if perpetual && let Some((mid, ts)) = next_day_top {
            halted |= self.apply_price(&mut inner, id, mid, ts, false);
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
            && let Some(snapshot) = OpenOrderSnapshot::triggered_limit(&order)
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
