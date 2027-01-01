use super::*;
use nautilus_common::msgbus::{self, MessagingSwitchboard, switchboard};
use nautilus_execution::reconciliation::generate_reconciliation_order_snapshot_events;
use nautilus_model::position::PositionReplayEvent;

fn matches_resting_report(order: &OrderAny, report: &OrderStatusReport) -> bool {
    order.instrument_id() == report.instrument_id
        && order.account_id() == Some(report.account_id)
        && order.venue_order_id() == Some(report.venue_order_id)
        && report
            .client_order_id
            .is_none_or(|cid| order.client_order_id() == cid)
        && report.order_side == Some(order.order_side())
        && report.quantity == order.quantity()
        && !report.order_status.is_closed()
}

impl LiveNodeContext {
    // The execution engine projects snapshot-covered private fills without a
    // position leg, but its generic void path always requires that leg. Apply
    // the corresponding order-only corrections before native mass reconciliation.
    pub(in crate::live_host) fn project_covered_voids(
        &self,
        mass: &ExecutionMassStatus,
    ) -> anyhow::Result<()> {
        if self.execution.twaps.borrow().projections.is_empty() {
            return Ok(());
        }
        let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        else {
            return Ok(());
        };
        let fills = mass.fill_reports();
        for report in mass.order_reports().into_values() {
            if report.account_id != self.account_id || fills.contains_key(&report.venue_order_id) {
                continue;
            }
            let corrections = self.execution.twaps.borrow().covered_projection_voids(
                &self.node.cache.borrow(),
                &report,
                |fill| {
                    handle
                        .native_fill_identity(fill)
                        .is_some_and(|(tid, _)| tid != 0)
                },
                |fill| snapshot_covered(&self.node.cache.borrow(), fill),
            );
            let Some(corrections) = corrections else {
                continue;
            };
            for event in corrections {
                self.node.cache.borrow_mut().update_order(&event)?;
                msgbus::send_order_event(
                    MessagingSwitchboard::portfolio_update_order(),
                    event.clone(),
                );
                msgbus::publish_order_event(
                    switchboard::get_event_order_topic(event.strategy_id()),
                    &event,
                );
                msgbus::publish_order_event(
                    switchboard::get_order_fill_voided_topic(event.instrument_id()),
                    &event,
                );
            }
        }
        Ok(())
    }
}

// A late private report covered by a synthetic position repair was applied
// only to its order. Never reverse an execution with real position fragments.
fn snapshot_covered(cache: &Cache, fill: &OrderFilled) -> bool {
    let mut covered = false;
    for position in cache.positions_refs(
        None,
        Some(&fill.instrument_id),
        None,
        Some(&fill.account_id),
        None,
    ) {
        if position.trade_ids.contains(&fill.trade_id)
            || position.replay_events.iter().any(|event| {
                matches!(event,
                PositionReplayEvent::Filled(f) if f.trade_id == fill.trade_id
                    || f.causation_id == Some(fill.event_id))
            })
        {
            return false;
        }
        covered |= position.events.iter().any(|f| {
            fill.ts_event < f.ts_event
                && f.ts_init <= fill.ts_init
                && cache
                    .order(&f.client_order_id)
                    .is_some_and(|order| is_reconciliation_order(&order))
        });
    }
    covered
}

// A resting partial projects quantity onto the order, not onto a
// position. If a delayed private fill duplicates that quantity, Nautilus
// reverses the latest fill first. Keep its identity as evidence for the
// projection without reapplying the trade or changing the native void.
pub(super) struct RestingProjection {
    pub(super) instrument: InstrumentId,
    cumulative: Decimal,
    reports: HashSet<UUID4>,
}

impl TwapBook {
    // A venue order ID can be reused. Retain by event ID, including the
    // causal proof of an identity substitution still in the cache.
    pub(super) fn prune_projections(&mut self, cache: &Cache, certified: &HashSet<InstrumentId>) {
        if self.projections.is_empty() || certified.is_empty() {
            return;
        }
        let mut keep = HashSet::new();
        for order in cache.orders_refs(None, None, None, None, None) {
            if !certified.contains(&order.instrument_id()) {
                continue;
            }
            if order.is_open() {
                for event in order.events() {
                    if let OrderEventAny::Filled(fill) = event {
                        keep.insert(fill.event_id);
                    }
                }
            } else {
                // For retention only, keep complete compensations even if
                // native identity is temporarily unavailable at reconnect.
                // ordinary_fills still requires a real native boundary.
                keep.extend(self.projection_identities(&order, |_| true));
            }
        }
        self.projections
            .retain(|id, p| !certified.contains(&p.instrument) || keep.contains(id));
        self.projections.shrink_to_fit();
    }

    pub(in crate::live_host) fn record_projection(
        &mut self,
        fill: &OrderFilled,
        report: &OrderStatusReport,
    ) {
        self.projections.insert(
            fill.event_id,
            RestingProjection {
                instrument: fill.instrument_id,
                cumulative: report.filled_qty.as_decimal(),
                reports: HashSet::new(),
            },
        );
    }

    pub(in crate::live_host) fn record_projection_reports(
        &mut self,
        cache: &Cache,
        mass: &ExecutionMassStatus,
    ) {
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
            if !matches_resting_report(&order, &report) || report.filled_qty != order.filled_qty() {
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

    // Ask Nautilus for the authoritative correction. Only project a complete
    // identity substitution, proven against this report on a disposable copy.
    // All other corrections still go through the engine's position accounting.
    pub(super) fn covered_projection_voids(
        &self,
        cache: &Cache,
        report: &OrderStatusReport,
        is_native: impl Fn(&OrderFilled) -> bool,
        is_covered: impl Fn(&OrderFilled) -> bool,
    ) -> Option<Vec<OrderEventAny>> {
        if self.projections.is_empty() || report.filled_qty.is_zero() {
            return None;
        }
        let order = cache.order(cache.client_order_id(&report.venue_order_id)?)?;
        if order.filled_qty() <= report.filled_qty
            || !matches_resting_report(&order, report)
            || order.is_reduce_only() != report.reduce_only
            || order.price() != report.price
            || order.trigger_price() != report.trigger_price
        {
            return None;
        }
        let corrections = generate_reconciliation_order_snapshot_events(
            &order,
            report,
            cache.instrument(&report.instrument_id),
            report.ts_init,
        );
        let mut projected = order.clone();
        let mut sources = Vec::new();
        for event in &corrections {
            let OrderEventAny::FillVoided(void) = event else {
                return None;
            };
            let fill = order.events().into_iter().find_map(|e| match e {
                OrderEventAny::Filled(f) if f.trade_id == void.trade_id => Some(f),
                _ => None,
            })?;
            if !fill.reconciliation || !is_native(fill) || !is_covered(fill) {
                return None;
            }
            sources.push(fill.event_id);
            projected.apply(event.clone()).ok()?;
        }
        if projected.filled_qty() != report.filled_qty || !projected.is_open() {
            return None;
        }
        let proven = self.projection_identities_at(&projected, is_native, Some(report));
        sources
            .iter()
            .all(|id| proven.contains(id))
            .then_some(corrections)
    }

    pub(super) fn projection_identities(
        &self,
        order: &OrderAny,
        is_native: impl Fn(&OrderFilled) -> bool,
    ) -> HashSet<UUID4> {
        self.projection_identities_at(order, is_native, None)
    }

    fn projection_identities_at(
        &self,
        order: &OrderAny,
        is_native: impl Fn(&OrderFilled) -> bool,
        candidate: Option<&OrderStatusReport>,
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
                            v.causation_id.is_some_and(|id| {
                                p.reports.contains(&id)
                                    || candidate.is_some_and(|r| {
                                        r.report_id == id
                                            && r.filled_qty.as_decimal() == p.cumulative
                                    })
                            })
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
