use super::*;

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

    pub(super) fn projection_identities(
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
