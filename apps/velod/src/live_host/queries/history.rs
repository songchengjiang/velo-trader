//! Direct history can contain more than one observation of an order. Keep
//! evidence scoped to one account, canonical instrument, OID and lifetime.
use super::*;

pub(super) struct OrderView {
    pub report: OrderStatusReport,
    pub limits: Vec<(u64, Price)>,
    pub activation: Option<u64>,
    // The display timestamp may be a repeat, not a new execution window.
    pub closed_at: Option<u64>,
    pub next_acceptance: Option<u64>,
    pub binding: Option<OrderStatusReport>,
}

fn conflict(oid: VenueOrderId) -> CommandError {
    CommandError::new(
        "invalid_snapshot",
        format!("Contradictory order history for {oid}"),
    )
}

fn conditional(kind: OrderType) -> bool {
    matches!(
        kind,
        OrderType::StopLimit
            | OrderType::StopMarket
            | OrderType::LimitIfTouched
            | OrderType::MarketIfTouched
    )
}

fn priority(status: OrderStatus) -> u8 {
    match status {
        OrderStatus::Filled => 5,
        other if other.is_closed() => 4,
        OrderStatus::PartiallyFilled => 3,
        OrderStatus::Triggered => 2,
        _ => 1,
    }
}

impl OrderView {
    pub(super) fn alias(&self) -> Option<ClientOrderId> {
        self.binding.as_ref()?.client_order_id
    }

    pub(super) fn fill_alias(&self, fill: &FillReport) -> Option<ClientOrderId> {
        let cid = self.alias()?;
        let row = &self.report;
        let at = fill.ts_event.as_millis();
        if Some(fill.order_side) != row.order_side
            || at < row.ts_accepted.as_millis()
            || self.closed_at.is_some_and(|end| at > end)
            || self.activation.is_some_and(|start| at < start)
            || row.client_order_id.or(fill.client_order_id).is_none()
            || [row.client_order_id, fill.client_order_id]
                .into_iter()
                .flatten()
                .any(|id| !same_ioc_id(cid, id, Some(cid)))
        {
            return None;
        }
        Some(cid)
    }
}

impl LiveNodeContext {
    fn binding_fits(&self, local: &OrderStatusReport, rows: &[OrderStatusReport]) -> bool {
        // Replayed orders are initialized *now*. Their reconciliation
        // acceptance carries the actual venue timestamp. Using init_event
        // as the start would silently detach pre-restart executions.
        if let Some(cid) = local.client_order_id
            && let Some(order) = self.cache.borrow().order(&cid)
            // The execution adapter can synthesize a reconciliation
            // acceptance for a live WS acknowledgement too.
            && order.init_event().reconciliation
            && let Some(accepted) = order.events().iter().find_map(|event| match event {
                nautilus_model::events::OrderEventAny::Accepted(e)
                    if e.reconciliation && e.venue_order_id == local.venue_order_id =>
                {
                    Some(e.ts_event)
                }
                _ => None,
            })
        {
            return rows.iter().any(|r| r.ts_accepted == accepted);
        }
        // A live acknowledgement can carry a local timestamp. It can
        // veto a stale alias outside the adapter's reconnect disorder
        // allowance, never establish ownership or time an execution.
        const DISORDER_MS: u64 = 30_000;
        let first = rows[0].ts_accepted.as_millis();
        let end = rows
            .iter()
            .filter(|r| r.order_status.is_closed())
            .map(|r| r.ts_last.as_millis())
            .min();
        end.is_none_or(|t| t.saturating_add(DISORDER_MS) >= local.ts_accepted.as_millis())
            && (!local.order_status.is_closed()
                || first <= local.ts_last.as_millis().saturating_add(DISORDER_MS))
    }

    pub(super) fn order_views(
        &self,
        rows: Vec<OrderStatusReport>,
        scope: Option<InstrumentId>,
    ) -> Result<Vec<OrderView>, CommandError> {
        let mut groups = HashMap::new();
        for row in rows {
            self.check_account_row(row.account_id, row.instrument_id, scope)?;
            groups
                .entry((row.instrument_id, row.venue_order_id))
                .or_insert_with(Vec::new)
                .push(row);
        }
        let mut views = Vec::with_capacity(groups.len());
        for mut group in groups.into_values() {
            // A new acceptance strictly after a closed lifetime is a separate
            // order. A newer status timestamp alone never starts a lifetime.
            group.sort_by_key(|r| (r.ts_accepted, r.ts_last));
            let mut start = 0;
            let mut closed_at = None;
            let mut segments = Vec::new();
            for (index, row) in group.iter().enumerate() {
                if closed_at.is_some_and(|end| row.ts_accepted > end) {
                    segments.push(start..index);
                    start = index;
                    closed_at = None;
                }
                if row.order_status.is_closed() {
                    closed_at =
                        Some(closed_at.map_or(row.ts_last, |end: UnixNanos| end.min(row.ts_last)));
                }
            }
            segments.push(start..group.len());

            let first = &group[0];
            let candidate =
                self.bound_report(first.instrument_id, first.venue_order_id, None, None);
            let mut claimed = false;
            for range in &segments {
                let rows = &mut group[range.clone()];
                let binding = candidate.as_ref().filter(|local| {
                    let Some(cid) = local.client_order_id else {
                        return false;
                    };
                    let explicit = rows.iter().any(|r| {
                        r.client_order_id
                            .is_some_and(|id| same_ioc_id(cid, id, Some(cid)))
                    });
                    // With no parent ID only an explicit matching fill can
                    // establish the alias, and never across reused OIDs.
                    let absent = rows.iter().all(|r| r.client_order_id.is_none());
                    rows[0].order_side == local.order_side
                        && (explicit || (absent && segments.len() == 1))
                        && self.binding_fits(local, rows)
                });
                if binding.is_some() && claimed {
                    return Err(conflict(rows[0].venue_order_id));
                }
                claimed |= binding.is_some();
                let mut view = Self::select_order(rows, binding.cloned())?;
                view.next_acceptance = group.get(range.end).map(|r| r.ts_accepted.as_millis());
                views.push(view);
            }
        }
        Ok(views)
    }

    fn select_order(
        rows: &mut [OrderStatusReport],
        binding: Option<OrderStatusReport>,
    ) -> Result<OrderView, CommandError> {
        rows.sort_by_key(|r| (r.ts_last, priority(r.order_status), r.client_order_id));
        let mut limits = Vec::new();
        let mut observed = None;
        let mut activation = None;
        let local = binding.as_ref().and_then(|r| r.client_order_id);
        let ioc = rows
            .iter()
            .any(|r| r.reduce_only && r.time_in_force == TimeInForce::Ioc);
        let last = rows.last().unwrap();
        let oid = last.venue_order_id;
        if ioc || local.is_some() {
            for row in rows.iter() {
                if row.order_side != last.order_side || row.ts_accepted > row.ts_last {
                    return Err(conflict(oid));
                }
                if let Some(mut id) = row.client_order_id {
                    if let Some(cid) = local
                        && same_ioc_id(cid, id, local)
                    {
                        id = cid;
                    }
                    if !same_ioc_id(*observed.get_or_insert(id), id, local) {
                        return Err(conflict(oid));
                    }
                }
            }
        }
        if ioc {
            let mut closed = None;
            let mut previous = None;
            let mut template = None;
            for row in rows.iter() {
                // Only an observed activation links a trigger template to
                // another order type. A template can have no size or TIF.
                if conditional(row.order_type)
                    && !row.order_status.is_closed()
                    && last.order_status.is_closed()
                    && row.filled_qty.is_zero()
                {
                    if previous.is_some()
                        || closed.is_some()
                        || template
                            .replace(row.order_type)
                            .is_some_and(|kind| kind != row.order_type)
                    {
                        return Err(conflict(oid));
                    }
                    if row.order_status == OrderStatus::Triggered {
                        let at = row.ts_last.as_millis();
                        if activation.replace(at).is_some_and(|t| t != at) {
                            return Err(conflict(oid));
                        }
                    }
                    continue;
                }
                if let Some(kind) = template
                    && kind != row.order_type
                {
                    let execution = match kind {
                        OrderType::StopLimit | OrderType::LimitIfTouched => OrderType::Limit,
                        _ => OrderType::Market,
                    };
                    if activation.is_none() || execution != row.order_type {
                        return Err(conflict(oid));
                    }
                }
                if !row.reduce_only
                    || row.time_in_force != TimeInForce::Ioc
                    || row.order_type != last.order_type
                    || row.quantity != last.quantity
                    || row.filled_qty > last.filled_qty
                    || row.ts_accepted != last.ts_accepted
                {
                    return Err(conflict(oid));
                }
                let terminal = row.order_status.is_closed();
                if terminal {
                    let terms = (
                        row.order_status,
                        row.filled_qty,
                        row.price,
                        row.cancel_reason.as_ref(),
                    );
                    if closed.replace(terms).is_some_and(|prior| prior != terms) {
                        return Err(conflict(oid));
                    }
                } else if closed.is_some() {
                    return Err(conflict(oid));
                }
                if row.order_type == OrderType::Limit {
                    let price = row.price.ok_or_else(|| conflict(oid))?;
                    let at = row.ts_last.as_millis();
                    match limits.last() {
                        None => limits.push((row.ts_accepted.as_millis(), price)),
                        Some((_, old)) if *old != price => {
                            // A terminal assertion is not an amendment. Only
                            // an ordered live update can change the active limit.
                            if terminal
                                || !matches!(
                                    row.order_status,
                                    OrderStatus::Accepted | OrderStatus::PartiallyFilled
                                )
                                || previous == Some(at)
                            {
                                return Err(conflict(oid));
                            }
                            limits.push((at, price));
                        }
                        _ => {}
                    }
                }
                previous = Some(row.ts_last.as_millis());
            }
        }

        // Selection happens only after all observations have been checked.
        let mut report = rows
            .iter()
            .max_by_key(|r| (r.filled_qty, priority(r.order_status), r.ts_last))
            .unwrap()
            .clone();
        if ioc || local.is_some() {
            report.client_order_id = observed;
        }
        if conditional(report.order_type) {
            for row in rows
                .iter()
                .rev()
                .filter(|r| r.order_type == report.order_type)
            {
                report.trigger_price = report.trigger_price.or(row.trigger_price);
                report.trigger_type = report.trigger_type.or(row.trigger_type);
                if matches!(
                    report.order_type,
                    OrderType::StopLimit | OrderType::LimitIfTouched
                ) {
                    report.price = report.price.or(row.price);
                }
            }
        }
        Ok(OrderView {
            report,
            limits,
            activation,
            next_acceptance: None,
            closed_at: rows
                .iter()
                .filter(|r| r.order_status.is_closed())
                .map(|r| r.ts_last.as_millis())
                .min(),
            binding,
        })
    }
}
