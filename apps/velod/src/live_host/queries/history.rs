//! Direct history can contain more than one observation of an order. Keep
//! evidence scoped to one account, canonical instrument, OID and lifetime.
use super::*;

pub(super) struct OrderView {
    pub report: OrderStatusReport,
    pub limits: Vec<(u64, Price)>,
    pub activation: Option<u64>,
    pub unique_lifetime: bool,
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

impl LiveNodeContext {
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
            let mut end = group[0].ts_last;
            let mut closed = false;
            for index in 0..group.len() {
                if closed && group[index].ts_accepted > end {
                    views.push(self.select_order(&mut group[start..index], false)?);
                    start = index;
                    closed = false;
                }
                let row = &group[index];
                end = end.max(row.ts_last);
                closed |= row.order_status.is_closed();
            }
            views.push(self.select_order(&mut group[start..], start == 0)?);
        }
        Ok(views)
    }

    fn select_order(
        &self,
        rows: &mut [OrderStatusReport],
        unique_lifetime: bool,
    ) -> Result<OrderView, CommandError> {
        rows.sort_by_key(|r| (r.ts_last, priority(r.order_status), r.client_order_id));
        let mut limits = Vec::new();
        let mut observed = None;
        let mut activation = None;
        let ioc = rows
            .iter()
            .any(|r| r.reduce_only && r.time_in_force == TimeInForce::Ioc);
        if ioc {
            let last = rows.last().unwrap();
            let oid = last.venue_order_id;
            let local = if unique_lifetime && rows.len() > 1 {
                self.bound_report(last.instrument_id, oid, None, last.order_side)
                    .and_then(|r| r.client_order_id)
            } else {
                None
            };
            let mut closed = None;
            let mut previous = None;
            let mut template = None;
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
        if ioc {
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
            unique_lifetime,
        })
    }
}
