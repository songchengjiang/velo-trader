// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! Reconstruct only a complete, isolated opening from flat. Order and fill
//! reports enter the execution engine together before position reconciliation.

use anyhow::{Context, ensure};
use nautilus_model::{
    enums::OrderSide,
    instruments::Instrument,
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport},
};
use rust_decimal::Decimal;

use super::{AHashSet, HyperliquidHttpClient, HyperliquidProductType};
use crate::{
    common::{
        enums::{HyperliquidInfoRequestType, HyperliquidSide},
        fills::FillBatch,
    },
    http::query::{InfoRequest, InfoRequestParams, OpenOrdersParams},
    websocket::{
        handler::{is_verified_opening_twap_slice, opening_twap_order},
        messages::WsTwapSliceFillData,
        parse::parse_ws_fill_report,
    },
};

type Opening = (OrderStatusReport, Vec<FillReport>);

impl HyperliquidHttpClient {
    pub(crate) async fn startup_twap_openings(
        &self,
        user: &str,
        snapshot: &crate::velo::AccountSnapshot,
    ) -> anyhow::Result<Vec<Opening>> {
        let mass = &snapshot.mass;
        let mut reports = Vec::new();
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::UserTwapSliceFills,
            params: InfoRequestParams::OpenOrders(OpenOrdersParams {
                user: user.to_owned(),
                dex: None,
            }),
        };
        let rows: Vec<WsTwapSliceFillData> =
            serde_json::from_value(self.send_info_request_raw(&request).await?)?;
        let positions = mass.position_reports();
        let capped = rows.len() >= super::HYPERLIQUID_RECENT_HISTORY_LIMIT;
        let mut markets = std::collections::BTreeMap::<_, Vec<_>>::new();
        let mut oldest = u64::MAX;
        for row in rows {
            oldest = oldest.min(row.fill.time);
            markets.entry(row.fill.coin).or_default().push(row);
        }
        for (coin, mut slices) in markets {
            let Some(inst) =
                self.get_or_create_instrument(&coin, Some(HyperliquidProductType::Perp))
            else {
                continue;
            };
            if !positions.contains_key(&inst.id()) {
                continue;
            }
            // An execution newer than this market's exchange image cannot
            // explain it, even if its quantity and price match exactly.
            let Some(&cut) = snapshot.liquidation_times_ns.get(&inst.id()) else {
                continue;
            };
            if slices.iter().any(|r| r.fill.time > cut / 1_000_000) {
                continue;
            }
            // Never backfill an older lifecycle just because its size matches.
            slices.sort_by_key(|r| (r.fill.time, r.fill.start_position.abs()));
            let Some(start) = slices.iter().rposition(|r| r.fill.start_position.is_zero()) else {
                continue;
            };
            let from = slices[start].fill.time;
            if from == 0
                || (start != 0 && slices[start - 1].fill.time == from)
                || (capped && oldest >= from)
            {
                continue;
            }
            // The ordinary endpoint can reveal a close/reopen which is
            // invisible to the TWAP history. Ambiguity keeps the fallback.
            let raw = self
                .send_info_request_raw(&InfoRequest::user_fills_by_time(user, from, None))
                .await?;
            let ordinary = raw.as_array().context("Invalid ordinary fill window")?;
            if ordinary.len() >= super::HYPERLIQUID_RECENT_HISTORY_LIMIT
                || ordinary
                    .iter()
                    .any(|f| f["coin"].as_str().is_none_or(|s| s == coin.as_str()))
            {
                continue;
            }
            reports.extend(self.twap_opening_reports(mass, &slices[start..])?);
        }
        Ok(reports)
    }

    /// Prepare real, account-scoped opening executions only. The caller must
    /// establish a flat starting cache and an uninterrupted history window.
    ///
    /// # Errors
    /// Returns an error on invalid native identity or report delivery failure.
    pub fn twap_opening_reports(
        &self,
        mass: &ExecutionMassStatus,
        slices: &[WsTwapSliceFillData],
    ) -> anyhow::Result<Vec<Opening>> {
        let Some(first) = slices.first() else {
            return Ok(Vec::new());
        };
        let coin = first.fill.coin;
        let Some(inst) = self.get_or_create_instrument(&coin, Some(HyperliquidProductType::Perp))
        else {
            return Ok(Vec::new());
        };
        let positions = mass.position_reports();
        let Some([position]) = positions.get(&inst.id()).map(Vec::as_slice) else {
            return Ok(Vec::new());
        };
        ensure!(
            self.account_id == Some(mass.account_id)
                && position.account_id == mass.account_id
                && inst.id().venue == mass.venue,
            "Foreign TWAP opening"
        );
        let mut ordered: Vec<_> = slices.iter().collect();
        ordered.sort_by_key(|r| (r.fill.time, r.fill.start_position.abs()));
        let mut net = Decimal::ZERO;
        let mut value = Decimal::ZERO;
        let mut batch = FillBatch::default();
        let mut trades = AHashSet::new();
        let orders = mass.order_reports();
        let existing = mass.fill_reports();
        for r in ordered {
            let f = &r.fill;
            if r.twap_id == 0
                || r.twap_id != first.twap_id
                || f.coin != coin
                || f.side != first.fill.side
                || f.start_position != net
                || f.time == 0
                || f.time.checked_mul(1_000_000).is_none()
                || f.tid == 0
                || f.oid == 0
                || f.px <= Decimal::ZERO
                || !is_verified_opening_twap_slice(f)
            {
                return Ok(Vec::new());
            }
            let report = parse_ws_fill_report(f, &inst, mass.account_id, mass.ts_init)?;
            if orders.contains_key(&report.venue_order_id)
                || existing.contains_key(&report.venue_order_id)
                || report.last_qty.as_decimal() != f.sz
                || report.last_px.as_decimal() != f.px
                || !trades.insert(report.trade_id)
            {
                return Ok(Vec::new());
            }
            net = net
                .checked_add(if f.side == HyperliquidSide::Buy {
                    f.sz
                } else {
                    -f.sz
                })
                .context("TWAP opening quantity overflow")?;
            value =
                f.sz.checked_mul(f.px)
                    .and_then(|v| value.checked_add(v))
                    .context("TWAP opening cost overflow")?;
            batch.ws_with_parent(f, Some(r.twap_id), true, report, inst.size_precision());
        }
        if net.is_zero()
            || net != position.signed_decimal_qty
            || position.avg_px_open.is_none()
            || value.checked_div(net.abs()) != position.avg_px_open
        {
            return Ok(Vec::new());
        }
        let (fills, complete) = self.fill_ids.resolve_with_proof(batch);
        if !complete || fills.len() != slices.len() {
            return Ok(Vec::new());
        }
        let mut groups = std::collections::BTreeMap::<_, Vec<_>>::new();
        trades.clear();
        for (fill, opening) in fills {
            if !opening
                || !trades.insert(fill.trade_id)
                || (fill.order_side == OrderSide::Buy) != net.is_sign_positive()
            {
                return Ok(Vec::new());
            }
            groups.entry(fill.venue_order_id).or_default().push(fill);
        }
        let reports: Option<Vec<_>> = groups.values().map(|g| opening_twap_order(g)).collect();
        let Some(reports) = reports else {
            return Ok(Vec::new());
        };
        Ok(reports.into_iter().zip(groups.into_values()).collect())
    }

    /// Deliver verified native children on the node thread using the same
    /// synchronous bundled report endpoint as the live execution runner.
    /// The mass-status manager constructs a provisional fill for an unknown
    /// external order before replacing it with any real fills (0.69.0).
    ///
    /// # Errors
    /// Returns an error if a trade is already dispatched or its binding expired.
    pub fn deliver_twap_openings(&self, reports: Vec<Opening>) -> anyhow::Result<()> {
        for (order, fills) in reports {
            for fill in &fills {
                ensure!(
                    self.fill_ids.handoff(fill, false)?,
                    "TWAP opening already delivered"
                );
            }
            nautilus_live::runner::AsyncRunner::handle_exec_report(
                nautilus_common::messages::ExecutionReport::OrderWithFills(Box::new(order), fills),
            );
        }
        Ok(())
    }
}
