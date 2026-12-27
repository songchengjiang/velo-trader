// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! Reconstruct only a complete, isolated opening from flat. Order and fill
//! reports enter the execution engine together before position reconciliation.

use std::collections::HashMap;

use anyhow::{Context, ensure};
use nautilus_model::{
    enums::OrderSide,
    instruments::Instrument,
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport},
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::{AHashSet, HyperliquidHttpClient, HyperliquidProductType};
use crate::{
    common::{
        enums::{HyperliquidInfoRequestType, HyperliquidSide},
        fills::FillBatch,
    },
    http::{
        error::Error,
        query::{InfoRequest, InfoRequestParams, OpenOrdersParams},
    },
    velo::StartupTwapEvidence,
    websocket::{
        handler::{is_verified_opening_twap_slice, opening_twap_order},
        messages::WsTwapSliceFillData,
        parse::parse_ws_fill_report,
    },
};

type Opening = (OrderStatusReport, Vec<FillReport>);

pub const FILL_HISTORY_LIMIT: usize = 10_000;
const FILL_PAGE_SIZE: usize = super::HYPERLIQUID_RECENT_HISTORY_LIMIT;
const MAX_FILL_PAGES: usize = 10;

impl HyperliquidHttpClient {
    /// Inclusive account window, shared by opening reconstruction and host verification.
    /// Defer the entire last millisecond of a full page and require it to reappear.
    ///
    /// # Errors
    /// Rejects invalid, non-advancing or potentially truncated windows.
    pub async fn cold_fill_rows(
        &self,
        user: &str,
        min_start: u64,
        end: Option<u64>,
    ) -> Result<Vec<Value>, Error> {
        let gap = |from, reason: &str| {
            let end = end.map_or_else(|| "latest".to_owned(), |ms| ms.to_string());
            Error::decode(format!(
                "TWAP fill gap in userFillsByTime [{from}, {end}] ms: {reason}"
            ))
        };
        if min_start == 0 || end.is_some_and(|ms| ms < min_start) {
            return Err(gap(min_start, "invalid time range"));
        }
        let mut cursor = min_start;
        let mut rows = Vec::new();
        let mut boundary = HashMap::<Value, usize>::new();
        for _ in 0..MAX_FILL_PAGES {
            // Never aggregate: the boundary is a multiset of exact wire rows.
            let request = InfoRequest::user_fills_by_time(user, cursor, end);
            let response = self.send_info_request_raw(&request).await?;
            let Value::Array(page) = response else {
                return Err(gap(cursor, "malformed page"));
            };
            if page.len() > FILL_PAGE_SIZE {
                return Err(gap(cursor, "oversized page"));
            }
            let full = page.len() == FILL_PAGE_SIZE;
            let mut last = cursor;
            for row in &page {
                let time = row["time"]
                    .as_u64()
                    .filter(|&t| t >= cursor && end.is_none_or(|ms| t <= ms))
                    .ok_or_else(|| gap(cursor, "invalid or out-of-range time"))?;
                last = last.max(time);
                if time == cursor
                    && let Some(count) = boundary.get_mut(row)
                {
                    *count = count.saturating_sub(1);
                }
            }
            if boundary.values().any(|&count| count != 0) || (full && last == cursor) {
                return Err(gap(cursor, "truncated or inconsistent page boundary"));
            }
            boundary.clear();
            for row in page {
                let time = row["time"].as_u64().expect("checked timestamp");
                if full && time == last {
                    *boundary.entry(row).or_default() += 1;
                    continue;
                }
                rows.push(row);
                if rows.len() >= FILL_HISTORY_LIMIT {
                    return Err(gap(
                        min_start,
                        "account history may be truncated at 10000 fills",
                    ));
                }
            }
            if !full {
                return Ok(rows);
            }
            cursor = last;
        }
        Err(gap(cursor, "truncated at page limit"))
    }

    pub(crate) async fn startup_twap_openings(
        &self,
        user: &str,
        snapshot: &crate::velo::AccountSnapshot,
        generation: u64,
        private_revision: u64,
    ) -> anyhow::Result<(Vec<Opening>, Option<StartupTwapEvidence>)> {
        let mass = &snapshot.mass;
        let mut reports = Vec::new();
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::UserTwapSliceFills,
            params: InfoRequestParams::OpenOrders(OpenOrdersParams {
                user: user.to_owned(),
                dex: None,
            }),
        };
        // Fence the earlier of the two requests, not the end of pagination.
        let fetched_at_ms = self.clock.get_time_ms();
        let slices_raw = self.send_info_request_raw(&request).await?;
        let rows: Vec<WsTwapSliceFillData> = serde_json::from_value(slices_raw.clone())?;
        let mut evidence = StartupTwapEvidence {
            generation,
            private_revision,
            fetched_at_ms,
            slices_raw,
            fills_from_ms: None,
            fills_through_ms: None,
            fills_raw: None,
        };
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
            if oldest == 0 {
                continue;
            }
            if evidence.fills_raw.is_none() {
                match self.cold_fill_rows(user, oldest, None).await {
                    Ok(rows) => {
                        evidence.fills_from_ms = Some(oldest);
                        evidence.fills_raw = Some(rows);
                    }
                    Err(error) => {
                        log::warn!("Cannot verify ordinary executions during startup: {error}");
                        break;
                    }
                }
            }
            if evidence.fills_raw.as_ref().is_some_and(|rows| {
                rows.iter().any(|row| {
                    row["time"].as_u64().is_none_or(|ms| ms >= from)
                        && row["coin"].as_str().is_none_or(|s| s == coin.as_str())
                })
            }) {
                continue;
            }
            match self.twap_opening_reports(mass, &slices[start..]) {
                Ok(opening) => reports.extend(opening),
                Err(error) => log::warn!("Cannot reconstruct startup TWAP for {coin}: {error:#}"),
            }
        }
        Ok((reports, Some(evidence)))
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
