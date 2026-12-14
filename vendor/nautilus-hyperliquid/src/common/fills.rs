// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Numeric fill identity shared by HTTP snapshots, order queries and the user stream.

use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use nautilus_common::cache::fifo::FifoCacheMap;
use nautilus_model::{
    identifiers::{AccountId, InstrumentId, TradeId, VenueOrderId},
    reports::FillReport,
};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use ustr::Ustr;

use super::enums::{HyperliquidFillDirection, HyperliquidSide};
use crate::{
    http::models::HyperliquidFill,
    websocket::{dispatch::DEDUP_CAPACITY, messages::WsFillData},
};

// Decimal::from_str can round a nonzero digit beyond the mantissa/scale limit.
pub(crate) fn exact_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    Decimal::from_str_exact(&String::deserialize(d)?).map_err(serde::de::Error::custom)
}

pub(crate) fn optional_decimal<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<Decimal>, D::Error> {
    Option::<String>::deserialize(d)?
        .as_deref()
        .map(Decimal::from_str_exact)
        .transpose()
        .map_err(serde::de::Error::custom)
}

// Same six fields as make_fill_trade_id. Decimal Eq and Hash ignore trailing
// zeros, without rounding. Neither tid nor a transaction hash identifies a split.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    account: AccountId,
    hash: String,
    oid: VenueOrderId,
    px: Decimal,
    sz: Decimal,
    time: u64,
    start: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Terms {
    instrument: InstrumentId,
    tid: u64,
    side: HyperliquidSide,
    dir: HyperliquidFillDirection,
    crossed: bool,
    fee: Decimal,
    token: Ustr,
    pnl: Decimal,
    builder_fee: Option<Decimal>,
}

#[derive(Debug, Clone)]
struct Binding {
    id: TradeId,
    terms: Terms,
    cloid: Option<String>,
}

#[derive(Default)]
pub(crate) struct FillBatch {
    rows: Vec<(Key, Binding, FillReport)>,
    invalid: AHashSet<VenueOrderId>,
}

// Both wire types expose the same economic fields. Retain the raw evidence
// until all rows in a response have been checked, before accepting any alias.
macro_rules! add_fill {
    ($method:ident, $raw:ty) => {
        pub(crate) fn $method(&mut self, fill: &$raw, report: FillReport, size_precision: u8) {
            if fill.sz <= Decimal::ZERO
                || fill.px <= Decimal::ZERO
                || fill.sz != report.last_qty.as_decimal()
                || fill.px != report.last_px.as_decimal()
                || fill.fee != report.commission.as_decimal()
                || fill.start_position.normalize().scale() > u32::from(size_precision)
            {
                self.invalid.insert(report.venue_order_id);
                return;
            }
            let key = Key {
                account: report.account_id,
                hash: fill.hash.clone(),
                oid: report.venue_order_id,
                px: fill.px,
                sz: fill.sz,
                time: fill.time,
                start: fill.start_position,
            };
            let binding = Binding {
                id: report.trade_id,
                terms: Terms {
                    instrument: report.instrument_id,
                    tid: fill.tid,
                    side: fill.side,
                    dir: fill.dir,
                    crossed: fill.crossed,
                    fee: fill.fee,
                    token: fill.fee_token,
                    pnl: fill.closed_pnl,
                    builder_fee: fill.builder_fee,
                },
                cloid: fill.cloid.as_deref().map(str::to_ascii_lowercase),
            };
            self.rows.push((key, binding, report));
        }
    };
}

impl FillBatch {
    add_fill!(http, HyperliquidFill);
    add_fill!(ws, WsFillData);

    pub(crate) fn reject(&mut self, oid: u64) {
        self.invalid.insert(VenueOrderId::new(oid.to_string()));
    }
}

type Recent = FifoCacheMap<Key, Binding, DEDUP_CAPACITY>;

/// Per-client FIFO, shared across reconnects. Never suppress a report just
/// because it was parsed before: a previous snapshot may not have been applied.
#[derive(Clone, Debug, Default)]
pub(crate) struct FillIds(Arc<Mutex<Option<Recent>>>);

impl FillIds {
    pub(crate) fn resolve(&self, batch: FillBatch) -> (Vec<FillReport>, bool) {
        let FillBatch { rows, mut invalid } = batch;
        if rows.is_empty() {
            return (Vec::new(), invalid.is_empty());
        }

        let mut guard = self.0.lock();
        let recent = guard.get_or_insert_with(Recent::new);
        let mut staged = AHashMap::new();
        let mut reports = Vec::with_capacity(rows.len());
        for (key, candidate, mut report) in rows {
            let bound = staged.entry(key.clone()).or_insert_with(|| {
                recent
                    .get(&key)
                    .cloned()
                    .unwrap_or_else(|| candidate.clone())
            });
            if bound.terms != candidate.terms
                || matches!((&bound.cloid, &candidate.cloid), (Some(a), Some(b)) if a != b)
            {
                invalid.insert(key.oid);
                continue;
            }
            if bound.cloid.is_none() {
                bound.cloid = candidate.cloid;
            }
            report.trade_id = bound.id;
            reports.push(report);
        }
        for (key, binding) in staged {
            if !invalid.contains(&key.oid) {
                recent.insert(key, binding);
            }
        }
        // Preserve row alignment for strict raw/parsed checks. Economic
        // consumers count the resolved ID once, after validating totals.
        reports.retain(|report| !invalid.contains(&report.venue_order_id));
        if !invalid.is_empty() {
            log::warn!(
                "Deferring conflicting or inexact fills for {} orders",
                invalid.len()
            );
        }
        (reports, invalid.is_empty())
    }
}
