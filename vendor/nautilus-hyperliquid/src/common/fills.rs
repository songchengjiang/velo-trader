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

use std::sync::{Arc, OnceLock};

use ahash::{AHashMap, AHashSet};
use anyhow::Context;
use nautilus_common::{
    cache::fifo::FifoCacheMap,
    msgbus::{self, TypedHandler},
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    events::OrderEventAny,
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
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
    // Only the current raw WS row can establish opening authority.
    opening_verified: bool,
    twap_id: Option<u64>,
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
        fn $method(
            &mut self,
            fill: &$raw,
            report: FillReport,
            size_precision: u8,
            twap_id: Option<u64>,
            opening_verified: bool,
        ) {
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
                twap_id,
                opening_verified,
            };
            self.rows.push((key, binding, report));
        }
    };
}

impl FillBatch {
    add_fill!(http_row, HyperliquidFill);
    add_fill!(ws_row, WsFillData);

    pub(crate) fn http(&mut self, fill: &HyperliquidFill, report: FillReport, size_precision: u8) {
        self.http_row(fill, report, size_precision, None, false);
    }

    pub(crate) fn ws_with_parent(
        &mut self,
        fill: &WsFillData,
        parent_twap_id: Option<u64>,
        opening_verified: bool,
        report: FillReport,
        size_precision: u8,
    ) {
        let inner = fill.twap_id.as_ref().filter(|id| !id.is_null()).map(|id| {
            id.as_u64()
                .or_else(|| id.as_str()?.parse().ok())
                .unwrap_or_default()
        });
        if matches!(parent_twap_id, Some(0))
            || matches!((parent_twap_id, inner), (Some(a),Some(b)) if a != b)
        {
            self.reject(fill.oid);
            return;
        }
        self.ws_row(
            fill,
            report,
            size_precision,
            parent_twap_id.or(inner),
            parent_twap_id.is_some() && opening_verified,
        );
    }

    pub(crate) fn reject(&mut self, oid: u64) {
        self.invalid.insert(VenueOrderId::new(oid.to_string()));
    }
}

// A speculative parse (including a rejected order or an unused HTTP read)
// only occupies the FIFO. The reverse index follows exactly the same insertions.
#[derive(Debug, Default)]
struct Registry {
    recent: FifoCacheMap<Key, Binding, DEDUP_CAPACITY>,
    reverse: FifoCacheMap<TradeId, Key, DEDUP_CAPACITY>,
    delivered: AHashMap<Key, Binding>,
    // Unacknowledged external reports cannot consume the capacity reserved
    // for the dispatcher's own tracked orders.
    pending: AHashSet<TradeId>,
    dispatched: AHashSet<TradeId>,
    applied: AHashMap<TradeId, ClientOrderId>,
    receipts: usize,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct FillIds(Arc<OnceLock<Mutex<Registry>>>);

const ORDER_EVENTS: &str = "events.order.*";

#[derive(Debug)]
pub(crate) struct FillSubscription(TypedHandler<OrderEventAny>);

impl Drop for FillSubscription {
    fn drop(&mut self) {
        msgbus::unsubscribe_order_events(ORDER_EVENTS.into(), &self.0);
    }
}

impl FillIds {
    fn registry(&self) -> &Mutex<Registry> {
        self.0.get_or_init(Mutex::default)
    }

    // Both REST and WS bind their native tid to the same engine TradeId.
    // Consult the pinned delivery too, since the speculative FIFO can expire.
    pub(crate) fn native_identity(
        &self,
        fill: &nautilus_model::events::OrderFilled,
    ) -> Option<(u64, Option<u64>, Decimal)> {
        let state = self.registry().lock();
        let (key, binding) = state
            .reverse
            .get(&fill.trade_id)
            .and_then(|key| state.recent.get(key).map(|binding| (key, binding)))
            .or_else(|| state.delivered.iter().find(|(_, b)| b.id == fill.trade_id))?;
        (binding.id == fill.trade_id
            && key.account == fill.account_id
            && binding.terms.instrument == fill.instrument_id
            && key.oid == fill.venue_order_id
            && key.time == fill.ts_event.as_millis()
            && key.sz == fill.last_qty.as_decimal()
            && nautilus_model::enums::OrderSide::from(binding.terms.side) == fill.order_side)
            .then_some((binding.terms.tid, binding.twap_id, key.start))
    }

    // Pin before handing a report to the engine. An unrelated burst must
    // never evict a fill queued on the other side of the thread boundary.
    // Unacknowledged deliveries have a hard bound; fail closed on lost evidence.
    pub(crate) fn handoff(&self, report: &FillReport, tracked: bool) -> anyhow::Result<bool> {
        let mut state = self.registry().lock();
        let id = report.trade_id;
        if state.applied.contains_key(&id) || state.dispatched.contains(&id) {
            return Ok(false);
        }
        if tracked {
            anyhow::ensure!(
                state.dispatched.len() < DEDUP_CAPACITY,
                "tracked fill backlog full"
            );
        }
        if state.pending.contains(&id) {
            if tracked {
                state.pending.remove(&id);
                state.dispatched.insert(id);
            }
            return Ok(true);
        }
        anyhow::ensure!(
            tracked || state.pending.len() < DEDUP_CAPACITY,
            "unconfirmed fill capacity reached"
        );
        let key = state
            .reverse
            .get(&id)
            .context("fill identity expired before delivery")?
            .clone();
        let binding = state
            .recent
            .get(&key)
            .context("missing fill binding")?
            .clone();
        anyhow::ensure!(
            key.oid == report.venue_order_id
                && key.account == report.account_id
                && binding.id == id,
            "ambiguous fill delivery"
        );
        state.delivered.insert(key, binding);
        // Only a tracked stream advances the dispatcher's running quantity.
        // A report by itself is not evidence of economic application.
        if tracked {
            state.dispatched.insert(id);
        } else {
            state.pending.insert(id);
        }
        Ok(true)
    }

    // A startup receipt is meaningful only for the pinned native binding,
    // never just an OID, a dispatch attempt or a speculative FIFO entry.
    pub(crate) fn opening_applied(&self, report: &FillReport) -> anyhow::Result<bool> {
        let state = self.registry().lock();
        let id = report.trade_id;
        let key = state
            .reverse
            .get(&id)
            .context("Missing native opening identity")?;
        let binding = state
            .delivered
            .get(key)
            .or_else(|| state.recent.get(key))
            .context("Missing native opening binding")?;
        anyhow::ensure!(
            key.account == report.account_id
                && key.oid == report.venue_order_id
                && binding.id == id
                && binding.terms.instrument == report.instrument_id
                && binding.twap_id.is_some_and(|parent| parent > 0)
                && !state.dispatched.contains(&id),
            "Conflicting native opening evidence"
        );
        Ok(state.applied.contains_key(&id))
    }

    pub(crate) fn subscribe(&self, core: ExecutionClientCore) -> FillSubscription {
        let ids = self.clone();
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            let OrderEventAny::Filled(fill) = event else {
                return;
            };
            if fill.account_id != core.account_id {
                return;
            }
            {
                let mut state = ids.registry().lock();
                if !state.pending.remove(&fill.trade_id) && !state.dispatched.remove(&fill.trade_id)
                {
                    return;
                }
                state.applied.insert(fill.trade_id, fill.client_order_id);
                state.receipts += 1;
                if state.receipts < DEDUP_CAPACITY {
                    return;
                }
                state.receipts = 0;
            }
            // The engine can purge closed orders independently of positions.
            // Sample both on their owner thread; never age out an in-flight ID.
            let cache = core.cache();
            let positions =
                cache.positions(Some(&core.venue), None, None, Some(&core.account_id), None);
            let mut state = ids.registry().lock();
            let Registry {
                delivered,
                applied,
                pending,
                dispatched,
                ..
            } = &mut *state;
            applied.retain(|id, cid| {
                cache.order_exists(cid) || positions.iter().any(|p| p.has_replay_trade_id(*id))
            });
            delivered.retain(|_, b| {
                pending.contains(&b.id) || dispatched.contains(&b.id) || applied.contains_key(&b.id)
            });
        });
        msgbus::subscribe_order_events(ORDER_EVENTS.into(), handler.clone(), None);
        FillSubscription(handler)
    }

    // A read-only query cannot assert CLOID equivalence. Preserve every spelling
    // for the caller with access to the bidirectional order cache. Validate all
    // wire economics here, before converting to the less expressive FillReport.
    // Neither speculative query rows nor their aliases enter the execution registry.
    pub(crate) fn query_rows(
        &self,
        primary: FillBatch,
        overlap: FillBatch,
    ) -> anyhow::Result<Vec<FillReport>> {
        anyhow::ensure!(
            primary.invalid.is_empty() && overlap.invalid.is_empty(),
            "Inexact query fills"
        );
        let state = self.registry().lock();
        let mut ids = AHashMap::new();
        let mut executions = AHashMap::new();
        let mut reverse = AHashMap::new();
        let count = primary.rows.len();
        let mut reports = Vec::with_capacity(count);
        for (index, (key, candidate, mut report)) in
            primary.rows.into_iter().chain(overlap.rows).enumerate()
        {
            let instrument = report.instrument_id;
            // A transaction or tid alone is not unique. A real split can
            // share both, but has a different pre-fill position.
            if candidate.terms.tid != 0 {
                let execution = (
                    key.account,
                    instrument,
                    key.oid,
                    candidate.terms.tid,
                    key.hash.clone(),
                    key.time,
                    key.start,
                );
                let terms = (key.px, key.sz);
                anyhow::ensure!(
                    executions
                        .insert(execution, terms)
                        .is_none_or(|prior| prior == terms),
                    "Conflicting trade economics"
                );
            }
            let identity = (instrument, key.clone());
            if index >= count {
                // The recent window and a clipped page boundary can veto a
                // time-range read. They cannot supply a missing execution.
                anyhow::ensure!(
                    ids.contains_key(&identity),
                    "Fill missing from complete interval"
                );
            }
            let (id, terms) = ids.entry(identity).or_insert_with(|| {
                let known = state
                    .delivered
                    .get(&key)
                    .or_else(|| state.recent.get(&key))
                    .filter(|known| known.terms.instrument == instrument);
                (
                    known.map_or(candidate.id, |b| b.id),
                    known.unwrap_or(&candidate).terms.clone(),
                )
            });
            anyhow::ensure!(*terms == candidate.terms, "Conflicting query fill terms");
            report.trade_id = *id;
            let scope = (key.account, instrument, key.oid, *id);
            anyhow::ensure!(
                reverse
                    .insert(scope, key.clone())
                    .is_none_or(|old| old == key),
                "Ambiguous query trade ID"
            );
            reports.push(report);
        }
        Ok(reports)
    }

    pub(crate) fn resolve(&self, batch: FillBatch) -> (Vec<FillReport>, bool) {
        let (rows, complete) = self.resolve_with_proof(batch);
        (
            rows.into_iter().map(|(report, _)| report).collect(),
            complete,
        )
    }

    pub(crate) fn resolve_with_proof(&self, batch: FillBatch) -> (Vec<(FillReport, bool)>, bool) {
        let FillBatch { rows, mut invalid } = batch;
        if rows.is_empty() {
            return (Vec::new(), invalid.is_empty());
        }

        let mut state = self.registry().lock();
        let mut staged = AHashMap::new();
        let mut reports = Vec::with_capacity(rows.len());
        for (key, candidate, mut report) in rows {
            let bound = staged.entry(key.clone()).or_insert_with(|| {
                state
                    .delivered
                    .get(&key)
                    .or_else(|| state.recent.get(&key))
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
            if let Some(id) = candidate.twap_id {
                bound.twap_id = Some(if bound.twap_id.is_some_and(|old| old != id) {
                    0
                } else {
                    id
                });
            }
            report.trade_id = bound.id;
            reports.push((report, candidate.opening_verified));
        }
        for (key, binding) in staged {
            if !invalid.contains(&key.oid) {
                if let Some(delivered) = state.delivered.get_mut(&key) {
                    delivered.clone_from(&binding);
                }
                state.reverse.insert(binding.id, key.clone());
                state.recent.insert(key, binding);
            }
        }
        // Preserve row alignment for strict raw/parsed checks. Economic
        // consumers count the resolved ID once, after validating totals.
        reports.retain(|(report, _)| !invalid.contains(&report.venue_order_id));
        if !invalid.is_empty() {
            log::warn!(
                "Deferring conflicting or inexact fills for {} orders",
                invalid.len()
            );
        }
        (reports, invalid.is_empty())
    }
}
