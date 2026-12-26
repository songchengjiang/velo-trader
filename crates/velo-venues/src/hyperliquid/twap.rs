//! Exchange-scheduled TWAPs share the execution client's gates and action writer.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Bound::{Excluded, Unbounded},
};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::{
    common::enums::{HyperliquidInfoRequestType, HyperliquidTwapStatus},
    http::{
        models::{HyperliquidExchangeAction, HyperliquidExchangeTwapRequest, HyperliquidFill},
        query::{InfoRequest, InfoRequestParams, OpenOrdersParams},
    },
    velo::HyperliquidExecutionHandle,
    websocket::{
        OrderGuard,
        messages::{WsTwapHistoryData, WsTwapSliceFillData},
        parse::parse_ws_twap_history_row,
    },
};
use nautilus_model::{
    enums::OrderSide,
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::{HyperliquidAdapter, invalid_snapshot, map_transport_error, post_action_response};
use crate::{VenueError, VenueResult};

const SUBMIT_UNKNOWN: &str =
    "No definitive TWAP submission result. Check 'query twap' before retrying.";
const CANCEL_UNKNOWN: &str =
    "No definitive TWAP cancellation result. Check 'query twap' before retrying.";

#[derive(Clone, Copy, Debug)]
pub struct VenueTwapRequest {
    pub side: OrderSide,
    pub quantity: Decimal,
    pub reduce_only: bool,
    pub minutes: u32,
    pub randomize: bool,
}

/// Child execution from the account-scoped userTwapSliceFills response.
/// The enclosing VenueTwap carries the outer parent ID and market.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct VenueTwapSlice {
    pub oid: u64,
    pub time: u64,
    pub tid: u64,
    pub side: OrderSide,
    pub qty: Decimal,
    pub start_position: Decimal,
    pub price: Decimal,
}

/// Latest account history event for an exchange-scheduled TWAP, including unmapped coins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VenueTwap {
    pub twap_id: u64,
    pub coin: String,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub executed_quantity: Decimal,
    pub executed_notional: Decimal,
    pub reduce_only: bool,
    pub minutes: u32,
    pub randomize: bool,
    pub started_at_ms: u64,
    pub updated_at_ms: u64,
    pub status: String,
    pub slices: Vec<VenueTwapSlice>,
    pub slices_truncated: bool,
}

fn parse_parent(
    row: &WsTwapHistoryData,
    id: u64,
    user: &str,
    now: nautilus_core::UnixNanos,
) -> Result<VenueTwap, &'static str> {
    let event = parse_ws_twap_history_row(row, user, true, None, now)
        .map_err(|_| "Invalid TWAP timestamp")?;
    if event.coin.is_empty()
        || event.size <= Decimal::ZERO
        || event.executed_size < Decimal::ZERO
        || event.executed_size > event.size
        || event.executed_notional < Decimal::ZERO
    {
        return Err("Invalid TWAP market or quantities");
    }
    Ok(VenueTwap {
        twap_id: id,
        coin: event.coin,
        side: event.side,
        quantity: event.size,
        executed_quantity: event.executed_size,
        executed_notional: event.executed_notional,
        reduce_only: event.reduce_only,
        minutes: event.minutes,
        randomize: event.randomize,
        started_at_ms: event.state_timestamp.as_millis(),
        updated_at_ms: event.ts_event.as_millis(),
        status: event.status.to_string(),
        slices: Vec::new(),
        slices_truncated: false,
    })
}

impl VenueTwap {
    /// Resolve one private cancellation using the same parent checks as REST.
    pub fn cancel_terminal(
        handle: &HyperliquidExecutionHandle,
        watch: &super::TwapCancelWatch,
    ) -> VenueResult<Option<Self>> {
        let connection = handle.gates.connection.state();
        if !connection.ready {
            return Err(invalid_snapshot("Disconnected during TWAP cancellation"));
        }
        let Some(row) = watch
            .terminal(connection.generation)
            .map_err(invalid_snapshot)?
        else {
            return Ok(None);
        };
        let user = &handle.account_address;
        let id = row
            .twap_id
            .filter(|&id| id > 0)
            .ok_or_else(|| invalid_snapshot("Invalid private TWAP ID"))?;
        if !row.state.user.eq_ignore_ascii_case(user)
            || row.status.status != HyperliquidTwapStatus::Terminated
        {
            return Err(invalid_snapshot("Invalid private TWAP cancellation"));
        }
        let parent = parse_parent(&row, id, user, get_atomic_clock_realtime().get_time_ns())
            .map_err(invalid_snapshot)?;
        if parent.started_at_ms == 0 || parent.updated_at_ms / 1000 < parent.started_at_ms / 1000 {
            return Err(invalid_snapshot("Invalid private TWAP terminal time"));
        }
        Ok(Some(parent))
    }

    /// Copy the parent for a fresh account window without allocating its old children.
    #[must_use]
    pub fn clone_without_slices(&self) -> Self {
        Self {
            twap_id: self.twap_id,
            coin: self.coin.clone(),
            side: self.side,
            quantity: self.quantity,
            executed_quantity: self.executed_quantity,
            executed_notional: self.executed_notional,
            reduce_only: self.reduce_only,
            minutes: self.minutes,
            randomize: self.randomize,
            started_at_ms: self.started_at_ms,
            updated_at_ms: self.updated_at_ms,
            status: self.status.clone(),
            slices: Vec::new(),
            slices_truncated: self.slices_truncated,
        }
    }

    /// Validate one account-wide slice response. Return the oldest time in
    /// a saturated window, including rows for plans outside both input sets.
    pub fn apply_slice_window(
        history: &mut [Self],
        retained: &mut [Self],
        response: Value,
        evicted_through: Option<u64>,
    ) -> VenueResult<Option<u64>> {
        Self::apply_window_observing(history, retained, response, evicted_through, |_| {})
    }

    fn apply_window_observing(
        history: &mut [Self],
        retained: &mut [Self],
        response: Value,
        evicted_through: Option<u64>,
        on_replay: impl FnOnce(u64),
    ) -> VenueResult<Option<u64>> {
        update_progress_observing(
            history,
            retained,
            response,
            evicted_through,
            first_slice_conflict(on_replay),
        )
        .map(|(cutoff, _)| cutoff)
    }

    /// Unknown or newly introduced venue states must continue to reserve exposure.
    #[must_use]
    pub fn is_active(&self) -> bool {
        !matches!(
            self.status.as_str(),
            "terminated" | "finished" | "stopped" | "error"
        )
    }
}

/// Read-only execution evidence. A parent hint never establishes a parent by itself.
pub struct ColdFill {
    pub execution: VenueTwapSlice,
    pub parent: Option<u64>,
    /// Preserve fees and exchange identity only on the private slice response.
    pub native_slice: Option<WsTwapSliceFillData>,
}

const FILL_PAGE_SIZE: usize = 2_000;
const MAX_FILL_PAGES: usize = 10;
// The account-wide retention cap applies before market filtering.
const FILL_HISTORY_LIMIT: usize = 10_000;

fn checked_cold_fill(row: Value, inst: &InstrumentAny) -> Result<ColdFill, String> {
    let fill: HyperliquidFill =
        serde_json::from_value(row).map_err(|e| format!("Malformed historical execution: {e}"))?;
    let parent = fill
        .twap_id
        .map(|value| {
            value
                .as_u64()
                .or_else(|| value.as_str()?.parse().ok())
                .filter(|&id| id > 0)
                .ok_or_else(|| format!("Invalid twapId at {} for oid {}", fill.time, fill.oid))
        })
        .transpose()?;
    let exact_size = |size: Decimal| {
        Quantity::from_decimal_dp(size, inst.size_precision()).is_ok_and(|q| q.as_decimal() == size)
    };
    if fill.time == 0
        || fill.oid == 0
        || fill.tid == 0
        || fill.sz <= Decimal::ZERO
        || fill.px <= Decimal::ZERO
        || !exact_size(fill.sz)
        || !exact_size(fill.start_position.abs())
        || !Price::from_decimal_dp(fill.px, inst.price_precision())
            .is_ok_and(|price| price.as_decimal() == fill.px)
    {
        return Err(format!(
            "Invalid historical execution or precision on {} at {}, oid {}, tid {}",
            fill.coin, fill.time, fill.oid, fill.tid
        ));
    }
    Ok(ColdFill {
        parent,
        native_slice: None,
        execution: VenueTwapSlice {
            oid: fill.oid,
            time: fill.time,
            tid: fill.tid,
            side: fill.side.into(),
            qty: fill.sz,
            start_position: fill.start_position,
            price: fill.px,
        },
    })
}

impl HyperliquidAdapter {
    /// Independent, post-clearinghouse evidence through the latest exchange
    /// execution. The retention boundary is account-wide, before filtering.
    pub async fn query_post_snapshot_twap_slices(
        &self,
        markets: &HashMap<String, (InstrumentAny, u64)>,
    ) -> VenueResult<HashMap<String, Vec<ColdFill>>> {
        let Some(min_start) = markets.values().map(|(_, start)| *start).min() else {
            return Ok(HashMap::new());
        };
        if min_start == 0
            || markets.iter().any(|(coin, (inst, _))| {
                inst.id().venue != self.venue() || inst.raw_symbol().as_str() != coin
            })
        {
            return Err(invalid_snapshot("Invalid TWAP history market or start"));
        }
        let handle = self.require_exec_handle()?;
        let Value::Array(rows) =
            query_account(&handle, HyperliquidInfoRequestType::UserTwapSliceFills).await?
        else {
            return Err(invalid_snapshot("Malformed TWAP slice history"));
        };
        let count = rows.len();
        let mut oldest = u64::MAX;
        let mut fills = HashMap::<String, Vec<ColdFill>>::new();
        for mut row in rows {
            let bad = || invalid_snapshot("Invalid TWAP slice history row");
            let parent = row["twapId"].as_u64().filter(|&v| v > 0).ok_or_else(bad)?;
            let fill = row["fill"].take();
            let time = fill["time"].as_u64().filter(|&v| v > 0).ok_or_else(bad)?;
            oldest = oldest.min(time);
            let coin = fill["coin"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(bad)?;
            if !fill["twapId"].is_null()
                && fill["twapId"]
                    .as_u64()
                    .or_else(|| fill["twapId"].as_str()?.parse().ok())
                    != Some(parent)
            {
                return Err(invalid_snapshot("Conflicting TWAP slice parent"));
            }
            if let Some((inst, start)) = markets.get(coin)
                && time >= *start
            {
                let rows = fills.entry(coin.to_owned()).or_default();
                let native = serde_json::from_value(fill.clone()).ok();
                let mut checked = checked_cold_fill(fill, inst).map_err(|_| bad())?;
                checked.parent = Some(parent);
                checked.native_slice = native.map(|fill| WsTwapSliceFillData {
                    fill,
                    twap_id: parent,
                });
                rows.push(checked);
            }
        }
        // The inclusive start millisecond may itself be split by retention.
        if count > FILL_PAGE_SIZE || (count == FILL_PAGE_SIZE && oldest >= min_start) {
            return Err(invalid_snapshot(
                "TWAP slice history truncated at 2000 rows",
            ));
        }
        Ok(fills)
    }

    /// Read an inclusive account window, through the venue's latest fill when
    /// no end is specified. Defer the entire last millisecond
    /// of a full page, requiring its multiset to reappear in the next response.
    /// No partial result or trade-ID registry mutation on a failed read.
    pub async fn query_cold_fills(
        &self,
        markets: &HashMap<String, (InstrumentAny, u64)>,
        end: Option<u64>,
    ) -> VenueResult<HashMap<String, Vec<ColdFill>>> {
        let Some(min_start) = markets.values().map(|(_, start)| *start).min() else {
            return Ok(HashMap::new());
        };
        let gap = |from, reason: &str| {
            let end = end.map_or_else(|| "latest".to_owned(), |ms| ms.to_string());
            invalid_snapshot(format!(
                "TWAP fill gap in userFillsByTime [{from}, {end}] ms: {reason}"
            ))
        };
        if min_start == 0
            || markets.iter().any(|(coin, (inst, start))| {
                inst.id().venue != self.venue()
                    || inst.raw_symbol().as_str() != coin
                    || end.is_some_and(|ms| *start > ms)
            })
        {
            return Err(gap(min_start, "invalid market or time range"));
        }
        let handle = self.require_exec_handle()?;
        let mut cursor = min_start;
        let mut fills = HashMap::<String, Vec<ColdFill>>::new();
        let mut boundary = HashMap::<Value, usize>::new();
        let mut total = 0;
        for _ in 0..MAX_FILL_PAGES {
            // The vendor constructor explicitly sets aggregateByTime=false.
            let request = InfoRequest::user_fills_by_time(&handle.account_address, cursor, end);
            let response = handle
                .send_info_request_raw(&request)
                .await
                .map_err(map_transport_error)?;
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
                total += 1;
                if total >= FILL_HISTORY_LIMIT {
                    return Err(gap(
                        min_start,
                        "account history may be truncated at 10000 fills",
                    ));
                }
                let coin = row["coin"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| gap(cursor, "missing market"))?;
                let Some((inst, start)) = markets.get(coin) else {
                    continue;
                };
                if time >= *start {
                    let rows = fills.entry(coin.to_owned()).or_default();
                    rows.push(checked_cold_fill(row, inst).map_err(|e| gap(cursor, &e))?);
                }
            }
            if !full {
                return Ok(fills);
            }
            cursor = last;
        }
        Err(gap(cursor, "truncated at page limit"))
    }

    pub async fn submit_twap(
        &self,
        instrument: &InstrumentAny,
        request: VenueTwapRequest,
        guard: OrderGuard,
    ) -> VenueResult<u64> {
        if instrument.id().venue != self.venue()
            || !matches!(
                instrument,
                InstrumentAny::CryptoPerpetual(_) | InstrumentAny::CurrencyPair(_)
            )
            || (request.reduce_only && !matches!(instrument, InstrumentAny::CryptoPerpetual(_)))
        {
            return Err(VenueError::invalid_input(
                "unsupported_market",
                "TWAP requires a Hyperliquid perpetual or spot market. Reduce-only requires a perpetual.",
            ));
        }
        if !(5..=10_080).contains(&request.minutes) {
            return Err(VenueError::invalid_input(
                "invalid_order",
                "TWAP duration must be 5 to 10080 whole minutes",
            ));
        }
        let qty = Quantity::from_decimal_dp(request.quantity, instrument.size_precision())
            .and_then(|q| instrument.try_normalize_qty(q))
            .map_err(|e| VenueError::invalid_input("invalid_order", e.to_string()))?;
        if !qty.is_positive() || qty.as_decimal() != request.quantity {
            return Err(VenueError::invalid_input(
                "invalid_order",
                "TWAP quantity must be positive and on the instrument's size grid",
            ));
        }
        let handle = self.require_exec_handle()?;
        let action = HyperliquidExchangeAction::TwapPlace {
            twap: HyperliquidExchangeTwapRequest {
                asset: Self::asset_index(&handle, instrument)?,
                is_buy: request.side == OrderSide::Buy,
                size: request.quantity.normalize(),
                reduce_only: request.reduce_only,
                minutes: request.minutes,
                randomize: request.randomize,
            },
        };
        let response = post_action_response(
            handle
                .post_extension_action_with_pre_send_guard(&action, Some(guard))
                .await,
            "twapOrder",
            "twap_order_rejected",
            "twap_order_outcome_unknown",
            SUBMIT_UNKNOWN,
        )?;
        submitted_id(&response["data"]["status"])
    }

    /// A cancellation acknowledgement does not establish final executed quantity.
    pub async fn cancel_twap(&self, instrument: &InstrumentAny, twap_id: u64) -> VenueResult<()> {
        if twap_id == 0 || instrument.id().venue != self.venue() {
            return Err(VenueError::invalid_input(
                "invalid_order",
                "Expected a Hyperliquid instrument and positive TWAP ID",
            ));
        }
        let handle = self.require_exec_handle()?;
        let action = HyperliquidExchangeAction::TwapCancel {
            asset: Self::asset_index(&handle, instrument)?,
            twap_id,
        };
        let response = post_action_response(
            handle.post_extension_action(&action).await,
            "twapCancel",
            "twap_cancel_rejected",
            "twap_cancel_outcome_unknown",
            CANCEL_UNKNOWN,
        )?;
        let status = &response["data"]["status"];
        if status == "success" {
            return Ok(());
        }
        if let Some(reason) = status["error"].as_str().filter(|s| !s.is_empty()) {
            return Err(VenueError::rejected("twap_cancel_rejected", reason));
        }
        Err(VenueError::outcome_unknown(
            "twap_cancel_outcome_unknown",
            CANCEL_UNKNOWN,
        ))
    }

    /// Account-wide, including HIP-3 markets. Return one row per plan, newest first.
    pub async fn query_twap_history(&self) -> VenueResult<Vec<VenueTwap>> {
        query_history(&self.require_exec_handle()?).await
    }

    /// On a rejected response, report individually validated rows and any
    /// provably contradictory identity. Never return a partial window as
    /// successful history or use it to release reservations.
    pub async fn query_twap_history_observing(
        &self,
        on_invalid: impl FnOnce(&[VenueTwap], Option<u64>),
    ) -> VenueResult<Vec<VenueTwap>> {
        self.query_twap_history_with_evidence(|_| {}, on_invalid)
            .await
    }

    /// Check rows displaced by deduplication against earlier account evidence.
    /// Only the selected rows are returned for binding, cancellation and fills.
    pub async fn query_twap_history_with_evidence(
        &self,
        on_discarded: impl FnMut(&VenueTwap),
        on_invalid: impl FnOnce(&[VenueTwap], Option<u64>),
    ) -> VenueResult<Vec<VenueTwap>> {
        self.query_twap_history_with_conflicts(on_discarded, |rows, ids| {
            on_invalid(rows, ids.first().copied());
        })
        .await
    }

    /// Report every affected plan to callers tracking individual cancellations.
    /// A rejected snapshot is never returned as successful history.
    pub async fn query_twap_history_with_conflicts(
        &self,
        on_discarded: impl FnMut(&VenueTwap),
        on_invalid: impl FnOnce(&[VenueTwap], &BTreeSet<u64>),
    ) -> VenueResult<Vec<VenueTwap>> {
        let handle = self.require_exec_handle()?;
        let response = query_account(&handle, HyperliquidInfoRequestType::TwapHistory).await?;
        latest_twaps_with_evidence(response, &handle.account_address, on_discarded, on_invalid)
    }

    /// A slice can fill even after the terminal history event. Both sources
    /// overlap, and recent slices alone may omit earlier executions.
    pub async fn query_twap_progress(&self) -> VenueResult<Vec<VenueTwap>> {
        self.query_twap_progress_observed(|_| {}).await
    }

    /// Observe validated account history before a slow, failed or canceled
    /// slice query can hide it from the caller.
    pub async fn query_twap_progress_observed(
        &self,
        observe: impl FnOnce(&[VenueTwap]),
    ) -> VenueResult<Vec<VenueTwap>> {
        let handle = self.require_exec_handle()?;
        let mut history = query_history(&handle).await?;
        observe(&history);
        self.query_twap_slices(&mut history).await?;
        Ok(history)
    }

    /// Also resolve fully executed rows. Their children may have already
    /// arrived via the ordinary private stream or REST replay.
    pub async fn query_twap_slices(&self, history: &mut [VenueTwap]) -> VenueResult<()> {
        self.query_twap_slices_with_retained(history, &mut []).await
    }

    /// One account window for both fresh history and previously validated
    /// identities missing from that history. Keep the latter separate: a
    /// child execution proves neither current parent status nor cancellation.
    pub async fn query_twap_slices_with_retained(
        &self,
        history: &mut [VenueTwap],
        retained: &mut [VenueTwap],
    ) -> VenueResult<()> {
        self.query_twap_slice_window(history, retained, None)
            .await
            .map(|_| ())
    }

    /// Read the same window for both sets, rejecting unknown IDs that may
    /// belong to previously evicted plans.
    pub async fn query_twap_slice_window(
        &self,
        history: &mut [VenueTwap],
        retained: &mut [VenueTwap],
        evicted_through: Option<u64>,
    ) -> VenueResult<Option<u64>> {
        self.query_twap_slice_window_observing(history, retained, evicted_through, |_| {})
            .await
    }

    /// Record a replay or contradiction before returning the window error. A caller
    /// may need to block openings even after this row leaves the next window.
    pub async fn query_twap_slice_window_observing(
        &self,
        history: &mut [VenueTwap],
        retained: &mut [VenueTwap],
        evicted_through: Option<u64>,
        on_replay: impl FnOnce(u64),
    ) -> VenueResult<Option<u64>> {
        self.query_twap_slice_window_with_conflicts(
            history,
            retained,
            evicted_through,
            first_slice_conflict(on_replay),
        )
        .await
    }

    /// On rejection, expose all independently disputed IDs and the staged
    /// children for checking archived evidence. Neither input is committed.
    pub async fn query_twap_slice_window_with_conflicts(
        &self,
        history: &mut [VenueTwap],
        retained: &mut [VenueTwap],
        evicted_through: Option<u64>,
        on_invalid: impl FnOnce(&HashMap<u64, VenueTwap>, BTreeSet<u64>),
    ) -> VenueResult<Option<u64>> {
        self.query_twap_slice_window_with_evidence(
            history,
            retained,
            evicted_through,
            |_, _, _| {},
            on_invalid,
        )
        .await
    }

    /// Inspect each identifiable child of a known parent before local
    /// validation can discard its claim. Only a complete window can commit.
    pub async fn query_twap_slice_window_with_evidence(
        &self,
        history: &mut [VenueTwap],
        retained: &mut [VenueTwap],
        evicted_through: Option<u64>,
        on_claim: impl FnMut(u64, &str, &VenueTwapSlice),
        on_invalid: impl FnOnce(&HashMap<u64, VenueTwap>, BTreeSet<u64>),
    ) -> VenueResult<Option<u64>> {
        if history.is_empty() && retained.is_empty() && evicted_through.is_none() {
            return Ok(None);
        }
        let response = self.read_twap_slice_page().await?;
        Self::apply_twap_slice_page(
            history,
            retained,
            response,
            evicted_through,
            on_claim,
            on_invalid,
        )
    }

    /// Transport only. A page never proves anything before parent validation.
    pub async fn read_twap_slice_page(&self) -> VenueResult<Value> {
        let handle = self.require_exec_handle()?;
        query_account(&handle, HyperliquidInfoRequestType::UserTwapSliceFills).await
    }

    pub fn apply_twap_slice_page(
        history: &mut [VenueTwap],
        retained: &mut [VenueTwap],
        response: Value,
        evicted_through: Option<u64>,
        on_claim: impl FnMut(u64, &str, &VenueTwapSlice),
        on_invalid: impl FnOnce(&HashMap<u64, VenueTwap>, BTreeSet<u64>),
    ) -> VenueResult<Option<u64>> {
        update_progress_with_evidence(
            history,
            retained,
            response,
            evicted_through,
            on_claim,
            on_invalid,
        )
        .map(|(cutoff, _)| cutoff)
    }
}

async fn query_history(handle: &HyperliquidExecutionHandle) -> VenueResult<Vec<VenueTwap>> {
    let response = query_account(handle, HyperliquidInfoRequestType::TwapHistory).await?;
    latest_twaps(response, &handle.account_address)
}

async fn query_account(
    handle: &HyperliquidExecutionHandle,
    request_type: HyperliquidInfoRequestType,
) -> VenueResult<Value> {
    let request = InfoRequest {
        request_type,
        params: InfoRequestParams::OpenOrders(OpenOrdersParams {
            user: handle.account_address.clone(),
            dex: None,
        }),
    };
    handle
        .send_info_request_raw(&request)
        .await
        .map_err(map_transport_error)
}

fn submitted_id(status: &Value) -> VenueResult<u64> {
    if let Some(reason) = status["error"].as_str().filter(|s| !s.is_empty())
        && status.get("running").is_none()
    {
        return Err(VenueError::rejected("twap_order_rejected", reason));
    }
    if status.get("error").is_none()
        && let Some(id) = status["running"]["twapId"].as_u64().filter(|&id| id > 0)
    {
        return Ok(id);
    }
    Err(VenueError::outcome_unknown(
        "twap_order_outcome_unknown",
        SUBMIT_UNKNOWN,
    ))
}

fn latest_twaps(response: Value, user: &str) -> VenueResult<Vec<VenueTwap>> {
    latest_twaps_observing(response, user, |_, _| {})
}

// Activation may precede termination at the same timestamp. Tied active
// rows can have different fills, so keep both ends of each time bucket.
#[derive(Default)]
struct HistoryBounds {
    last_active: (u64, bool),
    terminal: Option<(HyperliquidTwapStatus, u64)>,
    fills: BTreeMap<(u64, bool), (Decimal, Decimal)>,
}

impl HistoryBounds {
    // Record the row before selecting the latest event. Return true on conflict.
    fn observe(&mut self, row: &VenueTwap, status: HyperliquidTwapStatus) -> bool {
        let time = row.updated_at_ms;
        let qty = row.executed_quantity;
        if row.is_active() {
            // Only activation may tie a terminal timestamp.
            self.last_active = self
                .last_active
                .max((time, status != HyperliquidTwapStatus::Activated));
        } else {
            let (prior, first) = self.terminal.get_or_insert((status, time));
            if *prior != status {
                return true;
            }
            *first = (*first).min(time);
        }
        // Until the first contradiction, adjacent buckets are ordered.
        // Check both neighbours even when the incoming row will be discarded.
        let key = (time, !row.is_active());
        let (low, high) = self.fills.entry(key).or_insert((qty, qty));
        *low = (*low).min(qty);
        *high = (*high).max(qty);
        (key.1 && low != high)
            || self
                .terminal
                .is_some_and(|(_, first)| self.last_active > (first, false))
            || self
                .fills
                .range(..key)
                .next_back()
                .is_some_and(|(_, &(_, max))| max > qty)
            || self
                .fills
                .range((Excluded(key), Unbounded))
                .next()
                .is_some_and(|(_, &(min, _))| min < qty)
    }
}

fn latest_twaps_observing(
    response: Value,
    user: &str,
    on_invalid: impl FnOnce(&[VenueTwap], Option<u64>),
) -> VenueResult<Vec<VenueTwap>> {
    latest_twaps_with_evidence(
        response,
        user,
        |_| {},
        |rows, ids| on_invalid(rows, ids.first().copied()),
    )
}

fn latest_twaps_with_evidence(
    response: Value,
    user: &str,
    mut on_discarded: impl FnMut(&VenueTwap),
    on_invalid: impl FnOnce(&[VenueTwap], &BTreeSet<u64>),
) -> VenueResult<Vec<VenueTwap>> {
    let Value::Array(rows) = response else {
        return Err(invalid_snapshot("Malformed Hyperliquid TWAP history"));
    };
    let now = get_atomic_clock_realtime().get_time_ns();
    let mut latest = HashMap::<u64, (VenueTwap, HistoryBounds)>::new();
    let mut failure = None;
    let mut conflicts = BTreeSet::new();
    // One malformed sibling must not hide a later, independently valid
    // active parent or an impossible execution total.
    for raw in rows {
        let Ok(row) = serde_json::from_value::<WsTwapHistoryData>(raw) else {
            failure.get_or_insert("Malformed Hyperliquid TWAP history");
            continue;
        };
        if !row.state.user.eq_ignore_ascii_case(user) {
            failure.get_or_insert("TWAP history for a different account");
            continue;
        }
        let Some(id) = row.twap_id.filter(|&id| id > 0) else {
            failure.get_or_insert("Missing or invalid TWAP ID");
            continue;
        };
        let next = match parse_parent(&row, id, user, now) {
            Ok(next) => next,
            Err(reason) => {
                if row.state.sz > Decimal::ZERO && row.state.executed_sz > row.state.sz {
                    conflicts.insert(id);
                }
                failure.get_or_insert(reason);
                continue;
            }
        };
        if let Some((prev, bounds)) = latest.get_mut(&id) {
            if prev.coin != next.coin
                || prev.side != next.side
                || prev.quantity != next.quantity
                || prev.reduce_only != next.reduce_only
                || prev.minutes != next.minutes
                || prev.randomize != next.randomize
                || prev.started_at_ms != next.started_at_ms
            {
                conflicts.insert(id);
                failure.get_or_insert("Conflicting TWAP history for the same ID");
                continue;
            }
            if bounds.observe(&next, row.status.status) {
                conflicts.insert(id);
                failure.get_or_insert(if bounds.terminal.is_some() {
                    "Contradictory TWAP terminal history for the same ID"
                } else {
                    "Contradictory TWAP cumulative history for the same ID"
                });
            }
            // An immediate cancellation can land in the same second as activation.
            let key = |t: &VenueTwap| (t.updated_at_ms, !t.is_active(), t.executed_quantity);
            if key(&next) > key(prev) {
                on_discarded(prev);
                *prev = next;
            } else {
                on_discarded(&next);
            }
        } else {
            let mut bounds = HistoryBounds::default();
            bounds.observe(&next, row.status.status);
            latest.insert(id, (next, bounds));
        }
    }
    let mut result: Vec<_> = latest.into_values().map(|(row, _)| row).collect();
    result.sort_unstable_by_key(|t| Reverse((t.updated_at_ms, t.twap_id)));
    if let Some(reason) = failure {
        on_invalid(&result, &conflicts);
        return Err(invalid_snapshot(reason));
    }
    Ok(result)
}

#[cfg(test)]
fn update_progress(
    history: &mut [VenueTwap],
    retained: &mut [VenueTwap],
    response: Value,
) -> VenueResult<(Option<u64>, Option<u64>)> {
    update_progress_observing(history, retained, response, None, |_, _| {})
}

fn first_slice_conflict(
    report: impl FnOnce(u64),
) -> impl FnOnce(&HashMap<u64, VenueTwap>, BTreeSet<u64>) {
    move |_, ids| {
        if let Some(id) = ids.first() {
            report(*id);
        }
    }
}

// Split executions may share a tid. Ownership is unique only for the
// complete child identity, including the market and starting position.
fn slice_key(slice: &WsTwapSliceFillData) -> (&str, u64, u64, u64, Decimal) {
    let fill = &slice.fill;
    (
        fill.coin.as_str(),
        fill.oid,
        fill.time,
        fill.tid,
        fill.start_position,
    )
}

fn update_progress_observing(
    history: &mut [VenueTwap],
    retained: &mut [VenueTwap],
    response: Value,
    evicted_through: Option<u64>,
    on_invalid: impl FnOnce(&HashMap<u64, VenueTwap>, BTreeSet<u64>),
) -> VenueResult<(Option<u64>, Option<u64>)> {
    update_progress_with_evidence(
        history,
        retained,
        response,
        evicted_through,
        |_, _, _| {},
        on_invalid,
    )
}

fn update_progress_with_evidence(
    history: &mut [VenueTwap],
    retained: &mut [VenueTwap],
    response: Value,
    evicted_through: Option<u64>,
    mut on_claim: impl FnMut(u64, &str, &VenueTwapSlice),
    on_invalid: impl FnOnce(&HashMap<u64, VenueTwap>, BTreeSet<u64>),
) -> VenueResult<(Option<u64>, Option<u64>)> {
    let Value::Array(rows) = response else {
        return Err(invalid_snapshot("Malformed Hyperliquid TWAP slice fills"));
    };
    let mut failure = None;
    let mut fills = Vec::with_capacity(rows.len());
    for raw in rows {
        match serde_json::from_value::<WsTwapSliceFillData>(raw) {
            Ok(row) => fills.push(row),
            Err(_) => {
                failure.get_or_insert("Malformed Hyperliquid TWAP slice fills");
            }
        }
    }
    let cutoff = (fills.len() >= 2000)
        .then(|| fills.iter().map(|s| s.fill.time).min())
        .flatten();
    let mut seen = HashMap::new();
    let mut conflicts = BTreeSet::new();
    let mut staged = HashMap::new();
    let mut by_plan = HashMap::<_, Vec<_>>::new();
    for slice in &fills {
        by_plan.entry(slice.twap_id).or_default().push(slice);
    }
    for parent in history.iter().chain(retained.iter()) {
        let Some(slices) = by_plan.remove(&parent.twap_id) else {
            continue;
        };
        let plan = staged
            .entry(parent.twap_id)
            .or_insert_with(|| parent.clone_without_slices());
        let (mut quantity, mut notional, mut last) = (Decimal::ZERO, Decimal::ZERO, 0);
        for slice in slices {
            let fill = &slice.fill;
            let side = OrderSide::from(fill.side);
            if fill.coin.as_str() != plan.coin || side != plan.side {
                conflicts.insert(plan.twap_id);
                failure.get_or_insert("Invalid or mismatched TWAP slice fill");
            }
            if let Some(id) = fill.twap_id.as_ref().filter(|id| !id.is_null()) {
                let nested = id.as_u64().or_else(|| id.as_str()?.parse().ok());
                if nested != Some(plan.twap_id) {
                    failure.get_or_insert("Missing or conflicting TWAP child identity");
                    if nested.is_some_and(|id| id != 0) {
                        conflicts.insert(plan.twap_id);
                    } else {
                        continue;
                    }
                }
            }
            if fill.sz <= Decimal::ZERO || fill.px <= Decimal::ZERO {
                failure.get_or_insert("Invalid or mismatched TWAP slice fill");
                continue;
            }
            let child = VenueTwapSlice {
                oid: fill.oid,
                time: fill.time,
                tid: fill.tid,
                side,
                qty: fill.sz,
                start_position: fill.start_position,
                price: fill.px,
            };
            if fill.oid == 0 || fill.time == 0 || fill.tid == 0 {
                failure.get_or_insert("Missing or conflicting TWAP child identity");
                continue;
            }
            // Even a duplicate, an overfill, or a later row of an already
            // disputed plan may also identify a different prior owner.
            on_claim(plan.twap_id, fill.coin.as_str(), &child);
            if let Some(previous) = seen.insert(slice_key(slice), (slice.twap_id, child)) {
                if previous != (slice.twap_id, child) {
                    conflicts.extend([previous.0, plan.twap_id]);
                    failure.get_or_insert("Conflicting duplicate TWAP slice fill");
                }
                continue;
            }
            // Keep checking ownership even after a different child has
            // disproved this plan. Its totals are no longer usable.
            if conflicts.contains(&plan.twap_id) {
                continue;
            }
            let Some(sum) = quantity
                .checked_add(fill.sz)
                .filter(|&q| q <= plan.quantity)
            else {
                conflicts.insert(plan.twap_id);
                failure.get_or_insert("TWAP fills exceed order quantity");
                continue;
            };
            plan.slices.push(child);
            quantity = sum;
            if let Some(value) = fill
                .px
                .checked_mul(fill.sz)
                .and_then(|n| notional.checked_add(n))
            {
                notional = value;
            } else {
                failure.get_or_insert("TWAP fill notional overflow");
            }
            last = last.max(fill.time);
        }
        // The two snapshots overlap. Never add slice totals to reported execution.
        if quantity > plan.executed_quantity {
            plan.executed_quantity = quantity;
            plan.executed_notional = notional;
            plan.updated_at_ms = plan.updated_at_ms.max(last);
        }
    }
    // Rows without a known parent count toward the cutoff, but cannot
    // establish ownership. Keep every possible replay below the watermark.
    if let Some(floor) = evicted_through {
        for &id in by_plan.keys().filter(|&&id| id <= floor) {
            conflicts.insert(id);
            failure.get_or_insert("Unrecognized TWAP slice below eviction watermark");
        }
    }
    if let Some(reason) = failure {
        on_invalid(&staged, conflicts);
        return Err(invalid_snapshot(reason));
    }
    for plan in history.iter_mut().chain(retained) {
        if let Some(updated) = staged.remove(&plan.twap_id) {
            *plan = updated;
        } else {
            plan.slices.clear();
        }
        plan.slices_truncated = cutoff.is_some_and(|time| plan.started_at_ms <= time);
    }
    history.sort_unstable_by_key(|t| Reverse((t.updated_at_ms, t.twap_id)));
    Ok((cutoff, by_plan.into_keys().min()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn event(id: u64, status: &str) -> Value {
        json!({
            "twapId": id, "time": 1_700_000_000_u64, "status": {"status": status},
            "state": {
                "coin": "dex:ABC", "user": "0xabc", "side": "A", "sz": "0.01",
                "executedSz": "0.0", "executedNtl": "0.0", "minutes": 5,
                "reduceOnly": true, "randomize": false, "timestamp": 1_700_000_000_123_u64
            }
        })
    }

    #[test]
    fn retained_twap_metadata_does_not_copy_children_or_lose_conflicts() {
        let mut row = latest_twaps(json!([event(5, "finished")]), "0xabc")
            .unwrap()
            .remove(0);
        row.executed_quantity = row.quantity;
        row.executed_notional = Decimal::from(430);
        row.slices_truncated = true;
        row.slices = (1..=10_000)
            .map(|tid| VenueTwapSlice {
                oid: 900,
                time: 1_700_000_001_100,
                tid,
                side: row.side,
                qty: Decimal::new(1, 6),
                start_position: Decimal::ZERO,
                price: Decimal::from(43000),
            })
            .collect();
        let mut retained = row.clone_without_slices();
        assert_eq!(retained.slices.capacity(), 0);
        assert_eq!(row.slices.len(), 10_000);
        row.slices.clear();
        assert_eq!(retained, row);
        let mut fresh = latest_twaps(json!([event(4, "activated")]), "0xabc").unwrap();
        let child = |id| {
            json!({
                "twapId": id, "fill": {
                    "coin":"dex:ABC","px":"43000","sz":"0.001","side":"A",
                    "time":1_700_000_001_100_u64,"startPosition":"0.01","dir":"Close Long",
                    "closedPnl":"0","hash":"0xabc","oid":900,"crossed":true,"fee":"0.02",
                    "tid":1,"feeToken":"USDC"
                }
            })
        };
        assert!(
            update_progress(
                &mut fresh,
                std::slice::from_mut(&mut retained),
                json!([child(4), child(5)])
            )
            .is_err()
        );
    }

    #[test]
    fn slice_window_cutoff_includes_unrelated_rows_and_rejects_evicted_replays() {
        let mut rows = latest_twaps(json!([event(7, "finished")]), "0xabc").unwrap();
        let child = |id, time| {
            json!({
                "twapId":id, "fill":{
                    "coin":"dex:ABC","px":"43000","sz":"0.001","side":"A",
                    "time":time,"startPosition":"0.01","dir":"Close Long",
                    "closedPnl":"0","hash":"0xabc","oid":900,"crossed":true,"fee":"0.02",
                    "tid":1,"feeToken":"USDC"
                }
            })
        };
        let mut window = vec![child(8, 200); 1999];
        assert_eq!(
            VenueTwap::apply_slice_window(&mut rows, &mut [], json!(window), Some(6)).unwrap(),
            None
        );
        window.push(child(9, 101));
        assert_eq!(
            VenueTwap::apply_slice_window(&mut rows, &mut [], json!(window), Some(6)).unwrap(),
            Some(101)
        );
        assert!(
            VenueTwap::apply_slice_window(&mut rows, &mut [], json!([child(6, 99)]), Some(6))
                .is_err()
        );
        let mut replay = None;
        assert!(
            VenueTwap::apply_window_observing(
                &mut rows,
                &mut [],
                json!([child(5, 99), child(8, 101)]),
                Some(6),
                |id| replay = Some(id),
            )
            .is_err()
        );
        assert_eq!(replay, Some(5));
        // A retained out-of-order identity below the eviction floor is still known.
        VenueTwap::apply_slice_window(&mut [], &mut rows, json!([child(7, 99)]), Some(8)).unwrap();
        assert_eq!(rows[0].slices.len(), 1);
    }

    #[test]
    fn failed_windows_report_known_contradictions_even_with_other_invalid_rows() {
        let mut retained = latest_twaps(json!([event(228, "finished")]), "0xabc").unwrap();
        let child = |id, oid, side, qty, price| {
            json!({
                "twapId": id,"fill":{"coin":"dex:ABC","px":price,"sz":qty,"side":side,
                "time":2001,"startPosition":"0","dir":"Close Long","closedPnl":"0","hash":"0xabc",
                "oid":oid,"tid":1,"crossed":true,"fee":"0.02","feeToken":"USDC"}
            })
        };
        let original = child(228, 880, "A", "0.01", "50000");
        for (a, b, expected) in [
            (original.clone(), child(228, 880, "A", "0.01", "49000"), 228),
            (original.clone(), child(228, 881, "A", "0.01", "50000"), 228),
            (
                child(100, 880, "A", "0.01", "50000"),
                child(228, 882, "B", "0.01", "50000"),
                100,
            ),
        ] {
            for pair in [[&a, &b], [&b, &a]] {
                let mut proof = None;
                let bad = VenueTwap::apply_window_observing(
                    &mut [],
                    &mut retained,
                    json!([null, pair[0], pair[1]]),
                    Some(227),
                    |id| proof = Some(id),
                );
                assert!(bad.is_err());
                assert_eq!(proof, Some(expected));
            }
        }
        let mut proof = None;
        assert!(
            VenueTwap::apply_window_observing(
                &mut [],
                &mut retained,
                json!([null]),
                Some(227),
                |id| proof = Some(id)
            )
            .is_err()
        );
        assert!(proof.is_none());
        VenueTwap::apply_window_observing(
            &mut [],
            &mut retained,
            json!([original, original]),
            Some(227),
            |id| proof = Some(id),
        )
        .unwrap();
        assert!(proof.is_none());
        assert_eq!(retained[0].slices.len(), 1);
    }

    #[test]
    fn invalid_history_keeps_valid_siblings_and_only_latches_a_proven_conflict() {
        let active = event(80, "activated");
        let mut over = event(82, "finished");
        over["state"]["executedSz"] = json!("0.02");
        for pair in [[&active, &over], [&over, &active]] {
            let mut recorded = None;
            let result = latest_twaps_observing(
                json!([null, pair[0], pair[1]]),
                "0xabc",
                |valid, conflict| recorded = Some((valid[0].twap_id, conflict)),
            );
            assert!(result.is_err());
            assert_eq!(recorded, Some((80, Some(82))));
        }
        let mut recorded = None;
        assert!(
            latest_twaps_observing(json!([null, active]), "0xabc", |valid, conflict| recorded =
                Some((valid[0].twap_id, conflict)))
            .is_err()
        );
        assert_eq!(recorded, Some((80, None)));
        assert!(latest_twaps(json!([active]), "0xabc").is_ok());
    }

    fn slice_for(id: u64, oid: u64) -> Value {
        json!({"twapId":id,"fill":{
            "coin":"dex:ABC","px":"43000","sz":"0.006","side":"A",
            "time":1_700_000_001_100_u64,"startPosition":"0.01","dir":"Close Long",
            "closedPnl":"0","hash":"0xabc","oid":oid,"crossed":true,
            "fee":"0.02","tid":1,"feeToken":"USDC"
        }})
    }

    #[test]
    fn rejected_slices_leave_both_input_windows_untouched() {
        let mut history = latest_twaps(json!([event(7, "activated")]), "0xabc").unwrap();
        let mut retained = latest_twaps(json!([event(8, "finished")]), "0xabc").unwrap();
        update_progress(&mut history, &mut retained, json!([slice_for(8, 1)])).unwrap();
        let before = (history.clone(), retained.clone());
        assert!(
            update_progress(&mut history, &mut retained, json!([slice_for(7, 2), null])).is_err()
        );
        assert_eq!((history, retained), before);
    }

    #[test]
    fn retained_claims_conflict_but_untracked_rows_and_bad_fields_do_not_prove_ownership() {
        let mut history = latest_twaps(json!([event(7, "activated")]), "0xabc").unwrap();
        for (field, value) in [
            ("twapId", json!("?")),
            ("px", json!("0")),
            ("oid", json!(0)),
        ] {
            let mut bad = slice_for(7, 1);
            bad["fill"][field] = value;
            let mut ids = None;
            let result = update_progress_observing(
                &mut history,
                &mut [],
                json!([bad]),
                None,
                |_, conflicts| ids = Some(conflicts),
            );
            assert!(result.is_err());
            assert_eq!(ids, Some(BTreeSet::new()));
        }
        let mut retained = latest_twaps(json!([event(5, "finished")]), "0xabc").unwrap();
        for floor in [None, Some(5)] {
            let mut ids = None;
            let result = update_progress_observing(
                &mut history,
                &mut retained,
                json!([slice_for(5, 1), slice_for(7, 1), slice_for(9, 1)]),
                floor,
                |_, conflicts| ids = Some(conflicts),
            );
            assert!(result.is_err());
            assert_eq!(ids, Some([5, 7].into()));
        }
        update_progress(
            &mut history,
            &mut [],
            json!([slice_for(7, 1), slice_for(9, 1)]),
        )
        .unwrap();
        assert_eq!(history[0].slices.len(), 1);
    }

    #[test]
    fn rejected_slices_report_each_proven_plan_once_in_any_order() {
        let parents = (7..=16)
            .map(|id| event(id, "activated"))
            .collect::<Vec<_>>();
        let mut history = latest_twaps(json!(parents), "0xabc").unwrap();
        let mut retained = history.split_off(5);
        let mut wrong_side = slice_for(7, 7);
        wrong_side["fill"]["side"] = json!("B");
        let mut wrong_coin = slice_for(8, 8);
        wrong_coin["fill"]["coin"] = json!("ETH");
        let mut wrong_parent = slice_for(9, 9);
        wrong_parent["fill"]["twapId"] = json!("99");
        let mut changed = slice_for(10, 10);
        changed["fill"]["px"] = json!("42999");
        let mut invalid = slice_for(16, 16);
        invalid["fill"]["px"] = json!("0");
        let mut rows = vec![
            Value::Null,
            slice_for(2, 2),
            slice_for(4, 4),
            wrong_side.clone(),
            wrong_side,
            wrong_coin,
            wrong_parent,
            slice_for(10, 10),
            changed,
            slice_for(11, 11),
            slice_for(11, 111),
            // Even a plan already in conflict can share a later child with others.
            slice_for(11, 12),
            slice_for(12, 12),
            slice_for(13, 12),
            slice_for(14, 14),
            slice_for(14, 14),
            slice_for(15, 0),
            invalid,
        ];
        for _ in 0..2 {
            for _ in 0..2 {
                let mut proof = Vec::new();
                let result = update_progress_observing(
                    &mut history,
                    &mut retained,
                    json!(rows),
                    Some(6),
                    |_, ids| proof.extend(ids),
                );
                assert!(result.is_err());
                proof.sort_unstable();
                assert_eq!(proof, [2, 4, 7, 8, 9, 10, 11, 12, 13]);
                rows.reverse();
            }
            history.reverse();
            retained.reverse();
            std::mem::swap(&mut history, &mut retained);
        }
    }

    #[test]
    fn twap_history_prefers_terminal_on_same_second_and_preserves_unknown_markets() {
        let start = event(7, "activated");
        let mut stop = event(7, "terminated");
        stop["state"]["executedSz"] = json!("0.001");
        stop["state"]["executedNtl"] = json!("43.25");
        let mut pending = event(8, "newVenueState");
        pending["time"] = json!(1_700_000_001_u64);
        for pair in [[&start, &stop], [&stop, &start]] {
            let rows = latest_twaps(json!([pair[0], pending, pair[1]]), "0xAbC").unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].twap_id, 8);
            assert!(rows[0].is_active());
            let finished = &rows[1];
            assert!(!finished.is_active());
            assert_eq!(finished.coin, "dex:ABC");
            assert_eq!(finished.side, OrderSide::Sell);
            assert_eq!(finished.started_at_ms, 1_700_000_000_123);
            assert_eq!(finished.updated_at_ms, 1_700_000_000_000);
            assert_eq!(finished.executed_quantity, Decimal::new(1, 3));
            assert_eq!(finished.executed_notional, Decimal::new(4325, 2));
        }
    }

    fn history_event(status: &str, ms: u64, executed: &str) -> Value {
        let mut row = event(42, status);
        row["time"] = json!(1_700_000_000_000 + ms);
        row["state"]["executedSz"] = json!(executed);
        row
    }

    #[test]
    fn rejected_history_reports_all_conflicting_plans_once() {
        let mut rows = vec![event(43, "terminated")];
        for id in [44, 42] {
            for status in ["terminated", "unknown", "unknown"] {
                let mut row = history_event(status, 2000, "0");
                row["twapId"] = json!(id);
                rows.push(row);
            }
        }
        for _ in 0..2 {
            rows.reverse();
            let mut reported = Vec::new();
            let result = latest_twaps_with_evidence(
                json!(rows),
                "0xabc",
                |_| {},
                |valid, conflicts| {
                    assert_eq!(valid.len(), 3);
                    reported.extend(conflicts.iter().copied());
                },
            );
            assert!(result.is_err());
            reported.sort_unstable();
            assert_eq!(reported, [42, 44]);
        }
    }

    #[test]
    fn discarded_history_keeps_all_candidates_and_reports_the_regression() {
        let older = history_event("activated", 1999, "0.001");
        let active = history_event("activated", 2000, "0");
        let unknown = history_event("unknown", 2000, "0");
        for [a, b, c] in [
            [&older, &active, &unknown],
            [&active, &unknown, &older],
            [&unknown, &older, &active],
        ] {
            for rows in [[a, b, c], [c, b, a]] {
                let mut discarded = Vec::new();
                let mut latest = Vec::new();
                let result = latest_twaps_with_evidence(
                    json!(rows),
                    "0xabc",
                    |r| discarded.push(r.clone()),
                    |valid, conflicts| {
                        assert_eq!(conflicts, &BTreeSet::from([42]));
                        latest.extend_from_slice(valid);
                    },
                );
                assert!(result.is_err());
                assert_eq!(latest.len(), 1);
                assert_eq!(latest[0].executed_quantity, Decimal::ZERO);
                let first_tie = rows.iter().find(|r| **r != &older).unwrap();
                assert_eq!(latest[0].status, first_tie["status"]["status"]);
                assert_eq!(discarded.len(), 2);
                discarded.extend(latest);
                assert!(discarded.iter().any(|r| r.status == "unknown"));
                assert!(
                    discarded
                        .iter()
                        .any(|r| r.executed_quantity == Decimal::new(1, 3))
                );
            }
        }
    }

    #[test]
    fn history_checks_interior_fills_in_every_response_order() {
        for status in ["terminated", "finished", "activated", "unknown"] {
            for (at, qty, valid) in [
                (2010, "0", false),
                (2000, "0", matches!(status, "activated" | "unknown")),
                (2000, "0.001", true),
                (1999, "0", true),
                (2010, "0.002", true),
            ] {
                let a = history_event(status, 2000, "0.001");
                let b = history_event(status, at, qty);
                let c = history_event(status, 2020, "0.003");
                for [x, y, z] in [[&a, &b, &c], [&b, &c, &a], [&c, &a, &b]] {
                    for rows in [[x, y, z], [z, y, x]] {
                        let mut ids = BTreeSet::new();
                        let mut discarded = 0;
                        let result = latest_twaps_with_evidence(
                            json!(rows),
                            "0xabc",
                            |_| discarded += 1,
                            |_, conflicts| ids.clone_from(conflicts),
                        );
                        assert_eq!(discarded, 2);
                        assert_eq!(result.is_ok(), valid, "{rows:?}");
                        assert_eq!(ids.contains(&42), !valid);
                    }
                }
            }
        }
    }

    #[test]
    fn terminal_history_rejects_contradictions_before_deduplication() {
        let end = history_event("terminated", 2000, "0.001");
        for (status, ms, executed) in [
            ("activated", 2001, "0"),
            ("unknown", 2001, "0.001"),
            ("unknown", 2000, "0"),
            ("activated", 2000, "0.002"),
            ("activated", 1999, "0.002"),
            ("terminated", 1999, "0.002"),
            ("terminated", 2000, "0"),
            ("terminated", 2000, "0.002"),
            ("terminated", 2001, "0"),
            ("finished", 1999, "0.001"),
            ("error", 2000, "0.001"),
            ("stopped", 2001, "0.001"),
        ] {
            let bad = history_event(status, ms, executed);
            for pair in [[&end, &bad], [&bad, &end]] {
                let mut conflict = None;
                let rows = latest_twaps_observing(json!(pair), "0xabc", |_, id| conflict = id);
                assert!(rows.is_err(), "{pair:?}");
                assert_eq!(conflict, Some(42));
            }
        }
    }

    #[test]
    fn terminal_history_cannot_hide_conflicts_behind_a_third_row() {
        let end = history_event("terminated", 2000, "0.001");
        let replay = history_event("activated", 2000, "0.001");
        let later = history_event("terminated", 2010, "0.003");
        for (bad, other) in [
            (history_event("activated", 2001, "0.001"), &later),
            (history_event("unknown", 2000, "0"), &replay),
            (history_event("activated", 1999, "0.002"), &replay),
            (history_event("activated", 1999, "0.002"), &later),
        ] {
            for [a, b, c] in [
                [&end, &bad, other],
                [&bad, other, &end],
                [other, &end, &bad],
            ] {
                for rows in [[a, b, c], [c, b, a]] {
                    let mut conflict = None;
                    let result =
                        latest_twaps_observing(json!(rows), "0xabc", |_, id| conflict = id);
                    assert!(result.is_err(), "{rows:?}");
                    assert_eq!(conflict, Some(42));
                }
            }
        }
    }

    #[test]
    fn terminal_history_accepts_older_replays_and_simultaneous_activation() {
        let end = history_event("terminated", 2000, "0.001");
        for status in ["activated", "unknown"] {
            let old = history_event(status, 1999, "0.001");
            let start = history_event("activated", 2000, "0.001");
            for rows in [[&old, &start, &end], [&end, &start, &old]] {
                let result = latest_twaps(json!(rows), "0xabc").unwrap();
                assert_eq!(result.len(), 1);
                assert_eq!(result[0].status, "terminated");
                assert_eq!(result[0].executed_quantity, Decimal::new(1, 3));
            }
        }
    }

    #[test]
    fn twap_history_fails_closed_on_wrong_account_missing_id_or_inconsistent_rows() {
        let start = event(5, "activated");
        assert!(latest_twaps(json!([start]), "0xdef").is_err());
        let mut missing = start.clone();
        missing["twapId"] = Value::Null;
        assert!(latest_twaps(json!([missing]), "0xabc").is_err());
        let mut wrong_market = event(5, "finished");
        wrong_market["state"]["coin"] = json!("BTC");
        assert!(latest_twaps(json!([start, wrong_market]), "0xabc").is_err());
    }

    #[test]
    fn twap_progress_counts_late_fills_once_without_reopening_a_terminated_plan() {
        let mut history = latest_twaps(
            json!([event(4, "activated"), event(5, "terminated")]),
            "0xabc",
        )
        .unwrap();
        let slice = |id, tid| {
            json!({
                "twapId":id, "fill":{
                    "coin":"dex:ABC","px":"43000","sz":"0.001","side":"A",
                    "time":1_700_000_001_100_u64,"startPosition":"0.01","dir":"Close Long",
                    "closedPnl":"0","hash":"0xabc","oid":900,"crossed":true,"fee":"0.02",
                    "tid":tid,"feeToken":"USDC"
                }
            })
        };
        let mut split = slice(4, 1);
        split["fill"]["startPosition"] = json!("0.009");
        let mut late = slice(5, 3);
        late["fill"]["time"] = json!(1_700_000_001_050_u64);
        update_progress(
            &mut history,
            &mut [],
            json!([slice(4, 1), split, slice(4, 1), late, late]),
        )
        .unwrap();
        assert_eq!(history[0].twap_id, 4);
        assert_eq!(history[0].executed_quantity, Decimal::new(2, 3));
        assert_eq!(history[0].executed_notional, Decimal::new(86, 0));
        assert_eq!(history[0].updated_at_ms, 1_700_000_001_100);
        assert!(!history[1].is_active());
        assert_eq!(history[1].status, "terminated");
        assert_eq!(history[1].executed_quantity, Decimal::new(1, 3));
        assert_eq!(history[1].executed_notional, Decimal::from(43));
        assert_eq!(history[1].updated_at_ms, 1_700_000_001_050);
        assert_eq!(history[0].slices.len(), 2);
        assert_eq!(history[0].slices[0].oid, 900);
        assert_eq!(history[0].slices[0].tid, 1);
        assert_eq!(history[1].slices[0].tid, 3);
        // An empty history must still expose a late child for a retained
        // parent. A competing fresh parent cannot claim that same child.
        let mut retained = latest_twaps(json!([event(5, "terminated")]), "0xabc").unwrap();
        update_progress(&mut [], &mut retained, json!([slice(5, 3)])).unwrap();
        assert_eq!(retained[0].executed_quantity, Decimal::new(1, 3));
        assert_eq!(retained[0].slices[0].tid, 3);
        assert!(!retained[0].is_active());
        assert!(
            update_progress(
                &mut history[..1],
                &mut retained,
                json!([slice(4, 1), slice(5, 1)])
            )
            .is_err()
        );
        let mut other = latest_twaps(json!([event(4, "activated")]), "0xabc").unwrap();
        update_progress(&mut other, &mut [], json!([slice(4, 1), slice(4, 2)])).unwrap();
        assert_eq!(other[0].slices.len(), 2);
        assert_eq!(other[0].executed_quantity, history[0].executed_quantity);
        let expected = other.clone();
        update_progress(&mut other, &mut [], json!([slice(4, 1), slice(4, 2)])).unwrap();
        assert_eq!(other, expected);
        update_progress(&mut other, &mut [], json!([slice(4, 2)])).unwrap();
        assert_eq!(other[0].executed_quantity, expected[0].executed_quantity);
        assert_eq!(other[0].executed_notional, expected[0].executed_notional);
        assert!(update_progress(&mut history, &mut [], json!([slice(4, 1), slice(5, 1)])).is_err());
        let mut bad = slice(4, 1);
        bad["fill"]["twapId"] = json!(5);
        assert!(update_progress(&mut history, &mut [], json!([bad])).is_err());
        let mut bad = slice(4, 1);
        bad["fill"]["coin"] = json!("ETH");
        assert!(update_progress(&mut history, &mut [], json!([bad])).is_err());
    }

    #[test]
    fn twap_submission_distinguishes_explicit_rejection_from_ambiguous_receipt() {
        assert_eq!(submitted_id(&json!({"running":{"twapId":7}})).unwrap(), 7);
        assert_eq!(
            submitted_id(&json!({"error":"too small"}))
                .unwrap_err()
                .code(),
            "twap_order_rejected"
        );
        for status in [
            json!({"running":{"twapId":7},"error":"unexpected"}),
            json!({"running":{"twapId":0}}),
            json!({"running":{}}),
            Value::Null,
        ] {
            assert_eq!(
                submitted_id(&status).unwrap_err().code(),
                "twap_order_outcome_unknown"
            );
        }
    }
}
