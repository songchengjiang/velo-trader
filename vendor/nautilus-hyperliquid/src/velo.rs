// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! Velo production integration hooks for the Hyperliquid adapter.
//!
//! Keeps Velo's production invariants concentrated in one module while preserving
//! upstream `nautilus-hyperliquid` behavior and config compatibility:
//! 1. Shared `ActionWriter` (default 64 slots) and `OrderGate` (`connection`/`recovery`/`opening`)
//!    for `HyperliquidExecutionClient` and `HyperliquidExtension`.
//! 2. `HyperliquidExecutionHandleSlot` / `HyperliquidDataHandleSlot` back-filled
//!    during `LiveNodeBuilder::build()`.
//! 3. Whole-position dynamic `PositionTpsl` (`PARAMS_CLOSE_POSITION` / `sz="0"`)
//!    and `frontendOpenOrders(isPositionTpsl)` recognition.
//! 4. Standard `OrderType::TrailingStopMarket` → `HyperliquidExchangeAction::TrailingStop`.
//! 5. `HyperliquidDataClient` stale-stream / disconnect `OrderGate` signaling and
//!    `CryptoPerpetual.info["maxLeverage"]`.

pub(crate) mod address_quota;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use anyhow::Context;
use dashmap::DashMap;
use nautilus_common::cache::Cache;
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    data::MarkPriceUpdate,
    enums::{OrderSide, OrderType, TrailingOffsetType, TriggerType},
    events::AccountState,
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, Venue},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{ExecutionMassStatus, OrderStatusReport},
    types::{Price, Quantity},
};
use parking_lot::RwLock;
use rust_decimal::Decimal;
use serde_json::Value;

use crate::{
    common::{
        enums::{
            HyperliquidAccountAbstraction, HyperliquidEnvironment, HyperliquidOrderStatus,
            HyperliquidProductType,
        },
        parse::normalize_or_validate_wire_price,
    },
    http::{
        client::HyperliquidHttpClient,
        error::Result as HyperliquidResult,
        models::{
            Cloid, HyperliquidExchangeAction, HyperliquidExchangeGrouping,
            HyperliquidExchangeModifyOrderRequest, HyperliquidExchangePlaceOrderRequest,
            HyperliquidExchangeResponse, HyperliquidTrailingRetracement, PerpDex,
            RESPONSE_STATUS_OK,
        },
        parse::parse_order_status_report_from_basic,
        query::InfoRequest,
    },
    websocket::{
        OrderDenial, OrderGate, OrderGuard,
        client::HyperliquidWebSocketClient,
        messages::{WsBasicOrderData, WsTwapHistoryData},
    },
};

/// Report the policy compiled into the adapter, regardless of the launch environment.
pub const HYPERLIQUID_LOOPBACK_ONLY: bool = crate::ci_network::LOOPBACK_ONLY;

/// Default shared in-flight WebSocket action window per Hyperliquid execution connection.
pub const DEFAULT_WS_ACTION_LIMIT: usize = 64;

/// Maximum supported WebSocket in-flight action window.
pub const MAX_WS_ACTION_LIMIT: usize = 96;

/// Slots reserved exclusively for high-priority cancels / reduce-only actions.
pub const PRIORITY_RESERVED_WS_ACTION_SLOTS: usize = 16;

/// Key carrying perpetual maximum leverage on `CryptoPerpetual.info`.
pub const MAX_LEVERAGE_INFO_KEY: &str = "maxLeverage";

/// Parameter key enabling dynamic whole-position TP/SL (`sz="0"`, `grouping="positionTpsl"`).
pub const PARAMS_CLOSE_POSITION: &str = "close_position";

/// Optional explicit order-list grouping override (`"na"`, `"normalTpsl"`, `"positionTpsl"`).
pub const PARAMS_GROUPING: &str = "grouping";

/// Optional per-order market slippage map (`{ "<client_order_id>": <bps> }`) for `SubmitOrderList`.
pub const PARAMS_ORDER_SLIPPAGE_BPS: &str = "market_order_slippage_bps_by_client_order_id";

/// Approved BUY ceiling or SELL floor per market leg (`{ "<client_order_id>": "<decimal>" }`).
/// Execution may tighten this price but must never widen it after admission.
pub const PARAMS_ORDER_LIMIT_PRICE_CAP: &str = "velo_order_limit_price_cap";

/// Optional exact decimal percentage override for trailing stop retracement (e.g. `"1.25"`).
pub const PARAMS_TRAILING_RETRACEMENT_PCT: &str = "trailing_retracement_pct";

/// Optional exact decimal price distance override for trailing stop retracement (e.g. `"450"`).
pub const PARAMS_TRAILING_RETRACEMENT_PX: &str = "trailing_retracement_px";

/// Optional absolute Unix millisecond deadline (`expiresAfter`) for an exchange action.
pub const PARAMS_EXPIRES_AFTER_MS: &str = "velo_expires_after_ms";

/// Default perpetual ledger visible on the account stream, plus collateral.
/// Connection generation and private execution revision are fenced separately.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LedgerFingerprint {
    positions: Vec<(ustr::Ustr, Decimal, Option<Decimal>)>,
    total_raw_usd: Option<Decimal>,
    spot_totals: Vec<(ustr::Ustr, Decimal)>,
    spot_collateral: bool,
}

impl LedgerFingerprint {
    fn log_changes(&self, other: &Self) {
        if self.positions != other.positions {
            log::warn!("Account ledger changed: positions");
        }
        if self.total_raw_usd != other.total_raw_usd {
            log::warn!("Account ledger changed: total_raw_usd");
        }
        for (usdc, category) in [(true, "spot_usdc_realized"), (false, "spot_non_usdc")] {
            let matches = |row: &&(ustr::Ustr, Decimal)| (row.0.as_str() == "USDC") == usdc;
            if self
                .spot_totals
                .iter()
                .filter(matches)
                .ne(other.spot_totals.iter().filter(matches))
            {
                log::warn!("Account ledger changed: {category}");
            }
        }
    }

    pub(crate) fn from_state(
        state: &crate::http::models::ClearinghouseState,
        spot: &crate::http::models::SpotClearinghouseState,
        mode: crate::common::enums::HyperliquidAccountAbstraction,
    ) -> Self {
        Self::from_snapshot(state, spot, mode, Decimal::ZERO)
    }

    pub(crate) fn from_snapshot(
        state: &crate::http::models::ClearinghouseState,
        spot: &crate::http::models::SpotClearinghouseState,
        mode: crate::common::enums::HyperliquidAccountAbstraction,
        named_dex_upnl: Decimal,
    ) -> Self {
        // Only UnifiedAccount is confirmed marked. The private stream sees
        // the default DEX only. Unexplained builder PnL must fail comparison.
        let upnl = if mode == crate::common::enums::HyperliquidAccountAbstraction::UnifiedAccount {
            named_dex_upnl
                + state
                    .asset_positions
                    .iter()
                    .map(|row| row.position.unrealized_pnl)
                    .sum::<Decimal>()
        } else {
            Decimal::ZERO
        };
        let spot_collateral = mode.uses_spot_collateral();
        let total_raw_usd = state.cross_margin_summary.as_ref().map(|s| s.total_raw_usd);
        let mut positions: Vec<_> = state
            .asset_positions
            .iter()
            .map(|r| &r.position)
            .filter(|p| !p.coin.contains(':') && !p.szi.is_zero())
            .map(|p| (p.coin, p.szi, p.entry_px))
            .collect();
        let mut spot_totals: Vec<_> = spot
            .balances
            .iter()
            .filter(|b| {
                spot_collateral
                    || b.coin.as_str() != "USDC"
                    || total_raw_usd.is_none_or(|d| d.is_zero())
            })
            .map(|b| {
                (
                    b.coin,
                    if b.coin.as_str() == "USDC" {
                        (b.total - upnl).normalize()
                    } else {
                        b.total
                    },
                )
            })
            .collect();
        positions.sort_unstable();
        spot_totals.sort_unstable();
        Self {
            positions,
            total_raw_usd,
            spot_totals,
            spot_collateral,
        }
    }
}

/// One complete current-state read. Discarded as soon as the native cache is verified.
#[derive(Clone, Debug)]
pub struct AccountSnapshot {
    pub(crate) ledger_basis: LedgerFingerprint,
    pub clearinghouse_ns: u64,
    pub mass: ExecutionMassStatus,
    pub account: AccountState,
    pub equity: Decimal,
    pub marks: Vec<MarkPriceUpdate>,
    /// Exchange-reported liquidation prices for all DEXes in this complete read.
    pub liquidation_prices: HashMap<InstrumentId, Decimal>,
    /// Clearinghouse time per non-flat market, including unavailable liquidation prices.
    pub liquidation_times_ns: HashMap<InstrumentId, u64>,
}

/// The exact HTTP image verified by the host, scoped to a single read.
#[derive(Debug)]
pub struct AccountVerification {
    ledger_basis: LedgerFingerprint,
    clearinghouse_ns: u64,
    generation: u64,
    revision: u64,
    boundary: UnixNanos,
    account: AccountId,
    venue: Venue,
    equity: Decimal,
}

impl AccountSnapshot {
    pub fn verification(
        &self,
        generation: u64,
        revision: u64,
        boundary: UnixNanos,
    ) -> AccountVerification {
        AccountVerification {
            ledger_basis: self.ledger_basis.clone(),
            clearinghouse_ns: self.clearinghouse_ns,
            generation,
            revision,
            boundary,
            account: self.mass.account_id,
            venue: self.mass.venue,
            equity: self.equity,
        }
    }
}

/// Unfiltered venue evidence for the host's first reconciliation only.
#[derive(Clone, Debug)]
pub struct StartupTwapEvidence {
    pub generation: u64,
    pub private_revision: u64,
    pub fetched_at_ms: u64,
    pub slices_raw: Value,
    pub fills_from_ms: Option<u64>,
    pub fills_through_ms: Option<u64>,
    pub fills_raw: Option<Vec<Value>>,
}

type StartupCandidate = (u64, AccountSnapshot, Option<StartupTwapEvidence>);

#[derive(Debug)]
struct StartupRead {
    generation: u64,
    recovery_generation: u64,
    candidate: Option<StartupCandidate>,
}

/// Matched private account data. A mark is derived from the same position
/// value and signed size as the liquidation price, even for quote-only runs.
#[derive(Debug, Default)]
pub struct LiquidationSnapshot {
    pub prices: HashMap<InstrumentId, Decimal>,
    pub marks: HashMap<InstrumentId, Decimal>,
    pub ts_ns: u64,
}

#[derive(Debug)]
struct PositionCheck {
    ledger_basis: LedgerFingerprint,
    generation: u64,
    revision: u64,
    ts_ns: u64,
    positions: Vec<(ustr::Ustr, Decimal, Decimal, Decimal)>,
}

const MAX_PENDING_VALUATIONS: usize = 64;

#[derive(Debug, Default)]
struct PendingPositionChecks {
    ledger_basis: Option<(UnixNanos, Arc<PositionCheck>)>,
    discrepancy: Option<Arc<PositionCheck>>,
    // Keep the private image even if the activity watcher has already polled.
    positions: Option<Arc<PositionCheck>>,
    // Local emission time shares the clock of the HTTP collection boundary.
    equity: Option<(u64, UnixNanos, Decimal)>,
    // Retrying with a later start time cannot resolve an observed conflict.
    conflict_generation: Option<u64>,
    liquidations: Option<Arc<PositionCheck>>,
    last_time: Option<(u64, u64)>,
    // The account callback may arrive after another WS report. Bind each
    // amount to its own position image even when the event loop falls behind.
    valuations: VecDeque<(UnixNanos, Decimal, Arc<PositionCheck>)>,
    valuation_overflow: bool,
    overflow_alerts: u64,
}

/// The account stream lost a valuation and needs a new verified snapshot.
#[derive(Debug)]
pub struct ValuationOverflow;

impl PositionCheck {
    fn from_state(
        state: &crate::http::models::ClearinghouseState,
        generation: u64,
        revision: u64,
        ledger_basis: LedgerFingerprint,
    ) -> Self {
        Self {
            ledger_basis,
            ts_ns: state
                .time
                .and_then(|ms| ms.checked_mul(1_000_000))
                .unwrap_or_default(),
            generation,
            revision,
            positions: state
                .asset_positions
                .iter()
                .map(|row| &row.position)
                .filter(|p| !p.coin.contains(':'))
                .map(|p| {
                    (
                        p.coin,
                        p.szi,
                        p.liquidation_px.unwrap_or_default().max(Decimal::ZERO),
                        p.position_value
                            .checked_div(p.szi.abs())
                            .unwrap_or_default(),
                    )
                })
                .collect(),
        }
    }

    fn matches_cache(
        &self,
        cache: &Cache,
        account: AccountId,
        venue: Venue,
        mut snapshot: Option<&mut LiquidationSnapshot>,
    ) -> bool {
        let mut delta = HashMap::with_capacity(self.positions.len());
        for &(coin, qty, price, mark) in &self.positions {
            if delta.insert(coin, (qty, price, mark)).is_some() {
                return false;
            }
        }
        for p in cache.positions_open_refs(Some(&venue), None, None, Some(&account), None) {
            let Some(inst) = cache.instrument(&p.instrument_id) else {
                return false;
            };
            let coin = inst.raw_symbol().inner();
            if matches!(inst, InstrumentAny::CryptoPerpetual(_)) && !coin.contains(':') {
                let (qty, price, mark) = delta.entry(coin).or_default();
                *qty -= p.signed_decimal_qty();
                if let Some(out) = snapshot.as_deref_mut() {
                    out.prices.insert(p.instrument_id, *price);
                    out.marks.insert(p.instrument_id, *mark);
                }
            }
        }
        delta.values().all(|(qty, _, _)| qty.is_zero())
    }
}

#[cfg(test)]
mod valuation_tests {
    use super::*;
    use crate::http::models::ClearinghouseState;

    #[test]
    fn startup_handoffs_expire_once_and_do_not_cross_disconnects() {
        let gates = HyperliquidExecutionGates::new();
        gates.mark_connected();
        let progress = &gates.startup_progress;
        let generation = gates.connection.state().generation;
        let mode = HyperliquidAccountAbstraction::UnifiedAccount;
        let age = std::time::Duration::from_secs(30);
        let store = || {
            progress.store_startup_perp_dexs(vec![None]);
            progress.store_startup_abstraction(generation, mode);
        };
        store();
        assert!(progress.take_startup_perp_dexs(age).is_some());
        assert_eq!(
            progress.take_startup_abstraction(generation, age),
            Some(mode)
        );
        assert!(progress.take_startup_perp_dexs(age).is_none());
        assert!(progress.take_startup_abstraction(generation, age).is_none());
        store();
        assert!(
            progress
                .take_startup_abstraction(generation + 1, age)
                .is_none()
        );
        assert!(progress.take_startup_abstraction(generation, age).is_none());
        store();
        progress.perp_dexs.lock().as_mut().unwrap().0 -= age;
        progress.startup_abstraction.lock().as_mut().unwrap().0 -= age;
        assert!(progress.take_startup_perp_dexs(age).is_none());
        assert!(progress.take_startup_abstraction(generation, age).is_none());
        store();
        gates.mark_disconnected();
        assert!(progress.take_startup_perp_dexs(age).is_none());
        assert!(progress.take_startup_abstraction(generation, age).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_watch_rejects_foreign_cross_generation_and_conflicting_events() {
        let gates = HyperliquidExecutionGates::new();
        gates.mark_connected();
        let generation = gates.connection.state().generation;
        let watch = gates.watch_twap_cancel(42);
        let mut row: WsTwapHistoryData = serde_json::from_value(serde_json::json!({
            "twapId":42,"time":1700000001,"status":{"status":"terminated"},
            "state":{"user":"account","coin":"BTC","side":"B","sz":"0.002",
                     "executedSz":"0.001","executedNtl":"50","minutes":5,
                     "reduceOnly":false,"randomize":false,"timestamp":1700000000000u64}
        }))
        .unwrap();
        let send = |user, row: &WsTwapHistoryData| {
            gates.private_twap_history(user, std::slice::from_ref(row));
        };
        send("other", &row);
        row.twap_id = Some(43);
        send("account", &row);
        assert!(watch.terminal(generation).unwrap().is_none());
        row.twap_id = Some(42);
        send("account", &row);
        send("account", &row);
        gates.twap_cancel_activity.notified().await;
        assert_eq!(watch.terminal(generation).unwrap().as_ref(), Some(&row));
        row.state.executed_sz = Decimal::ZERO;
        send("account", &row);
        assert!(watch.terminal(generation).is_err());
        gates.mark_disconnected();
        gates.mark_connected();
        let next = gates.connection.state().generation;
        assert_ne!(generation, next);
        send("account", &row);
        assert!(watch.terminal(next).unwrap().is_none());
        let new = gates.watch_twap_cancel(42);
        assert!(new.terminal(next).unwrap().is_none());
        gates.twap_activity.notified().await;
        send("account", &row);
        new.committed_terminal(next);
        drop(new);
        assert!(futures_util::poll!(Box::pin(gates.twap_activity.notified())).is_pending());
        // Neither a conflicting nor an abandoned cancellation loses its hint.
        watch.committed_terminal(generation);
        drop(watch);
        assert!(futures_util::poll!(Box::pin(gates.twap_activity.notified())).is_ready());
        let abandoned = gates.watch_twap_cancel(42);
        send("account", &row);
        drop(abandoned);
        assert!(futures_util::poll!(Box::pin(gates.twap_activity.notified())).is_ready());
    }

    #[test]
    fn mark_sequence_preserves_cash_but_funding_and_spot_transfers_do_not() {
        use crate::common::enums::HyperliquidAccountAbstraction as Mode;
        use crate::http::models::SpotClearinghouseState;
        let wire: Vec<Value> = serde_json::from_str(include_str!(
            "../test_data/wire_corpus/ws_clearinghouse_mark_drift_seq.json"
        ))
        .unwrap();
        let states: Vec<ClearinghouseState> = wire
            .iter()
            .map(|f| serde_json::from_value(f["data"]["clearinghouseState"].clone()).unwrap())
            .collect();
        let spot: SpotClearinghouseState = serde_json::from_value(serde_json::json!({"balances":[{"coin":"USDC","total":"1000","hold":"0","entryNtl":"0"}]})).unwrap();
        for mode in [Mode::Disabled, Mode::PortfolioMargin] {
            let baseline = LedgerFingerprint::from_state(&states[0], &spot, mode);
            for state in &states {
                assert_eq!(
                    state.cross_margin_summary.as_ref().unwrap().account_value
                        - state.asset_positions[0].position.unrealized_pnl,
                    Decimal::from(1000)
                );
                assert_eq!(LedgerFingerprint::from_state(state, &spot, mode), baseline);
            }
            let mut other = states[0].clone();
            other.cross_margin_summary.as_mut().unwrap().total_raw_usd -= Decimal::ONE;
            assert_ne!(LedgerFingerprint::from_state(&other, &spot, mode), baseline);
            let mut other = states[0].clone();
            other.asset_positions[0].position.entry_px = Some(50000.into());
            assert_ne!(LedgerFingerprint::from_state(&other, &spot, mode), baseline);
            if mode.uses_spot_collateral() {
                let mut transferred = spot.clone();
                transferred.balances[0].total += Decimal::ONE;
                assert_ne!(
                    LedgerFingerprint::from_state(&states[0], &transferred, mode),
                    baseline
                );
            }
        }
    }

    #[test]
    fn paired_unified_marks_preserve_exact_cash_and_count_pnl_once() {
        use crate::common::{
            enums::HyperliquidAccountAbstraction as Mode, parse::compute_account_equity_usdc,
        };
        use crate::http::models::SpotClearinghouseState;
        let pairs: Vec<Value> = serde_json::from_str(include_str!(
            "../test_data/wire_corpus/unified_account_mark_drift_paired.json"
        ))
        .unwrap();
        assert_eq!(pairs.len(), 5);
        let mut baseline = None;
        for pair in pairs {
            let state: ClearinghouseState =
                serde_json::from_value(pair["clearinghouseState"].clone()).unwrap();
            let spot: SpotClearinghouseState =
                serde_json::from_value(pair["spotClearinghouseState"].clone()).unwrap();
            let mode = Mode::UnifiedAccount;
            let fingerprint = LedgerFingerprint::from_state(&state, &spot, mode);
            assert_eq!(fingerprint.spot_totals[0].1, Decimal::new(685_792_773, 6));
            assert_eq!(
                &fingerprint,
                baseline.get_or_insert_with(|| fingerprint.clone())
            );
            let total = spot.balances[0].total;
            let pnl = state.asset_positions[0].position.unrealized_pnl;
            assert_eq!(
                compute_account_equity_usdc(&state, &spot, mode),
                Some(total)
            );
            assert_eq!(
                compute_account_equity_usdc(&state, &spot, Mode::PortfolioMargin),
                Some(total + pnl)
            );
            assert_eq!(
                LedgerFingerprint::from_state(&state, &spot, Mode::PortfolioMargin).spot_totals[0]
                    .1,
                total
            );
            let unit = Decimal::new(1, 6);
            assert_ne!(
                fingerprint,
                LedgerFingerprint::from_snapshot(&state, &spot, mode, unit)
            );
            for change in [Decimal::ONE, unit, -unit] {
                let mut changed = spot.clone();
                changed.balances[0].total += change;
                assert_ne!(
                    fingerprint,
                    LedgerFingerprint::from_state(&state, &changed, mode)
                );
            }
        }
    }

    #[test]
    fn spot_transfer_blocks_even_if_the_equity_is_unchanged() {
        use crate::common::enums::HyperliquidAccountAbstraction::UnifiedAccount;
        use crate::http::models::SpotClearinghouseState;
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        let state: ClearinghouseState =
            serde_json::from_value(serde_json::json!({"time":10})).unwrap();
        let mut spot: SpotClearinghouseState = serde_json::from_value(serde_json::json!({
            "balances":[{"coin":"USDC","total":"1000","hold":"0","entryNtl":"0"},
                        {"coin":"ETH","total":"1","hold":"0","entryNtl":"0"}]
        }))
        .unwrap();
        let mut read = AccountVerification {
            generation: gates.connection.state().generation,
            revision: gates.private_revision(),
            boundary: 1u64.into(),
            account: AccountId::from("HYPERLIQUID-001"),
            venue: Venue::from("HYPERLIQUID"),
            equity: 1000.into(),
            ledger_basis: LedgerFingerprint::from_state(&state, &spot, UnifiedAccount),
            clearinghouse_ns: 0,
        };
        spot.balances[1].total += Decimal::ONE;
        let transferred = LedgerFingerprint::from_state(&state, &spot, UnifiedAccount);
        gates
            .note_account_report(
                &state,
                2u64.into(),
                Some(read.equity),
                false,
                transferred.clone(),
            )
            .unwrap();
        let cache = Cache::default();
        for boundary in [1u64, 3] {
            read.boundary = boundary.into();
            assert!(
                gates
                    .check_reconciled_account(&read, &cache)
                    .unwrap_err()
                    .contains("Account ledger changed during snapshot collection")
            );
        }
        read.ledger_basis = transferred;
        gates.check_reconciled_account(&read, &cache).unwrap();
    }

    fn spot_report(gates: &HyperliquidExecutionGates, ns: u64) {
        let state = serde_json::from_value(serde_json::json!({"time": 8})).unwrap();
        gates
            .note_account_report(
                &state,
                ns.into(),
                Some(100.into()),
                false,
                LedgerFingerprint::default(),
            )
            .unwrap();
    }

    #[tokio::test]
    async fn overflow_requires_a_new_current_read_and_wakes_even_on_spot_only_activity() {
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        gates.mark_recovery_ready();
        let old = gates.connection.state().generation;
        gates.confirm_account_snapshot(old);
        for i in 0..64 {
            spot_report(&gates, i);
        }
        gates.mark_disconnected();
        gates.mark_connected();
        gates.mark_recovery_ready();
        let generation = gates.connection.state().generation;
        gates.confirm_account_snapshot(generation);
        let before = gates.private_revision();
        for i in 64..128 {
            spot_report(&gates, i);
            assert!(!gates.valuation_overflow());
            assert_eq!(gates.position_check.read().valuations.len() as u64, i - 63);
        }
        let opening = gates.acquire_order_guard(true).unwrap();
        let reduction = gates.acquire_order_guard(false).unwrap();
        spot_report(&gates, 128);
        assert!(opening.check().is_err());
        reduction.check().unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            gates.account_activity.notified(),
        )
        .await
        .unwrap();
        let fresh = gates.private_revision();
        assert_ne!(before, fresh);
        assert!(!gates.confirm_account_snapshot_if_current(generation, before));
        assert!(!gates.confirm_account_snapshot_if_current(old, fresh));
        gates.confirm_account_snapshot(generation);
        assert!(!gates.opening.account_snapshot_current());
        assert!(gates.take_valuation_overflow_alert());
        for i in 129..400 {
            spot_report(&gates, i);
        }
        assert!(!gates.take_valuation_overflow_alert());
        assert_eq!(gates.private_revision(), fresh);
        assert!(gates.confirm_account_snapshot_if_current(generation, fresh));
        assert!(!gates.valuation_overflow());
        assert!(
            gates
                .take_account_valuation(
                    399.into(),
                    &Cache::default(),
                    AccountId::from("HYPERLIQUID-001"),
                    Venue::from("HYPERLIQUID")
                )
                .unwrap()
                .is_none()
        );
        for i in 400..465 {
            spot_report(&gates, i);
        }
        assert!(gates.take_valuation_overflow_alert());
        gates.mark_disconnected();
        let next = gates.connection.state().generation;
        assert!(!gates.confirm_account_snapshot_if_current(next, gates.private_revision()));
        gates.mark_connected();
        spot_report(&gates, 465);
        assert!(!gates.confirm_account_snapshot_if_current(generation, gates.private_revision()));
        assert!(gates.valuation_overflow());
        assert!(!gates.opening.account_snapshot_current());
        assert!(gates.confirm_account_snapshot_if_current(next, gates.private_revision()));
        assert!(!gates.valuation_overflow());
    }

    #[test]
    fn racing_commit_cannot_restore_a_revoked_account_snapshot() {
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        let generation = gates.connection.state().generation;
        for _ in 0..16 {
            let revision = gates.private_revision();
            assert!(gates.confirm_account_snapshot_if_current(generation, revision));
            for i in 0..64 {
                spot_report(&gates, i);
            }
            let start = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    gates.confirm_account_snapshot_if_current(generation, revision);
                });
                start.wait();
                spot_report(&gates, 64);
            });
            assert!(gates.valuation_overflow());
            assert!(!gates.opening.account_snapshot_current());
        }
    }

    #[test]
    fn concurrent_observers_claim_each_overflow_once_even_after_recovery() {
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        let generation = gates.connection.state().generation;
        for incident in 1..=8 {
            for i in 0..250 {
                spot_report(&gates, i);
            }
            assert_eq!(gates.private_revision(), incident);
            assert!(gates.confirm_account_snapshot_if_current(generation, incident));
        }
        let drain = || {
            (0..8)
                .filter(|_| gates.take_valuation_overflow_alert())
                .count()
        };
        std::thread::scope(|scope| {
            let peer = scope.spawn(drain);
            assert_eq!(drain() + peer.join().unwrap(), 8);
        });
        assert!(!gates.take_valuation_overflow_alert());
        assert!(!gates.valuation_overflow());
        assert!(gates.opening.account_snapshot_current());
    }

    #[test]
    fn late_equity_survives_a_failed_commit_and_retry_on_the_same_socket() {
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        for i in 0..65 {
            spot_report(&gates, i);
        }
        let cache = Cache::default();
        let mut read = AccountVerification {
            ledger_basis: LedgerFingerprint::default(),
            clearinghouse_ns: 0,
            generation: gates.connection.state().generation,
            revision: gates.private_revision(),
            boundary: 65u64.into(),
            account: AccountId::from("HYPERLIQUID-001"),
            venue: Venue::from("HYPERLIQUID"),
            equity: 100.into(),
        };
        gates.check_reconciled_account(&read, &cache).unwrap();
        let state = serde_json::from_value(serde_json::json!({"time": 9})).unwrap();
        gates
            .note_account_report(
                &state,
                66u64.into(),
                Some(70.into()),
                false,
                LedgerFingerprint {
                    total_raw_usd: Some(70.into()),
                    ..Default::default()
                },
            )
            .unwrap();
        for boundary in [65u64, 67] {
            read.boundary = boundary.into();
            gates
                .commit_reconciled_account(&read, &cache, |_, _| panic!("stale risk update"))
                .unwrap_err();
            assert_eq!(gates.latest_equity_usdc(), Some(70.into()));
            assert!(!gates.opening.account_snapshot_current());
            assert!(gates.valuation_overflow());
        }
        read.equity = 70.into();
        read.ledger_basis.total_raw_usd = Some(70.into());
        gates
            .commit_reconciled_account(&read, &cache, |_, _| Err("missing marks".into()))
            .unwrap_err();
        assert!(gates.valuation_overflow());
        gates
            .commit_reconciled_account(&read, &cache, |_, _| Ok(()))
            .unwrap();
        assert!(!gates.valuation_overflow());
        assert!(gates.opening.account_snapshot_current());
    }

    #[test]
    fn audit_snapshot_lock() {
        use std::{
            sync::mpsc,
            thread,
            time::{Duration, Instant},
        };

        const UNLINK: Duration = Duration::from_millis(160);
        const LIMIT: Duration = Duration::from_millis(40);
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        gates.mark_recovery_ready();
        gates.confirm_account_snapshot(0);
        let opening = &gates.opening;
        let old = opening.account_snapshot_epoch().unwrap();
        let queued = gates.acquire_order_guard(true).unwrap();
        let (entered, started) = mpsc::sync_channel(0);
        let (done, observed) = mpsc::sync_channel(1);
        thread::scope(|scope| {
            let worker = scope.spawn(move || {
                opening.with_current_account_snapshot(old, || {
                    entered.send(()).unwrap();
                    let start = Instant::now();
                    let completed = observed.recv_timeout(UNLINK);
                    thread::sleep(UNLINK.saturating_sub(start.elapsed()));
                    completed
                })
            });
            started.recv_timeout(Duration::from_secs(5)).unwrap();
            let measure = |label: &str, f: &dyn Fn()| {
                let start = Instant::now();
                f();
                let elapsed = start.elapsed();
                println!("{label} elapsed={elapsed:?} limit={LIMIT:?} unlink={UNLINK:?}");
                assert!(elapsed < LIMIT, "{label} waited on marker I/O");
            };
            measure("repeat", &|| gates.confirm_account_snapshot(0));
            measure("repeat raw", &|| opening.confirm_account_snapshot(0));
            measure("current", &|| assert!(opening.account_snapshot_current()));
            assert_eq!(opening.account_snapshot_epoch(), Some(old));
            measure("revoke", &|| opening.confirm_account_snapshot(u64::MAX));
            assert!(queued.check().is_err() && !opening.state().ready);
            assert!(gates.acquire_order_guard(true).is_err());
            gates.acquire_order_guard(false).unwrap();
            gates.acquire_cancel_guard().unwrap();
            measure("revoke again", &|| gates.confirm_account_snapshot(u64::MAX));
            measure("reconfirm", &|| gates.confirm_account_snapshot(0));
            assert!(opening.state().ready && queued.check().is_err());
            let fresh = opening.account_snapshot_epoch().unwrap();
            assert_ne!(old, fresh);
            measure("close", &|| gates.connection.close());
            assert!(!opening.account_snapshot_current());
            measure("reconnect", &|| gates.mark_connected());
            assert!(!opening.account_snapshot_current());
            measure("new generation", &|| gates.confirm_account_snapshot(1));
            assert_ne!(opening.account_snapshot_epoch(), Some(fresh));
            assert!(opening.state().ready);
            assert!(!worker.is_finished());
            done.send(()).unwrap();
            worker.join().unwrap().unwrap().unwrap();
        });
        opening.confirm_account_snapshot(0);
        assert_eq!(opening.account_snapshot_epoch().unwrap().0, 1);
        assert_eq!(opening.with_current_account_snapshot(old, || ()), None);
    }

    #[test]
    fn exhausted_private_revision_cannot_republish_a_snapshot() {
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        gates.confirm_account_snapshot(0);
        gates
            .private_revision
            .store(u64::MAX - 1, Ordering::Release);
        gates.note_execution();
        gates.note_execution();
        assert_eq!(gates.private_revision(), u64::MAX);
        assert!(!gates.confirm_account_snapshot_if_current(0, u64::MAX));
        assert!(!gates.opening.account_snapshot_current());
    }

    #[test]
    fn uncertain_correction_revokes_snapshot_during_risk_sync() {
        use std::{sync::mpsc, thread, time::Duration};

        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        gates.mark_recovery_ready();
        gates.confirm_account_snapshot(0);
        let read = AccountVerification {
            ledger_basis: LedgerFingerprint::default(),
            clearinghouse_ns: 0,
            generation: 0,
            revision: gates.private_revision(),
            boundary: 1u64.into(),
            account: AccountId::from("HYPERLIQUID-001"),
            venue: Venue::from("HYPERLIQUID"),
            equity: 100.into(),
        };
        let (done, observed) = mpsc::sync_channel(1);
        thread::scope(|scope| {
            let result = gates.commit_reconciled_account(&read, &Cache::default(), |_, _| {
                scope.spawn(|| {
                    drop(gates.begin_correction());
                    done.send(()).unwrap();
                });
                observed.recv_timeout(Duration::from_secs(2)).unwrap();
                assert!(!gates.opening.account_snapshot_current());
                Ok(())
            });
            assert!(result.is_err());
        });
        assert!(gates.acquire_order_guard(true).is_err());
        assert!(!gates.confirm_account_snapshot_if_current(0, read.revision));
        assert!(gates.confirm_account_snapshot_if_current(0, gates.private_revision()));
        gates.acquire_order_guard(true).unwrap();
    }

    #[test]
    fn audit_account_burst() {
        for n in [63u64, 64, 65, 250] {
            let gates = HyperliquidExecutionGates::new();
            gates.opening.bind_account_connection(&gates.connection);
            gates.mark_connected();
            gates.confirm_account_snapshot(gates.connection.state().generation);
            let cache = Cache::default();
            for i in 0..n {
                let state: ClearinghouseState =
                    serde_json::from_value(serde_json::json!({"time": 8+i})).unwrap();
                let amount = if i == 0 { 70i64 } else { 100i64 };
                gates
                    .note_account_report(
                        &state,
                        ((10 + i) * 1_000_000).into(),
                        Some(amount.into()),
                        true,
                        LedgerFingerprint::default(),
                    )
                    .unwrap();
                assert!(gates.position_check.read().valuations.len() <= 64);
            }
            let mut amounts = Vec::new();
            for i in 0..n {
                let result = gates.take_account_valuation(
                    ((10 + i) * 1_000_000).into(),
                    &cache,
                    AccountId::from("HYPERLIQUID-001"),
                    Venue::from("HYPERLIQUID"),
                );
                if n <= 64 {
                    amounts.push(result.unwrap().unwrap().0);
                } else {
                    assert!(result.is_err());
                }
            }
            let low = amounts.iter().min().copied();
            let valid = gates.opening.account_snapshot_current();
            println!(
                "AUDIT reports={n} retrieved={} min={low:?} confirmed={valid}",
                amounts.len()
            );
            assert_eq!(valid, n <= 64);
            assert_eq!(low, valid.then_some(70.into()));
            assert_eq!(gates.valuation_overflow(), !valid);
            assert!(gates.position_check.read().valuations.is_empty());
        }
    }

    #[test]
    fn valuations_match_emission_not_exchange_millisecond_or_latest_amount() {
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        let cache = Cache::default();
        let take = |ns: u64| {
            gates
                .take_account_valuation(
                    ns.into(),
                    &cache,
                    AccountId::from("HYPERLIQUID-001"),
                    Venue::from("HYPERLIQUID"),
                )
                .unwrap()
        };
        let report = |ns: u64, ms: Option<u64>, equity: i64| {
            let state: ClearinghouseState =
                serde_json::from_value(serde_json::json!({"time": ms})).unwrap();
            gates.note_account_report(
                &state,
                ns.into(),
                Some(equity.into()),
                true,
                LedgerFingerprint::default(),
            )
        };
        report(9_000_001, Some(8), 90).unwrap();
        report(9_000_002, Some(8), 100).unwrap();
        assert_eq!(take(9_000_002).unwrap().0, Decimal::from(100));
        let (amount, basis) = take(9_000_001).unwrap();
        assert_eq!(amount, Decimal::from(90));
        assert_eq!(basis.ts_ns, 8_000_000);
        assert!(take(9_000_001).is_none());
        assert!(report(9_000_003, Some(7), 110).is_err());
        assert_eq!(gates.latest_equity_usdc(), Some(100.into()));
        report(9_000_004, None, 120).unwrap();
        assert_eq!(take(9_000_004).unwrap().1.ts_ns, 9_000_004);
        report(9_000_005, Some(9), 130).unwrap();
        gates.mark_disconnected();
        gates.mark_connected();
        assert!(take(9_000_005).is_none());
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum StartupPhase {
    #[default]
    Booting,
    DataMetaFetching {
        step: &'static str,
    },
    DataWsConnecting,
    DataConnected,
    ExecConnecting,
    ExecConnected,
    StartupReconciling,
    HostReconciling,
    Ready,
    Failed {
        phase: String,
        error: String,
    },
}

type StartupSlot<T> = Arc<parking_lot::Mutex<Option<(std::time::Instant, T)>>>;

#[derive(Clone, Debug, Default)]
pub struct StartupProgress {
    /// Edge notification after private startup executions are pinned for the node.
    pub slice_staged: Arc<tokio::sync::Notify>,
    phase: tokio::sync::watch::Sender<StartupPhase>,
    since: Arc<parking_lot::Mutex<Option<std::time::Instant>>>,
    // One handoff within the paired data/execution clients. Asset indices
    // travel in InstrumentAny.info; merge_instruments restores those too.
    pub(crate) instruments: Arc<parking_lot::Mutex<Option<Vec<InstrumentAny>>>>,
    perp_dexs: StartupSlot<Vec<Option<PerpDex>>>,
    startup_abstraction: StartupSlot<(u64, HyperliquidAccountAbstraction)>,
}

impl StartupProgress {
    pub(crate) fn store_startup_perp_dexs(&self, dexes: Vec<Option<PerpDex>>) {
        *self.perp_dexs.lock() = Some((std::time::Instant::now(), dexes));
    }

    pub(crate) fn take_startup_perp_dexs(
        &self,
        max_age: std::time::Duration,
    ) -> Option<Vec<Option<PerpDex>>> {
        let (at, dexes) = self.perp_dexs.lock().take()?;
        (at.elapsed() < max_age).then_some(dexes)
    }

    pub(crate) fn store_startup_abstraction(
        &self,
        generation: u64,
        mode: HyperliquidAccountAbstraction,
    ) {
        *self.startup_abstraction.lock() = Some((std::time::Instant::now(), (generation, mode)));
    }

    pub(crate) fn take_startup_abstraction(
        &self,
        generation: u64,
        max_age: std::time::Duration,
    ) -> Option<HyperliquidAccountAbstraction> {
        let (at, (source, mode)) = self.startup_abstraction.lock().take()?;
        (source == generation && at.elapsed() < max_age).then_some(mode)
    }

    pub(crate) fn clear_startup_handoffs(&self) {
        self.perp_dexs.lock().take();
        self.startup_abstraction.lock().take();
    }

    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<StartupPhase> {
        self.phase.subscribe()
    }
    pub fn enter(&self, next: StartupPhase) {
        self.phase.send_if_modified(|current| {
            if matches!(current, StartupPhase::Failed { .. } | StartupPhase::Ready)
                || *current == next
            {
                return false;
            }
            let now = std::time::Instant::now();
            let elapsed_ms = self
                .since
                .lock()
                .replace(now)
                .map_or(0, |t| now.duration_since(t).as_millis());
            log::info!(
                "startup previous={current:?} phase={next:?} elapsed_ms={elapsed_ms} attempt=1"
            );
            *current = next;
            true
        });
    }
    pub fn fail(&self, error: impl std::fmt::Display) {
        let phase = format!("{:?}", *self.phase.borrow());
        self.enter(StartupPhase::Failed {
            phase,
            error: error.to_string(),
        });
    }
}

/// A single cancel attempt, armed before the action write. Only the caller
/// owns it. Neither an unbounded history nor a reusable terminal cache.
#[derive(Debug)]
pub struct TwapCancelWatch {
    id: u64,
    generation: u64,
    terminal: RwLock<Option<Result<WsTwapHistoryData, &'static str>>>,
    activity: Arc<tokio::sync::Notify>,
    committed: AtomicBool,
}

impl TwapCancelWatch {
    /// Only retire the deferred monitor hint after the account commit
    /// included this matching, non-conflicting private terminal.
    pub fn committed_terminal(&self, generation: u64) {
        if generation == self.generation && matches!(&*self.terminal.read(), Some(Ok(_))) {
            self.committed.store(true, Ordering::Release);
        }
    }

    /// Read the private parent only on the connection that sent the cancel.
    /// The caller must still verify identity, history, children and net position.
    ///
    /// # Errors
    /// Returns an error on conflicting private terminal rows.
    pub fn terminal(&self, generation: u64) -> Result<Option<WsTwapHistoryData>, &'static str> {
        if generation != self.generation {
            return Ok(None);
        }
        self.terminal.read().clone().transpose()
    }
}

impl Drop for TwapCancelWatch {
    fn drop(&mut self) {
        // Defer this parent's ordinary monitor hint until the cancel owner
        // commits or abandons the attempt (including a dropped future).
        if self.terminal.get_mut().is_some()
            && (!*self.committed.get_mut() || matches!(self.terminal.get_mut(), Some(Err(_))))
        {
            self.activity.notify_one();
        }
    }
}

/// Shared safety gates governing order submission and cancellations on one execution client.
#[derive(Clone, Debug)]
pub struct HyperliquidExecutionGates {
    pub(crate) mirror: Arc<parking_lot::RwLock<crate::websocket::client::MirrorHealth>>,
    pub startup_progress: StartupProgress,
    /// Open only while the execution WebSocket transport is active.
    pub connection: OrderGate,
    /// Open only after startup/reconnect reconciliation has completed.
    pub recovery: OrderGate,
    /// Open unless the account has been halted (`halt` closes opening orders while
    /// allowing `reduce_only` orders and cancellations).
    pub opening: OrderGate,
    /// Coalesced signal for refreshing the account view after private stream activity.
    pub account_activity: Arc<tokio::sync::Notify>,
    /// Broadcast after a private ledger update, independent of the monitor permit.
    pub ledger_updated: Arc<tokio::sync::Notify>,
    /// Wake only the TWAP history reader. Coalesce bursts of private transitions.
    pub twap_activity: Arc<tokio::sync::Notify>,
    twap_revision: Arc<AtomicU64>,
    pub twap_cancel_activity: Arc<tokio::sync::Notify>,
    twap_cancels: Arc<RwLock<Vec<std::sync::Weak<TwapCancelWatch>>>>,
    pub(crate) reconciled: Arc<tokio::sync::watch::Sender<Option<u64>>>,
    /// Latest account equity in USDC. Unified spot USDC already includes perp uPnL.
    pub latest_equity_usdc: Arc<RwLock<Option<Decimal>>>,
    /// Tracks whether Hyperliquid `scheduleCancel` (DMS) was successfully armed in this session.
    pub dms_armed: Arc<AtomicBool>,
    /// Wakes the DMS refresh loop immediately after a WebSocket reconnect.
    pub dms_rearm: Arc<tokio::sync::Notify>,
    pub(crate) dms_refresh_failures: Arc<AtomicU64>,
    pub(crate) address_quota: Arc<address_quota::AddressQuota>,
    market: Option<OrderGate>,
    correction_gate: OrderGate,
    corrections: Arc<parking_lot::Mutex<CorrectionState>>,
    recovering_since_ms: Arc<AtomicU64>,
    // Only needed between generate_mass_status and the first Running notification.
    startup: Arc<RwLock<Option<StartupRead>>>,
    private_revision: Arc<AtomicU64>,
    position_check: Arc<RwLock<PendingPositionChecks>>,
}

#[derive(Debug, Default)]
struct CorrectionState {
    active: usize,
    verify: bool,
    overfills: HashMap<ClientOrderId, Quantity>,
    overfills_checked: Option<u64>,
}

/// Opening permits acquired before an oversized replacement must not survive
/// it. Dropping a task (including cancellation and shutdown) fails closed.
#[derive(Debug)]
pub(crate) struct CorrectionHold {
    gates: HyperliquidExecutionGates,
    pub(crate) confirmed: bool,
}

impl Drop for CorrectionHold {
    fn drop(&mut self) {
        let gates = &self.gates;
        let mut state = gates.corrections.lock();
        state.active -= 1;
        if !self.confirmed {
            state.verify = true;
            gates.request_order_verification();
        }
        if state.active == 0 && !state.verify {
            gates
                .correction_gate
                .open(gates.correction_gate.state().generation);
        }
    }
}

impl Default for HyperliquidExecutionGates {
    fn default() -> Self {
        Self::new()
    }
}

impl HyperliquidExecutionGates {
    /// Register before dispatch so that a private terminal can precede its ACK.
    #[must_use]
    pub fn watch_twap_cancel(&self, id: u64) -> Arc<TwapCancelWatch> {
        let watch = Arc::new(TwapCancelWatch {
            id,
            generation: self.connection.state().generation,
            terminal: RwLock::default(),
            activity: self.twap_activity.clone(),
            committed: AtomicBool::new(false),
        });
        let mut watches = self.twap_cancels.write();
        watches.retain(|w| w.strong_count() != 0);
        watches.push(Arc::downgrade(&watch));
        watch
    }

    pub fn twap_revision(&self) -> u64 {
        self.twap_revision.load(Ordering::Acquire)
    }

    pub(crate) fn private_twap_history(&self, user: &str, rows: &[WsTwapHistoryData]) {
        use crate::common::enums::HyperliquidTwapStatus;

        let mut received = false;
        let mut monitor = false;
        let connection = self.connection.state();
        for row in rows
            .iter()
            .filter(|r| r.state.user.eq_ignore_ascii_case(user))
        {
            received = true;
            let mut matched = false;
            if connection.ready && row.status.status == HyperliquidTwapStatus::Terminated {
                for watch in self
                    .twap_cancels
                    .read()
                    .iter()
                    .filter_map(std::sync::Weak::upgrade)
                {
                    if Some(watch.id) == row.twap_id && watch.generation == connection.generation {
                        matched = true;
                        let mut terminal = watch.terminal.write();
                        match terminal.as_ref() {
                            None => *terminal = Some(Ok(row.clone())),
                            Some(Ok(prev)) if prev != row => {
                                *terminal = Some(Err("Conflicting private TWAP terminals"));
                            }
                            _ => {}
                        }
                    }
                }
            }
            monitor |= !matched;
        }
        if received {
            self.twap_revision.fetch_add(1, Ordering::AcqRel);
            log::info!("Private TWAP history update received");
            if monitor {
                self.twap_activity.notify_one();
            }
            self.twap_cancel_activity.notify_one();
        }
    }

    /// Creates a new gate set: `connection` and `recovery` start closed; `opening` starts open.
    #[must_use]
    pub fn new() -> Self {
        let opening = OrderGate::new(OrderDenial::RiskPaused);
        opening.open(opening.state().generation);
        let correction_gate = OrderGate::new(OrderDenial::Recovering);
        correction_gate.open(correction_gate.state().generation);
        Self {
            startup_progress: StartupProgress::default(),
            connection: OrderGate::new(OrderDenial::Disconnected),
            recovery: OrderGate::new(OrderDenial::Recovering),
            opening,
            account_activity: Arc::default(),
            ledger_updated: Arc::default(),
            twap_activity: Arc::default(),
            twap_revision: Arc::default(),
            twap_cancel_activity: Arc::default(),
            twap_cancels: Arc::default(),
            reconciled: Arc::default(),
            latest_equity_usdc: Arc::new(RwLock::new(None)),
            dms_armed: Arc::new(AtomicBool::new(false)),
            dms_rearm: Arc::default(),
            dms_refresh_failures: Arc::default(),
            address_quota: Arc::default(),
            market: None,
            correction_gate,
            corrections: Arc::default(),
            recovering_since_ms: Arc::new(AtomicU64::new(
                nautilus_core::time::get_atomic_clock_realtime().get_time_ms(),
            )),
            startup: Arc::default(),
            private_revision: Arc::default(),
            position_check: Arc::default(),
            mirror: Arc::default(),
        }
    }

    pub(crate) fn record_startup_snapshot(
        &self,
        generation: u64,
        revision: u64,
        snapshot: AccountSnapshot,
        twap_evidence: Option<StartupTwapEvidence>,
    ) {
        *self.startup.write() = Some(StartupRead {
            generation,
            recovery_generation: self.recovery.state().generation,
            candidate: Some((revision, snapshot, twap_evidence)),
        });
    }

    // Consume the image once. Publishing it may leave a newer dirty sequence
    // pending, so fresh reads still need the original closed recovery lease.
    pub fn take_startup_snapshot(&self, generation: u64) -> (bool, Option<StartupCandidate>) {
        let mut slot = self.startup.write();
        let Some(startup) = slot.as_mut().filter(|s| s.generation == generation) else {
            return (false, None);
        };
        let recovery = self.recovery.state();
        if recovery.generation != startup.recovery_generation
            || (recovery.ready && startup.candidate.is_none())
        {
            *slot = None;
            return (false, None);
        }
        (true, startup.candidate.take())
    }

    pub fn private_revision(&self) -> u64 {
        self.private_revision.load(Ordering::Acquire)
    }

    fn advance_private_revision(&self) {
        // A stale HTTP read must never regain publication rights after wrap.
        let old = self
            .private_revision
            .update(Ordering::AcqRel, Ordering::Acquire, |n| n.saturating_add(1));
        if old >= u64::MAX - 1 {
            self.opening.confirm_account_snapshot(u64::MAX);
        }
    }

    pub(crate) fn note_execution(&self) {
        // Serialize private revisions with the final snapshot validation.
        let _guard = self.position_check.read();
        self.advance_private_revision();
    }

    pub(crate) fn note_account_report(
        &self,
        state: &crate::http::models::ClearinghouseState,
        emitted: UnixNanos,
        equity: Option<Decimal>,
        new_positions: bool,
        ledger_basis: LedgerFingerprint,
    ) -> anyhow::Result<()> {
        // Keep updates during startup and reconnect too. Position quantities
        // can change before the corresponding fill or balance update arrives.
        let connection = self.connection.state();
        if connection.ready && self.opening.requires_account_snapshot() {
            let mut check = PositionCheck::from_state(
                state,
                connection.generation,
                self.private_revision(),
                ledger_basis,
            );
            let mut pending = self.position_check.write();
            // A callback waiting for this lock may belong to an old socket.
            // Never let it evict the new generation's queue or reset its clock.
            let current = self.connection.state();
            anyhow::ensure!(
                current.ready && current.generation == connection.generation,
                "Stale account connection"
            );
            if let Some(time) = state.time {
                anyhow::ensure!(
                    pending.last_time.is_none_or(|(generation, previous)| {
                        generation != connection.generation || time >= previous
                    }),
                    "Stale clearinghouse state"
                );
                if new_positions {
                    pending.last_time = Some((connection.generation, time));
                }
            }
            let mut notify = new_positions;
            if equity.is_some() && !pending.valuation_overflow {
                if pending
                    .valuations
                    .front()
                    .is_some_and(|v| v.2.generation != current.generation)
                {
                    // All enqueues under this lock belong to one generation.
                    pending.valuations.clear();
                }
                if pending.valuations.len() >= MAX_PENDING_VALUATIONS {
                    // Invalidate reads already in flight exactly once per gap.
                    // Quarantine the incomplete stream until commit, so a busy
                    // socket cannot starve the replacement snapshot or replay
                    // queued callbacks against its new risk baseline.
                    pending.valuation_overflow = true;
                    pending.overflow_alerts += 1;
                    pending.valuations.clear();
                    self.opening.confirm_account_snapshot(u64::MAX);
                    self.advance_private_revision();
                    // Account only for our own increment, never a concurrent fill.
                    check.revision = check.revision.saturating_add(1);
                    notify = true;
                }
            }
            let check = Arc::new(check);
            pending.ledger_basis = Some((emitted, Arc::clone(&check)));
            if let Some(equity) = equity {
                if !pending.valuation_overflow {
                    pending
                        .valuations
                        .push_back((emitted, equity, Arc::clone(&check)));
                }
                pending.equity = Some((current.generation, emitted, equity));
            }
            // Spot collateral can change without refreshing the perp book.
            // Never refresh liquidation prices from an old cached perp state.
            if new_positions {
                pending.discrepancy = Some(Arc::clone(&check));
                pending.positions = Some(Arc::clone(&check));
                pending.liquidations = Some(check);
            }
            drop(pending);
            // Accept the evidence before waiting on telemetry readers. Both
            // publishers lock telemetry before the report queue. A delayed
            // writer cannot replace a newer report or a committed snapshot.
            if let Some(equity) = equity {
                let mut latest = self.latest_equity_usdc.write();
                let pending = self.position_check.read();
                if pending.equity == Some((current.generation, emitted, equity))
                    && self.connection.state().generation == current.generation
                {
                    *latest = Some(equity);
                }
            }
            self.ledger_updated.notify_waiters();
            if notify {
                self.account_activity.notify_one();
            }
        } else if let Some(equity) = equity {
            self.set_latest_equity_usdc(equity);
        }
        Ok(())
    }

    /// Local emission stamp of the private ledger evidence awaiting verification.
    #[must_use]
    pub fn private_ledger_stamp(&self) -> Option<UnixNanos> {
        self.position_check
            .read()
            .ledger_basis
            .as_ref()
            .map(|(time, _)| *time)
    }

    pub fn valuation_overflow(&self) -> bool {
        self.position_check.read().valuation_overflow
    }

    /// One audit alert per incident, independent of snapshot recovery.
    pub fn take_valuation_overflow_alert(&self) -> bool {
        let mut pending = self.position_check.write();
        if pending.overflow_alerts == 0 {
            return false;
        }
        pending.overflow_alerts -= 1;
        true
    }

    /// Return an unqueued audit record for the next observer tick.
    pub fn retry_valuation_overflow_alert(&self) {
        self.position_check.write().overflow_alerts += 1;
    }

    /// Return only the exact account event and valuation basis. Discard a
    /// report from a prior socket or one still missing its corresponding fill.
    ///
    /// # Errors
    /// Returns an overflow even for an absent emission until a fresh snapshot commits.
    pub fn take_account_valuation(
        &self,
        emitted: UnixNanos,
        cache: &Cache,
        account: AccountId,
        venue: Venue,
    ) -> Result<Option<(Decimal, LiquidationSnapshot)>, ValuationOverflow> {
        let (_, equity, check) = {
            let mut pending = self.position_check.write();
            if pending.valuation_overflow {
                return Err(ValuationOverflow);
            }
            let Some(entry) = pending
                .valuations
                .iter()
                .position(|v| v.0 == emitted)
                .and_then(|index| pending.valuations.remove(index))
            else {
                return Ok(None);
            };
            entry
        };
        let mut snapshot = LiquidationSnapshot {
            ts_ns: if check.ts_ns == 0 {
                emitted.as_u64()
            } else {
                check.ts_ns
            },
            ..Default::default()
        };
        if !check.matches_cache(cache, account, venue, Some(&mut snapshot)) {
            return Ok(None);
        }
        let connection = self.connection.state();
        Ok(
            (connection.ready && connection.generation == check.generation)
                .then_some((equity, snapshot)),
        )
    }

    pub(crate) fn note_mark_only(&self, state: &crate::http::models::ClearinghouseState) {
        let conn = self.connection.state();
        let mut pending = self.position_check.write();
        if !conn.ready
            || self.connection.state().generation != conn.generation
            || pending.last_time.is_some_and(|(generation, time)| {
                generation == conn.generation && state.time.is_none_or(|t| t < time)
            })
        {
            return;
        }
        let check = PositionCheck::from_state(
            state,
            conn.generation,
            self.private_revision(),
            LedgerFingerprint::default(),
        );
        pending.liquidations = Some(Arc::new(check));
        self.account_activity.notify_one();
    }

    pub fn position_discrepancy_pending(
        &self,
        cache: &Cache,
        account: AccountId,
        venue: Venue,
    ) -> bool {
        self.position_check
            .read()
            .discrepancy
            .as_ref()
            .is_some_and(|check| {
                check.generation == self.connection.state().generation
                    && check.revision == self.private_revision()
                    && !check.matches_cache(cache, account, venue, None)
            })
    }

    pub fn take_position_discrepancy(
        &self,
        cache: &Cache,
        account: AccountId,
        venue: Venue,
    ) -> bool {
        let Some(check) = self.position_check.write().discrepancy.take() else {
            return false;
        };
        if check.generation != self.connection.state().generation
            || check.revision != self.private_revision()
        {
            return false;
        }
        !check.matches_cache(cache, account, venue, None)
    }

    /// Consume the latest default-DEX prices independently of discrepancy
    /// checks. Merge by instrument: zero clears an unavailable price, and
    /// absence carries no information about positions on any named DEX.
    pub fn take_liquidation_snapshot(
        &self,
        cache: &Cache,
        account_id: AccountId,
        venue: Venue,
    ) -> Option<LiquidationSnapshot> {
        let check = self.position_check.write().liquidations.take()?;
        let current = || {
            let conn = self.connection.state();
            conn.ready
                && conn.generation == check.generation
                && self.private_revision() == check.revision
        };
        let mut snapshot = LiquidationSnapshot {
            ts_ns: check.ts_ns,
            ..Default::default()
        };
        if !current()
            || !check.matches_cache(cache, account_id, venue, Some(&mut snapshot))
            || !current()
        {
            return None;
        }
        // Do not publish an older update if a newer one arrived during the cache read.
        self.position_check
            .read()
            .liquidations
            .is_none()
            .then_some(snapshot)
    }

    /// Release startup reports only once the engine and risk gate have applied them.
    pub fn confirm_account_snapshot(&self, generation: u64) {
        if generation == u64::MAX {
            // Invalidate any in-flight private read as well as opening leases.
            self.request_order_verification();
            return;
        }
        if self
            .opening
            .account_snapshot_epoch()
            .is_some_and(|(g, _)| g == generation)
        {
            return;
        }
        // A generation alone cannot certify a read started after a gap.
        let revision = self.private_revision();
        if !self.valuation_overflow() {
            self.confirm_account_snapshot_if_current(generation, revision);
        }
    }

    /// Commit the checked snapshot under the same lock that revokes it on
    /// an uncertain correction. A read started before a fallback cancel must
    /// never release the opening fence, even for a single writer poll.
    pub fn confirm_account_snapshot_if_current(&self, generation: u64, revision: u64) -> bool {
        self.publish_snapshot(generation, revision, &mut self.position_check.write())
    }

    /// Only a report bound to a private ledger can explain newer cache
    /// balances. Keep rejecting unpaired callbacks or local mutations.
    pub fn has_private_valuation(&self, read: &AccountVerification, emitted: UnixNanos) -> bool {
        let pending = self.position_check.read();
        pending.ledger_basis.as_ref().is_some_and(|(stamp, check)| {
            *stamp >= emitted
                && check.generation == read.generation
                && check.revision == read.revision
                && check.ledger_basis == read.ledger_basis
        })
    }

    /// Check before the portfolio update, then again at publication.
    ///
    /// # Errors
    /// Rejects a private position or valuation inconsistent with this read.
    pub fn check_reconciled_account(
        &self,
        read: &AccountVerification,
        cache: &Cache,
    ) -> Result<(), String> {
        self.check_private_image(&mut self.position_check.write(), read, cache)
    }

    fn check_private_image(
        &self,
        pending: &mut PendingPositionChecks,
        read: &AccountVerification,
        cache: &Cache,
    ) -> Result<(), String> {
        let connection = self.connection.state();
        if !connection.ready
            || connection.generation != read.generation
            || read.revision == u64::MAX
            || self.private_revision() != read.revision
        {
            return Err("Execution changed before confirming account snapshot".into());
        }
        let positions_changed = pending.positions.as_ref().is_some_and(|check| {
            check.generation == read.generation
                && check.revision == read.revision
                && !check.matches_cache(cache, read.account, read.venue, None)
        });
        let ledger_changed = pending.ledger_basis.as_ref().filter(|(emitted, check)| {
            check.generation == read.generation
                && (*emitted > read.boundary
                    || pending.conflict_generation == Some(read.generation))
                && check.ledger_basis != read.ledger_basis
        });
        if let Some((_, check)) = ledger_changed {
            check.ledger_basis.log_changes(&read.ledger_basis);
            pending.conflict_generation = Some(read.generation);
        }
        if positions_changed || ledger_changed.is_some() {
            self.opening.confirm_account_snapshot(u64::MAX);
            self.account_activity.notify_one();
            return Err(if positions_changed {
                "Private positions disagree with account snapshot, retrying".into()
            } else {
                "Account ledger changed during snapshot collection, retrying".into()
            });
        }
        Ok(())
    }

    /// Commit one complete HTTP read against the reconciled position cache.
    /// The synchronous risk update must not re-enter the private report gates.
    ///
    /// # Errors
    /// Rejects stale or conflicting reads without consuming private evidence.
    pub fn commit_reconciled_account(
        &self,
        read: &AccountVerification,
        cache: &Cache,
        sync_risk: impl FnOnce(Decimal, Option<LiquidationSnapshot>) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut latest = self.latest_equity_usdc.write();
        let mut pending = self.position_check.write();
        // A WS writer may already have accepted a report but still be
        // waiting for telemetry readers. Preserve it even on rejection.
        if let Some((source, _, value)) = pending.equity
            && source == self.connection.state().generation
        {
            *latest = Some(value);
        }
        self.check_private_image(&mut pending, read, cache)?;
        // Keep private reports serialized, but allow an uncertain correction
        // to revoke immediately. Publication rechecks its revision under lock.
        // Match the valuation and prices to the very same private report.
        // Spot callbacks may carry an older cached perp image.
        let mut effective_equity = read.equity;
        let mut update = None;
        if let Some((generation, emitted, equity)) = pending.equity
            && generation == read.generation
            && emitted > read.boundary
            && let Some((stamp, check)) = &pending.ledger_basis
            && *stamp == emitted
            && check.revision == read.revision
            && check.ts_ns >= read.clearinghouse_ns
        {
            let mut prices = LiquidationSnapshot {
                ts_ns: check.ts_ns,
                ..Default::default()
            };
            if !check.matches_cache(cache, read.account, read.venue, Some(&mut prices)) {
                return Err("Private positions disagree with account snapshot, retrying".into());
            }
            effective_equity = equity;
            update = Some(prices);
        }
        sync_risk(effective_equity, update)?;
        if !self.publish_snapshot(read.generation, read.revision, &mut pending) {
            return Err("Execution changed while confirming account snapshot".into());
        }
        *latest = Some(effective_equity);
        pending.ledger_basis = None;
        pending.equity = None;
        pending.positions = None;
        pending.discrepancy = None;
        pending.conflict_generation = None;
        self.reconciled.send_replace(Some(read.generation));
        log::info!(
            "Account snapshot committed generation={} revision={}",
            read.generation,
            read.revision
        );
        Ok(())
    }

    fn publish_snapshot(
        &self,
        generation: u64,
        revision: u64,
        pending: &mut PendingPositionChecks,
    ) -> bool {
        // Only this final validation and publication need the correction
        // lock. Its writers never wait on the private report lock.
        let mut state = self.corrections.lock();
        let connection = self.connection.state();
        if !connection.ready
            || connection.generation != generation
            || revision == u64::MAX
            || self.mirror_error().is_some()
            || (!state.overfills.is_empty() && state.overfills_checked != Some(revision))
        {
            return false;
        }
        if !self
            .opening
            .confirm_snapshot_if(generation, || self.private_revision() == revision)
        {
            return false;
        }
        pending.valuation_overflow = false;
        if state.verify {
            state.overfills.clear();
            state.overfills_checked = None;
            state.verify = false;
            if state.active == 0 {
                self.correction_gate
                    .open(self.correction_gate.state().generation);
            }
        }
        true
    }

    pub(crate) fn note_overfill(&self, cid: ClientOrderId, cumulative: Quantity) {
        let mut state = self.corrections.lock();
        self.correction_gate.close();
        state.verify = true;
        state.overfills.insert(cid, cumulative);
        state.overfills_checked = None;
        self.request_order_verification();
    }

    /// Check actual executions before Nautilus infers any position adjustments.
    /// A stale flat snapshot must never synthesize a counter-trade to an overfill.
    /// Other instruments can still use ordinary reconnect reconciliation.
    ///
    /// # Errors
    ///
    /// Returns an error while a reported trade or its venue position is missing.
    pub fn check_overfilled_positions(
        &self,
        cache: &Cache,
        mass: &ExecutionMassStatus,
        revision: u64,
    ) -> anyhow::Result<()> {
        let mut state = self.corrections.lock();
        if state.overfills.is_empty() {
            return Ok(());
        }
        state.overfills_checked = None;
        anyhow::ensure!(
            self.private_revision() == revision,
            "Stale overfill snapshot"
        );
        let overfills = state.overfills.clone();
        drop(state);
        let deltas = position_deltas(cache, mass);
        for (&cid, &quantity) in &overfills {
            let order = cache.order(&cid).context("Missing overfilled order")?;
            anyhow::ensure!(
                order.account_id() == Some(mass.account_id)
                    && order.instrument_id().venue == mass.venue
                    && order.filled_qty() >= quantity,
                "Waiting for overfill on {cid}"
            );
            let id = order.instrument_id();
            anyhow::ensure!(
                deltas.get(&id).is_none_or(Decimal::is_zero),
                "Waiting for position {id} to reflect the overfill on {cid}"
            );
        }
        let mut state = self.corrections.lock();
        anyhow::ensure!(
            self.private_revision() == revision && state.overfills == overfills,
            "Overfills changed during verification"
        );
        state.overfills_checked = Some(revision);
        Ok(())
    }

    pub(crate) fn begin_correction(&self) -> CorrectionHold {
        let mut state = self.corrections.lock();
        if state.active == 0 {
            self.correction_gate.close();
        }
        state.active += 1;
        CorrectionHold {
            gates: self.clone(),
            confirmed: false,
        }
    }

    pub fn out_of_scope_position(&self) -> Option<crate::websocket::client::OutOfScopeDexPosition> {
        self.mirror.read().outside.first().cloned()
    }

    pub fn mirror_error(&self) -> Option<String> {
        let health = self.mirror.read();
        health
            .scope_error
            .clone()
            .or_else(|| health.outside.first().map(ToString::to_string))
    }

    pub fn revoke_account_snapshot(&self) {
        self.request_order_verification();
    }

    fn request_order_verification(&self) {
        // Advance before revoking so a stale publication fails its private
        // revision check or its CAS. Never wait for position_check here:
        // risk sync holds it until publication.
        self.advance_private_revision();
        self.opening.confirm_account_snapshot(u64::MAX);
        self.account_activity.notify_one();
    }

    /// Returns whether Hyperliquid `scheduleCancel` (DMS) is currently armed.
    #[must_use]
    pub fn is_dms_armed(&self) -> bool {
        self.dms_armed.load(std::sync::atomic::Ordering::Acquire) && self.opening.dms_ready()
    }

    /// Account-local telemetry. Does not acquire transport permits or issue requests.
    #[must_use]
    pub fn execution_health(&self) -> Value {
        let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ms();
        let connection = self.connection.state();
        let recovery = self.recovery.state();
        let since = if recovery.ready {
            recovery.opened_ns / 1_000_000
        } else {
            self.recovering_since_ms.load(Ordering::Acquire)
        };
        let dms = self.opening.dms_deadline();
        let mirror = self.mirror.read();
        serde_json::json!({
            "perp_dex_scope": mirror.scope,
            "mirror_status": mirror.status,
            "out_of_scope_position": mirror.outside.first(),
            "scope_error": mirror.scope_error,
            "connected": connection.ready,
            "connection_generation": connection.generation,
            "opening_ready": connection.ready && recovery.ready && self.opening.state().ready
                && self.correction_gate.state().ready && self.address_quota.normal_ready(),
            "amendment_verified": self.correction_gate.state().ready,
            "account_snapshot_current": self.opening.account_snapshot_current(),
            "recovery": {
                "ready": recovery.ready,
                "generation": recovery.generation,
                "age_ms": now.saturating_sub(since),
            },
            "dms": {
                "configured": dms.is_some(),
                "armed": self.is_dms_armed(),
                "deadline_ms": dms.filter(|&value| value != 0),
                "refresh_failures": self.dms_refresh_failures.load(Ordering::Relaxed),
            },
            "address_quota": self.address_quota.health(),
        })
    }

    /// Updates the latest true account equity snapshot in USDC.
    pub fn set_latest_equity_usdc(&self, equity: Decimal) {
        *self.latest_equity_usdc.write() = Some(equity);
    }

    /// Returns the latest true account equity snapshot in USDC, if received.
    #[must_use]
    pub fn latest_equity_usdc(&self) -> Option<Decimal> {
        *self.latest_equity_usdc.read()
    }

    /// Sets whether opening orders are paused (`halt` / `resume`).
    pub fn set_opening_paused(&self, paused: bool) {
        if paused {
            self.opening.close();
        } else {
            self.opening.open(self.opening.state().generation);
        }
    }

    /// Marks the connection gate open on its current generation.
    pub fn mark_connected(&self) {
        self.connection.open(self.connection.state().generation);
    }

    /// Marks the connection and recovery gates closed immediately upon disconnect.
    pub fn mark_disconnected(&self) {
        self.connection.close();
        self.startup_progress.clear_startup_handoffs();
        self.mark_recovering();
        if self.opening.dms_deadline().is_some() {
            // A previous connection's acknowledgement cannot authorize a new opening.
            // Keep dms_armed for graceful disarm of a possibly live venue timer.
            self.opening.set_dms_deadline(0);
        }
    }

    /// Marks execution reconciliation complete, opening the recovery gate on its current generation.
    pub fn mark_recovery_ready(&self) {
        self.recovery.open(self.recovery.state().generation);
    }

    /// Closes the recovery gate until reconciliation completes.
    pub fn mark_recovering(&self) {
        self.recovering_since_ms.store(
            nautilus_core::time::get_atomic_clock_realtime().get_time_ms(),
            Ordering::Release,
        );
        self.recovery.close();
    }

    /// Velo pairs the execution client with its data connection at registration.
    /// Standalone upstream clients have no Velo market or admission metadata.
    #[must_use]
    pub fn with_market_gate(mut self, market: OrderGate) -> Self {
        self.market = Some(market);
        self
    }

    /// Acquires an [`OrderGuard`] for an order submission or modification.
    ///
    /// All orders need a recovered execution connection. Openings additionally
    /// need account, amendment and (for Velo) market readiness.
    ///
    /// # Errors
    ///
    /// Returns the first closed [`OrderDenial`].
    pub fn acquire_order_guard(&self, opens_exposure: bool) -> Result<OrderGuard, OrderDenial> {
        let mut gates = Vec::with_capacity(5);
        gates.push(self.connection.clone());
        gates.push(self.recovery.clone());
        if opens_exposure {
            gates.push(self.opening.clone());
            gates.push(self.correction_gate.clone());
            gates.extend(self.market.iter().cloned());
        }
        OrderGuard::acquire(gates)
    }

    /// Pin each opening leg's strategy generation through the final WS write.
    /// A pure reduction has no opening legs and needs only connection and recovery.
    pub fn acquire_strategy_order_guard(
        &self,
        openings: impl IntoIterator<Item = (StrategyId, UnixNanos)>,
    ) -> Result<OrderGuard, OrderDenial> {
        self.acquire_command_guard_inner(
            openings.into_iter().map(|(sid, at)| (sid, at, None)),
            None,
        )
    }

    pub(crate) fn acquire_command_guard<'a>(
        &self,
        openings: impl IntoIterator<Item = (StrategyId, UnixNanos, Option<&'a Params>)>,
    ) -> Result<OrderGuard, OrderDenial> {
        self.acquire_command_guard_inner(openings, self.market.as_ref())
    }

    fn acquire_command_guard_inner<'a>(
        &self,
        openings: impl IntoIterator<Item = (StrategyId, UnixNanos, Option<&'a Params>)>,
        market: Option<&OrderGate>,
    ) -> Result<OrderGuard, OrderDenial> {
        let mut legs = openings.into_iter().peekable();
        let mut guard = self.acquire_order_guard(legs.peek().is_some())?;
        for (sid, created, params) in legs {
            guard.bind_strategy(&self.opening, sid.as_str(), created.as_u64())?;
            if let Some(market) = market {
                guard = guard.bind_admission(market, &self.opening, params)?;
            }
        }
        guard.check()?;
        Ok(guard)
    }

    /// Acquires a connection-only [`OrderGuard`] for cancellations and non-order actions.
    ///
    /// # Errors
    ///
    /// Returns [`OrderDenial::Disconnected`] when the WebSocket is not active.
    pub fn acquire_cancel_guard(&self) -> Result<OrderGuard, OrderDenial> {
        OrderGuard::acquire([self.connection.clone()])
    }
}

/// Shared handle to a constructed [`crate::execution::HyperliquidExecutionClient`]'s transport and gates.
///
/// Back-filled into [`HyperliquidExecutionHandleSlot`] during `LiveNodeBuilder::build()` so
/// venue extensions share the exact same WebSocket connection, shared `ActionWriter`,
/// HTTP signer, and `OrderGate`s as standard Nautilus `TradingCommand`s.
#[derive(Clone, Debug)]
pub struct HyperliquidExecutionHandle {
    pub perp_dex_scope: PerpDexScope,
    pub ws_client: HyperliquidWebSocketClient,
    pub http_client: HyperliquidHttpClient,
    pub gates: HyperliquidExecutionGates,
    pub account_address: String,
    pub account_id: AccountId,
    pub environment: HyperliquidEnvironment,
}

fn position_deltas(cache: &Cache, mass: &ExecutionMassStatus) -> HashMap<InstrumentId, Decimal> {
    let mut net = HashMap::<_, Decimal>::new();
    for p in cache.positions_open_refs(Some(&mass.venue), None, None, Some(&mass.account_id), None)
    {
        *net.entry(p.instrument_id).or_default() += p.signed_decimal_qty();
    }
    for (id, rows) in mass.position_reports() {
        for row in rows {
            *net.entry(id).or_default() -= row.signed_decimal_qty;
        }
    }
    net
}

impl HyperliquidExecutionHandle {
    /// Native trade ID and optional WS parent hint for a cached WS/REST execution.
    #[must_use]
    pub fn native_fill_identity(
        &self,
        fill: &nautilus_model::events::OrderFilled,
    ) -> Option<(u64, Option<u64>)> {
        self.native_fill_boundary(fill)
            .map(|(tid, parent, _)| (tid, parent))
    }

    /// The same validated WS/REST identity with its signed pre-fill position.
    #[must_use]
    pub fn native_fill_boundary(
        &self,
        fill: &nautilus_model::events::OrderFilled,
    ) -> Option<(u64, Option<u64>, Decimal)> {
        (fill.account_id == self.account_id)
            .then(|| self.http_client.fill_ids.native_identity(fill))
            .flatten()
    }

    /// Collect one native snapshot after the private stream has replayed the gap.
    /// Balances and position reports use the same clearinghouse responses.
    ///
    /// # Errors
    ///
    /// Returns an error if any required account data cannot be resolved.
    pub async fn reconnect_snapshot(&self, client_id: ClientId) -> anyhow::Result<AccountSnapshot> {
        self.http_client
            .current_execution_snapshot(&self.account_address, &self.ws_client, client_id)
            .await
    }

    /// Runtime mass-status processing can report a discrepancy without repairing it.
    /// Do not reopen on a missing terminal event or a fill still in the WS queue.
    ///
    /// # Errors
    ///
    /// Returns an error while the native cache has not caught up to the reconnect report.
    pub fn check_reconnect_cache(
        &self,
        cache: &Cache,
        mass: &ExecutionMassStatus,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            mass.account_id == self.account_id,
            "Unexpected reconnect account"
        );
        let venue = Some(&mass.venue);
        let account = Some(&self.account_id);
        let mut orders = mass.order_reports();
        orders.retain(|_, row| !row.order_status.is_closed());
        for order in cache.orders_open_refs(venue, None, None, account, None) {
            let oid = order
                .venue_order_id()
                .context("Open order without venue ID")?;
            let row = orders
                .swap_remove(&oid)
                .with_context(|| format!("Waiting for terminal event for {oid}"))?;
            anyhow::ensure!(
                order.instrument_id() == row.instrument_id
                    && Some(order.order_side()) == row.order_side
                    && order.is_reduce_only() == row.reduce_only
                    && order.leaves_qty().as_decimal()
                        == row.quantity.as_decimal() - row.filled_qty.as_decimal()
                    && order.price().is_none_or(|price| Some(price) == row.price)
                    && order.trigger_price() == row.trigger_price,
                "Open order {oid} has not reconciled"
            );
        }
        anyhow::ensure!(
            orders.is_empty(),
            "Open orders missing from execution cache"
        );
        for (id, delta) in position_deltas(cache, mass) {
            if !delta.is_zero() {
                let instrument = cache
                    .instrument(&id)
                    .context("Missing position instrument")?;
                anyhow::ensure!(
                    !matches!(instrument, InstrumentAny::CryptoPerpetual(_)),
                    "Position {id} has not reconciled"
                );
            }
        }
        Ok(())
    }

    /// Returns a cloned WS client armed with `order_guard` (and `opening_guard` when opening).
    ///
    /// # Errors
    ///
    /// Returns the first closed [`OrderDenial`].
    pub fn guarded_ws_for_order(
        &self,
        opens_exposure: bool,
    ) -> Result<HyperliquidWebSocketClient, OrderDenial> {
        let guard = self.gates.acquire_order_guard(opens_exposure)?;
        let mut ws = self.ws_client.clone().with_order_guard(guard);
        if opens_exposure {
            ws = ws.with_opening_guard(OrderGuard::acquire([self.gates.opening.clone()]));
        }
        Ok(ws)
    }

    /// Returns a cloned WS client armed with a connection-only action guard.
    ///
    /// # Errors
    ///
    /// Returns [`OrderDenial::Disconnected`] when disconnected.
    pub fn guarded_ws_for_action(&self) -> Result<HyperliquidWebSocketClient, OrderDenial> {
        let guard = self.gates.acquire_cancel_guard()?;
        Ok(self.ws_client.clone().with_action_guard(guard))
    }

    /// Posts a Hyperliquid extension action (`TwapPlace`, `TwapCancel`, `UpdateLeverage`,
    /// `UpdateIsolatedMargin`, etc.) through the shared `ActionWriter` and `OrderGate`s.
    ///
    /// # Errors
    ///
    /// Returns an [`crate::http::error::Error::OrderNotSent`] immediately when gated,
    /// or transport/venue errors from the WebSocket post.
    pub async fn post_extension_action(
        &self,
        action: &HyperliquidExchangeAction,
    ) -> HyperliquidResult<HyperliquidExchangeResponse> {
        self.post_extension_action_with_pre_send_guard(action, None)
            .await
    }

    /// Posts a Hyperliquid extension action with an optional quote guard and deadline enforced at every
    /// pre-dispatch wait point (persistence barriers, action queue, rate limiter, and final
    /// pre-socket check) without shortening the post-dispatch venue receipt timeout.
    ///
    /// # Errors
    ///
    /// Returns an [`crate::http::error::Error::OrderNotSent`] immediately when gated or when
    /// the quote guard expires before the WebSocket write, or transport/venue errors.
    pub async fn post_extension_action_with_pre_send_guard(
        &self,
        action: &HyperliquidExchangeAction,
        pre_send_guard: Option<OrderGuard>,
    ) -> HyperliquidResult<HyperliquidExchangeResponse> {
        self.ws_client
            .check_action_scope(&self.http_client, action)?;
        let ws = match action {
            HyperliquidExchangeAction::Order { .. }
            | HyperliquidExchangeAction::Modify { .. }
            | HyperliquidExchangeAction::BatchModify { .. }
            | HyperliquidExchangeAction::TrailingStop { .. }
            | HyperliquidExchangeAction::TwapPlace { .. } => {
                let opens = crate::websocket::client::opens_exposure(action);
                let mut guard = self
                    .gates
                    .acquire_order_guard(opens)
                    .map_err(crate::http::error::Error::OrderNotSent)?;
                if let Some(book_guard) = pre_send_guard {
                    guard.extend(&book_guard);
                    guard
                        .check()
                        .map_err(crate::http::error::Error::OrderNotSent)?;
                }
                let mut ws = self.ws_client.clone().with_order_guard(guard);
                if opens {
                    ws = ws.with_opening_guard(OrderGuard::acquire([self.gates.opening.clone()]));
                }
                ws
            }
            _ => self
                .guarded_ws_for_action()
                .map_err(crate::http::error::Error::OrderNotSent)?,
        };
        ws.post_action_exec(&self.http_client, action).await
    }

    /// Fetches `frontendOpenOrders` (which includes `isPositionTpsl`) for the account.
    ///
    /// # Errors
    ///
    /// Returns any HTTP transport or API error.
    pub async fn frontend_open_orders(&self, dex: Option<&str>) -> HyperliquidResult<Value> {
        match dex {
            Some(dex) => {
                self.http_client
                    .info_frontend_open_orders_for_dex(&self.account_address, Some(dex))
                    .await
            }
            None => {
                self.http_client
                    .info_frontend_open_orders(&self.account_address)
                    .await
            }
        }
    }

    /// Sends a Hyperliquid `batchModify` action through the shared guarded `ActionWriter`.
    ///
    /// # Errors
    ///
    /// Returns `OrderNotSent` when gated or any transport/venue error.
    pub async fn batch_modify_orders(
        &self,
        modifies: Vec<HyperliquidExchangeModifyOrderRequest>,
        expires_after: Option<u64>,
    ) -> HyperliquidResult<HyperliquidExchangeResponse> {
        let opens_exposure = modifies.iter().any(|m| !m.order.reduce_only);
        let ws = self
            .guarded_ws_for_order(opens_exposure)
            .map_err(crate::http::error::Error::OrderNotSent)?;
        let action = HyperliquidExchangeAction::BatchModify { modifies };
        ws.post_action_exec_with_expires_after(&self.http_client, &action, expires_after)
            .await
    }

    /// Sends a raw Hyperliquid info request through the shared HTTP client.
    ///
    /// # Errors
    ///
    /// Returns any HTTP transport or API error.
    pub async fn send_info_request_raw(&self, request: &InfoRequest) -> HyperliquidResult<Value> {
        self.http_client.send_info_request_raw(request).await
    }
}

/// Thread-safe slot populated with [HyperliquidExecutionHandle] when the execution client is built.
#[derive(Clone, Debug, Default)]
pub struct HyperliquidExecutionHandleSlot {
    handle: Arc<RwLock<Option<HyperliquidExecutionHandle>>>,
}

impl HyperliquidExecutionHandleSlot {
    /// Creates an empty slot.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores the constructed handle in the slot.
    pub fn set(&self, handle: HyperliquidExecutionHandle) {
        *self.handle.write() = Some(handle);
    }

    /// Returns a cloned handle if the execution client has been constructed.
    #[must_use]
    pub fn get(&self) -> Option<HyperliquidExecutionHandle> {
        self.handle.read().clone()
    }
}

/// Velo runtime hooks passed to [`crate::execution::HyperliquidExecutionClient::new_with_velo`]
/// and [`crate::factories::HyperliquidExecutionClientFactory::with_velo_config`].
#[derive(Clone, Debug)]
pub struct HyperliquidExecutionVeloConfig {
    pub perp_dex_scope: PerpDexScope,
    /// Shared WebSocket in-flight action concurrency limit (default: 24).
    pub action_limit: usize,
    /// Shared `connection` / `recovery` / `opening` gates.
    pub gates: HyperliquidExecutionGates,
    /// Slot populated with the live handle when the execution client is constructed.
    pub handle_slot: HyperliquidExecutionHandleSlot,
    /// If `true`, `connect()` opens `recovery` automatically once initial WS + account setup completes.
    /// Set to `false` when an external host (like `LiveNodeHost`) opens `recovery` only after
    /// `perform_startup_reconciliation()` succeeds.
    pub auto_open_recovery_on_connect: bool,
    /// Optional default order TTL in milliseconds translated to Hyperliquid `expiresAfter`.
    pub default_order_ttl_ms: Option<u64>,
}

impl Default for HyperliquidExecutionVeloConfig {
    fn default() -> Self {
        Self {
            perp_dex_scope: PerpDexScope::AutoAll,
            action_limit: DEFAULT_WS_ACTION_LIMIT,
            gates: HyperliquidExecutionGates::new(),
            handle_slot: HyperliquidExecutionHandleSlot::new(),
            auto_open_recovery_on_connect: true,
            default_order_ttl_ms: None,
        }
    }
}

/// Market-data health gates for [`crate::data::HyperliquidDataClient`].
#[derive(Clone, Debug)]
pub struct HyperliquidDataGates {
    pub(crate) subscriptions: Arc<RwLock<Option<nautilus_network::websocket::SubscriptionState>>>,
    pub startup_progress: StartupProgress,
    /// Global market-data WebSocket readiness gate.
    pub market: OrderGate,
    /// Per-instrument freshness gates (closed on stale stream or disconnect, opened on fresh data).
    instruments: Arc<DashMap<InstrumentId, OrderGate>>,
    /// Tracks whether the market-data socket is currently connected.
    connected: Arc<AtomicBool>,
}

impl Default for HyperliquidDataGates {
    fn default() -> Self {
        Self::new()
    }
}

impl HyperliquidDataGates {
    pub fn quote_confirmed(&self, coin: &str) -> bool {
        self.subscriptions.read().as_ref().is_some_and(|s| {
            s.confirmed()
                .get(&ustr::Ustr::from("bbo"))
                .is_some_and(|coins| coins.contains(&ustr::Ustr::from(coin)))
        })
    }

    /// Creates a new data gate tracker (initially closed until connected).
    #[must_use]
    pub fn new() -> Self {
        Self {
            startup_progress: StartupProgress::default(),
            subscriptions: Arc::default(),
            market: OrderGate::new(OrderDenial::MarketDisconnected),
            instruments: Arc::new(DashMap::new()),
            connected: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Returns (or creates) the freshness [`OrderGate`] for a specific instrument.
    #[must_use]
    pub fn instrument_gate(&self, instrument_id: InstrumentId) -> OrderGate {
        self.instruments
            .entry(instrument_id)
            .or_insert_with(|| {
                let gate = OrderGate::new(OrderDenial::MarketDisconnected);
                if self.connected.load(std::sync::atomic::Ordering::Acquire) {
                    gate.open(gate.state().generation);
                }
                gate
            })
            .clone()
    }

    /// Marks the data WebSocket connected.
    pub fn mark_connected(&self) {
        self.connected
            .store(true, std::sync::atomic::Ordering::Release);
        self.market.open(self.market.state().generation);
    }

    /// Marks the data WebSocket disconnected, closing global and per-instrument gates.
    pub fn mark_disconnected(&self) {
        self.connected
            .store(false, std::sync::atomic::Ordering::Release);
        self.market.close();
        for entry in self.instruments.iter() {
            entry.value().close();
        }
    }

    /// Marks an instrument's market stream stale, closing its freshness gate.
    pub fn mark_instrument_stale(&self, instrument_id: InstrumentId) {
        self.instrument_gate(instrument_id).close();
    }

    /// Marks an instrument's market stream fresh when a new market message arrives.
    pub fn mark_instrument_fresh(&self, instrument_id: InstrumentId) {
        if self.connected.load(std::sync::atomic::Ordering::Acquire) {
            let gate = self.instrument_gate(instrument_id);
            gate.open(gate.state().generation);
        }
    }
}

/// Handle populated when [`crate::data::HyperliquidDataClient`] is constructed.
#[derive(Clone, Debug)]
pub struct HyperliquidDataHandle {
    pub gates: HyperliquidDataGates,
    pub http_client: HyperliquidHttpClient,
    pub environment: HyperliquidEnvironment,
}

/// Thread-safe slot populated with [`HyperliquidDataHandle`] when the data client is built.
#[derive(Clone, Debug, Default)]
pub struct HyperliquidDataHandleSlot(Arc<RwLock<Option<HyperliquidDataHandle>>>);

impl HyperliquidDataHandleSlot {
    /// Creates an empty slot.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores the constructed handle in the slot.
    pub fn set(&self, handle: HyperliquidDataHandle) {
        *self.0.write() = Some(handle);
    }

    /// Returns a cloned handle if the data client has been constructed.
    #[must_use]
    pub fn get(&self) -> Option<HyperliquidDataHandle> {
        self.0.read().clone()
    }
}

/// Velo runtime hooks passed to [`crate::data::HyperliquidDataClient::new_with_velo`]
/// and [`crate::factories::HyperliquidDataClientFactory::with_velo_config`].
#[derive(Clone, Debug, Default)]
pub struct HyperliquidDataVeloConfig {
    pub gates: HyperliquidDataGates,
    pub handle_slot: HyperliquidDataHandleSlot,
}

/// Returns `true` when `params` requests whole-position dynamic TP/SL (`close_position = true`).
#[must_use]
pub fn is_close_position_params(params: Option<&Params>) -> bool {
    let Some(params) = params else {
        return false;
    };
    if params.get_bool(PARAMS_CLOSE_POSITION) == Some(true) {
        return true;
    }
    params
        .get_str(PARAMS_CLOSE_POSITION)
        .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
}

/// Parses an optional explicit Hyperliquid grouping override from command `params`.
#[must_use]
pub fn requested_grouping(params: Option<&Params>) -> Option<HyperliquidExchangeGrouping> {
    let raw = params?.get_str(PARAMS_GROUPING)?;
    match raw {
        "na" | "Na" => Some(HyperliquidExchangeGrouping::Na),
        "normalTpsl" | "NormalTpsl" => Some(HyperliquidExchangeGrouping::NormalTpsl),
        "positionTpsl" | "PositionTpsl" => Some(HyperliquidExchangeGrouping::PositionTpsl),
        _ => None,
    }
}

/// Applies whole-position (`sz="0"`) semantics to a Hyperliquid order request when
/// [`PARAMS_CLOSE_POSITION`] is requested.
///
/// # Errors
///
/// Returns an error if the order is not a reduce-only conditional trigger order.
pub fn apply_close_position_semantics(
    order: &OrderAny,
    request: &mut HyperliquidExchangePlaceOrderRequest,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        order.is_reduce_only(),
        "Whole-position TP/SL ({PARAMS_CLOSE_POSITION}) requires reduce_only=true"
    );
    anyhow::ensure!(
        matches!(
            order.order_type(),
            OrderType::StopMarket
                | OrderType::StopLimit
                | OrderType::MarketIfTouched
                | OrderType::LimitIfTouched
        ),
        "Whole-position TP/SL ({PARAMS_CLOSE_POSITION}) requires a conditional trigger order, got {:?}",
        order.order_type()
    );
    request.size = Decimal::ZERO;
    Ok(())
}

/// Protection leg kind parsed from Hyperliquid `frontendOpenOrders`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HyperliquidPositionProtectionKind {
    StopLoss,
    TakeProfit,
}

/// Whole-position protection order recognized from `frontendOpenOrders(isPositionTpsl)`.
#[derive(Clone, Debug)]
pub struct HyperliquidPositionProtectionOrder {
    pub kind: HyperliquidPositionProtectionKind,
    pub oid: u64,
    pub trigger: Price,
    /// Remaining venue size. Zero denotes Hyperliquid's dynamic whole-position size.
    pub quantity: Quantity,
    pub cloid: Option<String>,
    pub is_market: bool,
    pub is_position_tpsl: bool,
    pub report: OrderStatusReport,
}

/// Parses whole-position TP/SL orders from a `frontendOpenOrders` JSON payload.
///
/// Recognizes orders flagged with `isPositionTpsl: true` (with `origSz == 0`) as well as
/// any order whose `cloid` appears in `full_position_cloids`.
///
/// # Errors
///
/// Returns an error if the venue snapshot is malformed or violates expected invariants.
pub fn parse_frontend_position_tpsl_orders(
    response: Value,
    instrument: &dyn Instrument,
    account_id: AccountId,
    exit_side: OrderSide,
    full_position_cloids: &HashSet<String>,
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<HyperliquidPositionProtectionOrder>> {
    let Value::Array(rows) = response else {
        anyhow::bail!("Hyperliquid open orders response is not an array");
    };
    let coin = instrument.raw_symbol();
    let venue_side = match exit_side {
        OrderSide::Buy => "B",
        OrderSide::Sell => "A",
    };
    let mut orders = Vec::new();
    let mut oids = HashSet::new();

    for row in rows {
        let order_coin = row["coin"]
            .as_str()
            .context("An open order is missing its instrument")?;
        if order_coin != coin.as_str() {
            continue;
        }
        let tracked = row["cloid"]
            .as_str()
            .is_some_and(|cloid| full_position_cloids.contains(cloid));
        let is_position_tpsl = match row["isPositionTpsl"].as_bool() {
            Some(flag) => flag,
            None if tracked => true,
            None => anyhow::bail!("An open order is missing its isPositionTpsl flag"),
        };
        if !tracked && !is_position_tpsl {
            continue;
        }
        match row["side"].as_str() {
            Some(side @ ("A" | "B")) if side == venue_side => {}
            Some("A" | "B") => continue,
            _ => anyhow::bail!("A position TP/SL has an invalid side"),
        }
        let pending_reduce_only = row["isTrigger"].as_bool() == Some(true)
            && row["reduceOnly"].as_bool() == Some(true)
            && row["triggerActivated"].as_bool() != Some(true);
        let order: WsBasicOrderData =
            serde_json::from_value(row).context("Malformed position TP/SL order")?;
        if !tracked && !order.orig_sz.is_zero() {
            continue;
        }
        anyhow::ensure!(
            pending_reduce_only,
            "A position protection order is no longer a pending reduce-only trigger"
        );
        let (kind, is_market) = match order.order_type.as_deref() {
            Some("Stop Market") => (HyperliquidPositionProtectionKind::StopLoss, true),
            Some("Stop Limit") => (HyperliquidPositionProtectionKind::StopLoss, false),
            Some("Take Profit Market") => (HyperliquidPositionProtectionKind::TakeProfit, true),
            Some("Take Profit Limit") => (HyperliquidPositionProtectionKind::TakeProfit, false),
            _ => anyhow::bail!("A position TP/SL has an unknown trigger order type"),
        };
        anyhow::ensure!(
            order.oid != 0
                && oids.insert(order.oid)
                && order.timestamp.checked_mul(1_000_000).is_some(),
            "A position TP/SL has a missing, duplicate, or invalid venue identifier or timestamp"
        );
        if let Some(cloid) = &order.cloid {
            Cloid::from_hex(cloid).map_err(|e| anyhow::anyhow!("Invalid CLOID: {e}"))?;
        }
        let trigger_decimal = order
            .trigger_px
            .filter(|price| price.is_sign_positive() && !price.is_zero())
            .context("A position TP/SL is missing its positive trigger price")?;
        let trigger = Price::from_decimal_dp(trigger_decimal, instrument.price_precision())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        anyhow::ensure!(
            trigger.as_decimal() == trigger_decimal,
            "A position TP/SL trigger is outside the instrument price precision"
        );
        anyhow::ensure!(
            order.orig_sz >= order.sz && !(order.sz.is_zero() && !order.orig_sz.is_zero()),
            "A position TP/SL has an inconsistent remaining size"
        );
        let quantity = Quantity::from_decimal_dp(order.sz, instrument.size_precision())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        anyhow::ensure!(
            quantity.as_decimal() == order.sz,
            "A position TP/SL size is outside the instrument precision"
        );
        let report = parse_order_status_report_from_basic(
            &order,
            &HyperliquidOrderStatus::Open,
            instrument,
            account_id,
            ts_init,
        )
        .context("Could not interpret position TP/SL")?
        .with_trigger_type(TriggerType::MarkPrice);

        orders.push(HyperliquidPositionProtectionOrder {
            kind,
            oid: order.oid,
            trigger,
            quantity,
            cloid: order.cloid,
            is_market,
            is_position_tpsl,
            report,
        });
    }

    Ok(orders)
}

/// Converts a Nautilus [`OrderType::TrailingStopMarket`] order into a
/// [`HyperliquidExchangeAction::TrailingStop`] wire action.
///
/// # Errors
///
/// Returns an error if the instrument is not a perpetual, the order is not a
/// `TrailingStopMarket`, or retracement/activation parameters are invalid.
pub fn build_trailing_stop_action(
    order: &OrderAny,
    asset: u32,
    price_decimals: Option<u8>,
    normalize_prices: bool,
    params: Option<&Params>,
) -> anyhow::Result<HyperliquidExchangeAction> {
    let instrument_id = order.instrument_id();
    let symbol = instrument_id.symbol.as_str();
    let product_type = HyperliquidProductType::from_symbol(symbol).map_err(|_| {
        anyhow::anyhow!("Unsupported instrument symbol for trailing stop: {symbol}")
    })?;
    anyhow::ensure!(
        product_type == HyperliquidProductType::Perp,
        "Trailing stops require a perpetual market"
    );

    let OrderAny::TrailingStopMarket(trailing) = order else {
        anyhow::bail!(
            "Expected TrailingStopMarket order, got {:?}",
            order.order_type()
        );
    };

    let size = order.quantity().as_decimal().normalize();
    anyhow::ensure!(
        size.is_sign_positive() && !size.is_zero(),
        "Trailing stop size must be positive"
    );

    let retracement = if let Some(pct_str) =
        params.and_then(|p| p.get_str(PARAMS_TRAILING_RETRACEMENT_PCT))
    {
        let pct =
            Decimal::from_str_exact(pct_str).context("Invalid trailing_retracement_pct decimal")?;
        anyhow::ensure!(
            pct.is_sign_positive() && !pct.is_zero(),
            "Trailing retracement percentage must be positive"
        );
        HyperliquidTrailingRetracement::Percent(pct.normalize())
    } else if let Some(px_str) = params.and_then(|p| p.get_str(PARAMS_TRAILING_RETRACEMENT_PX)) {
        let px =
            Decimal::from_str_exact(px_str).context("Invalid trailing_retracement_px decimal")?;
        anyhow::ensure!(
            px.is_sign_positive() && !px.is_zero(),
            "Trailing retracement price must be positive"
        );
        let wire_px = normalize_or_validate_wire_price(
            px,
            "Trailing retracement",
            price_decimals,
            normalize_prices,
        )?;
        HyperliquidTrailingRetracement::Price(wire_px)
    } else {
        match trailing.trailing_offset_type {
            TrailingOffsetType::BasisPoints => {
                let pct = trailing.trailing_offset / Decimal::from(100);
                anyhow::ensure!(
                    pct.is_sign_positive() && !pct.is_zero(),
                    "Trailing retracement percentage must be positive"
                );
                HyperliquidTrailingRetracement::Percent(pct.normalize())
            }
            TrailingOffsetType::Price => {
                anyhow::ensure!(
                    trailing.trailing_offset.is_sign_positive()
                        && !trailing.trailing_offset.is_zero(),
                    "Trailing retracement price must be positive"
                );
                let wire_px = normalize_or_validate_wire_price(
                    trailing.trailing_offset,
                    "Trailing retracement",
                    price_decimals,
                    normalize_prices,
                )?;
                HyperliquidTrailingRetracement::Price(wire_px)
            }
            other => {
                anyhow::bail!(
                    "Unsupported trailing offset type for Hyperliquid trailing stop: {other:?}"
                );
            }
        }
    };

    let activation_px = trailing
        .activation_price
        .map(|price| {
            anyhow::ensure!(
                price.is_positive(),
                "Trailing activation price must be positive"
            );
            normalize_or_validate_wire_price(
                price.as_decimal(),
                "Trailing activation price",
                price_decimals,
                normalize_prices,
            )
        })
        .transpose()?;

    Ok(HyperliquidExchangeAction::TrailingStop {
        asset,
        is_buy: order.order_side() == OrderSide::Buy,
        size,
        reduce_only: order.is_reduce_only(),
        retracement,
        activation_px,
    })
}

/// Outcome parsed from a Hyperliquid `trailingStop` exchange response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrailingStopResponseOutcome {
    /// Venue accepted the trailing stop and returned its positive venue order ID.
    Accepted(u64),
    /// Venue definitively rejected the trailing stop.
    Rejected(String),
    /// Response lacked a definitive OID or rejection message; reconcile before retrying.
    Ambiguous(String),
}

/// Extracts the acceptance OID or rejection message from a `trailingStop` exchange response.
#[must_use]
pub fn parse_trailing_stop_response(
    response: &HyperliquidExchangeResponse,
) -> TrailingStopResponseOutcome {
    match response {
        HyperliquidExchangeResponse::Status { status, response }
            if status == RESPONSE_STATUS_OK && response["type"] == "trailingStop" =>
        {
            let data = &response["data"];
            let error = data.get("error").or_else(|| data["status"].get("error"));
            match (data.get("oid"), error) {
                (Some(oid), None) => match oid.as_u64().filter(|id| *id > 0) {
                    Some(id) => TrailingStopResponseOutcome::Accepted(id),
                    None => TrailingStopResponseOutcome::Ambiguous(
                        "Hyperliquid trailing stop returned a non-positive order ID".to_string(),
                    ),
                },
                (None, Some(err)) => match err.as_str().filter(|msg| !msg.is_empty()) {
                    Some(msg) => TrailingStopResponseOutcome::Rejected(msg.to_string()),
                    None => TrailingStopResponseOutcome::Ambiguous(
                        "Hyperliquid trailing stop returned an empty error".to_string(),
                    ),
                },
                _ => TrailingStopResponseOutcome::Ambiguous(
                    "Hyperliquid trailing stop returned an unexpected response shape".to_string(),
                ),
            }
        }
        HyperliquidExchangeResponse::Error { error } => {
            TrailingStopResponseOutcome::Rejected(error.clone())
        }
        other => TrailingStopResponseOutcome::Ambiguous(format!(
            "Unexpected Hyperliquid trailing stop response: {other:?}"
        )),
    }
}

#[path = "dex_scope.rs"]
mod dex_scope;
pub use dex_scope::*;
