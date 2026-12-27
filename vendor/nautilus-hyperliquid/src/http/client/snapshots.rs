// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! Current-state reconciliation for the account-wide Hyperliquid execution client.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{Context, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::MarkPriceUpdate, identifiers::ClientId, reports::ExecutionMassStatus, types::Price,
};
use rust_decimal::Decimal;

use super::{
    AHashSet, ClearinghouseState, HYPERLIQUID_VENUE, HyperliquidHttpClient,
    HyperliquidOrderStatusEnum, HyperliquidProductType, Instrument, WsBasicOrderData,
    parse_order_status_report_from_basic, perp_dex_from_activity_coin,
};
use crate::{
    http::parse::parse_asset_position_status_report,
    velo::{AccountSnapshot, HyperliquidExecutionHandle},
    websocket::client::HyperliquidWebSocketClient,
};

#[derive(Default)]
pub(crate) struct StartupSnapshotHints {
    pub perp_dexs: Option<Vec<Option<super::PerpDex>>>,
    pub abstraction: Option<super::HyperliquidAccountAbstraction>,
}

type DexRows = BTreeMap<Option<String>, serde_json::Value>;

use nautilus_model::{
    identifiers::InstrumentId,
    reports::{OrderStatusReport, PositionStatusReport},
};

#[derive(Clone, Debug)]
pub struct ScopedExecutionSnapshot {
    pub dex: Option<String>,
    pub clearinghouse_ns: u64,
    pub mass: ExecutionMassStatus,
}

struct ParsedPositions {
    positions: Vec<PositionStatusReport>,
    marks: Vec<MarkPriceUpdate>,
    liquidation_prices: HashMap<InstrumentId, Decimal>,
    liquidation_times_ns: HashMap<InstrumentId, u64>,
    default_state: Option<ClearinghouseState>,
    named: BTreeMap<String, ClearinghouseState>,
    clearinghouse_ns: u64,
}

impl HyperliquidExecutionHandle {
    pub async fn verify_scoped_execution_snapshot(
        &self,
        client_id: ClientId,
        dex: Option<&str>,
        include_spot: bool,
    ) -> anyhow::Result<ScopedExecutionSnapshot> {
        HyperliquidWebSocketClient::observe_snapshot(Box::pin(
            self.http_client.scoped_execution_snapshot(
                &self.account_address,
                &self.ws_client,
                client_id,
                dex,
                include_spot,
            ),
        ))
        .await
    }

    /// Reread the union of the current directory and all builders discovered
    /// by this sweep. A DEX dropping out of the directory cannot certify it flat.
    pub async fn verify_execution_snapshot(
        &self,
        client_id: ClientId,
        required: &[String],
        touched_dexes: &[String],
    ) -> anyhow::Result<AccountSnapshot> {
        HyperliquidWebSocketClient::observe_snapshot(self.http_client.execution_snapshot(
            &self.account_address,
            &self.ws_client,
            client_id,
            (required, touched_dexes),
            None,
            None,
        ))
        .await
    }
}

impl HyperliquidHttpClient {
    // The activity window cannot establish that a named DEX has no resting orders.
    // Feed the same native reports to startup and reconnect, including inactive DEXes.
    pub(crate) async fn current_execution_snapshot(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
    ) -> anyhow::Result<AccountSnapshot> {
        self.observed_execution_snapshot(user, ws, client_id, None)
            .await
    }

    pub(crate) async fn startup_execution_snapshot(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
        hints: StartupSnapshotHints,
    ) -> anyhow::Result<AccountSnapshot> {
        self.observed_execution_snapshot(user, ws, client_id, Some(hints))
            .await
    }

    async fn observed_execution_snapshot(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
        hints: Option<StartupSnapshotHints>,
    ) -> anyhow::Result<AccountSnapshot> {
        let image = HyperliquidWebSocketClient::observe_snapshot(self.execution_snapshot(
            user,
            ws,
            client_id,
            (&[], &[]),
            None,
            hints,
        ))
        .await?;
        if let Some(error) = ws.account_gates().mirror_error() {
            anyhow::bail!(error)
        }
        Ok(image)
    }

    /// Finish this exact mirror read. An order-free, flat perp image needs
    /// spot positions but no collateral mode, equity or second directory.
    /// Any open perp still goes through the full paired valuation path.
    pub async fn execution_snapshot_from_sweep(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
        started: UnixNanos,
        orders: DexRows,
        states: DexRows,
    ) -> anyhow::Result<ExecutionMassStatus> {
        ensure!(
            orders.contains_key(&None)
                && orders
                    .values()
                    .all(|v| v.as_array().is_some_and(Vec::is_empty)),
            "Expected a complete empty order sweep"
        );
        HyperliquidWebSocketClient::snapshot_account_phase();
        if states
            .values()
            .all(|row| row["assetPositions"].as_array().is_some_and(Vec::is_empty))
        {
            let parsed = self.parse_dex_clearinghouse_positions(started, states)?;
            ensure!(
                parsed.default_state.is_some(),
                "Missing default clearinghouse"
            );
            let account = self.account_id.context("Account ID not set")?;
            let spot = self.info_spot_clearinghouse_state(user).await?;
            ensure!(
                spot["balances"].is_array() && spot.get("error").is_none(),
                "Incomplete spot state"
            );
            let positions =
                self.spot_position_reports(&serde_json::from_value(spot)?, account, None);
            ensure!(positions.complete, "Incomplete spot position reports");
            let mut mass =
                ExecutionMassStatus::new(client_id, account, *HYPERLIQUID_VENUE, started, None);
            mass.set_report_window(Some(started), true);
            mass.add_position_reports(positions.reports);
            return Ok(mass);
        }
        self.execution_snapshot(
            user,
            ws,
            client_id,
            (&[], &[]),
            Some((started, orders, states)),
            None,
        )
        .await
        .map(|snapshot| snapshot.mass)
    }

    async fn mirror_directory(
        &self,
        ws: &HyperliquidWebSocketClient,
        required: &[String],
        directory: Option<Vec<Option<super::PerpDex>>>,
    ) -> anyhow::Result<(BTreeSet<String>, BTreeSet<String>)> {
        let entries = match directory {
            Some(entries) => entries,
            None => self.inner.load_perp_dexs().await?,
        };
        ensure!(
            matches!(entries.first(), Some(None)),
            "Missing default DEX in perpDexs"
        );
        let mut directory = BTreeSet::new();
        for entry in entries.into_iter().flatten() {
            ensure!(
                !entry.name.trim().is_empty() && directory.insert(entry.name),
                "Empty or duplicate perpDexs name"
            );
        }
        let mut targets = ws.mirror_targets(&directory)?;
        targets.extend(required.iter().cloned());
        Ok((directory, targets))
    }

    /// Shared discovery and write verification. An ACK is never a zero-order image.
    pub async fn mirror_rows(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        required: &[String],
        touched: &[String],
    ) -> anyhow::Result<(DexRows, DexRows)> {
        self.read_mirror_rows(user, ws, required, touched, None)
            .await
    }

    async fn read_mirror_rows(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        required: &[String],
        touched: &[String],
        startup_directory: Option<Vec<Option<super::PerpDex>>>,
    ) -> anyhow::Result<(DexRows, DexRows)> {
        use crate::common::consts::MIRROR_MAX_REST_BACKFILL_DEXES;
        let (directory, mut targets) = self
            .mirror_directory(ws, required, startup_directory)
            .await?;
        for name in touched {
            ws.record_touched_dex(Some(name));
            targets.insert(name.clone());
        }
        let (mut orders, mut states) = match ws.mirror_barrier_read(user, &targets).await {
            Ok(data) => data,
            Err(reason) => {
                ensure!(
                    directory.union(&targets).count() <= MIRROR_MAX_REST_BACKFILL_DEXES,
                    "Account mirror {reason:?}, {} missing DEXes exceed REST backfill budget",
                    directory.union(&targets).count()
                );
                (DexRows::new(), DexRows::new())
            }
        };
        targets.extend(ws.mirror_targets(&directory)?);
        targets.extend(orders.keys().flatten().cloned());
        let mut fresh = BTreeSet::from([None]);
        fresh.extend(ws.touched_dexes().into_iter().map(Some));
        let mut gaps = BTreeSet::new();
        for name in directory.union(&targets) {
            let key = Some(name.clone());
            if !states.contains_key(&key) || (targets.contains(name) && !orders.contains_key(&key))
            {
                gaps.insert(key);
            }
        }
        HyperliquidWebSocketClient::snapshot_backfill(targets.len() + 1, gaps.len());
        ensure!(
            gaps.len() <= MIRROR_MAX_REST_BACKFILL_DEXES,
            "{} missing DEXes exceed REST backfill budget",
            gaps.len()
        );
        fresh.retain(|d| !gaps.contains(d));
        HyperliquidWebSocketClient::touched_progress(fresh.len());
        let backfill = async {
            if gaps.len() > 4 {
                crate::http::rate_limits::normal(self.rest_images(user, gaps)).await
            } else {
                self.rest_images(user, gaps).await
            }
        };
        let (active, missing) = tokio::try_join!(self.rest_images(user, fresh), backfill)?;
        for (dex, rows, state) in active.into_iter().chain(missing) {
            if let Some(name) = dex.as_deref()
                && (rows.as_array().is_some_and(|r| !r.is_empty())
                    || state["assetPositions"]
                        .as_array()
                        .is_some_and(|r| !r.is_empty()))
            {
                ws.record_touched_dex(Some(name));
            }
            // A REST backfill may be the first observation of an outside
            // position. Only a later live state frame may clear this latch.
            if let Some(name) = dex.as_deref()
                && !ws.mirror_scope().allows_dex(Some(name))
            {
                let image: ClearinghouseState = serde::Deserialize::deserialize(&state)?;
                let gates = ws.account_gates();
                if image.cross_margin_summary.is_some_and(|m| {
                    m.account_value > Decimal::ZERO || m.total_margin_used > Decimal::ZERO
                }) || image.withdrawable.is_some_and(|v| v > Decimal::ZERO)
                {
                    ws.record_touched_dex(Some(name));
                }
                for row in image.asset_positions {
                    let position = row.position;
                    if !position.szi.is_zero() {
                        let mut health = gates.mirror.write();
                        if !health
                            .outside
                            .iter()
                            .any(|p| p.coin == position.coin.as_str())
                        {
                            health
                                .outside
                                .push(crate::websocket::client::OutOfScopeDexPosition {
                                    dex: name.to_owned(),
                                    coin: position.coin.to_string(),
                                    signed_qty: position.szi,
                                    observed_at_ms: self.clock.get_time_ms(),
                                });
                            drop(health);
                            gates.revoke_account_snapshot();
                        }
                    }
                }
            }
            orders.insert(dex.clone(), rows);
            states.insert(dex, state);
        }
        Ok((orders, states))
    }

    async fn rest_images(
        &self,
        user: &str,
        keys: BTreeSet<Option<String>>,
    ) -> anyhow::Result<Vec<(Option<String>, serde_json::Value, serde_json::Value)>> {
        stream::iter(keys)
            .map(|dex| async move {
                let (orders, state) = tokio::try_join!(
                    self.info_frontend_open_orders_for_dex(user, dex.as_deref()),
                    self.info_clearinghouse_state_for_dex(user, dex.as_deref())
                )?;
                Ok((dex, orders, state))
            })
            .buffer_unordered(16)
            .try_collect()
            .await
    }

    async fn scoped_execution_snapshot(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
        dex: Option<&str>,
        include_spot: bool,
    ) -> anyhow::Result<ScopedExecutionSnapshot> {
        let account = self.account_id.context("Account ID not set")?;
        let ts = self.clock.get_time_ns();
        HyperliquidWebSocketClient::scoped_progress();
        let (orders, state, spot) = tokio::try_join!(
            self.info_frontend_open_orders_for_dex(user, dex),
            self.info_clearinghouse_state_for_dex(user, dex),
            async {
                if include_spot {
                    self.info_spot_clearinghouse_state(user).await.map(Some)
                } else {
                    Ok(None)
                }
            }
        )?;
        let dex = dex.map(str::to_owned);
        let reports =
            self.parse_open_order_reports(ws, ts, DexRows::from([(dex.clone(), orders)]))?;
        let mut parsed =
            self.parse_dex_clearinghouse_positions(ts, DexRows::from([(dex.clone(), state)]))?;
        if let Some(spot) = spot {
            ensure!(
                spot["balances"].is_array() && spot.get("error").is_none(),
                "Incomplete spot state"
            );
            let spot_positions =
                self.spot_position_reports(&serde_json::from_value(spot)?, account, None);
            ensure!(spot_positions.complete, "Incomplete spot position reports");
            parsed.positions.extend(spot_positions.reports);
        }
        let mut mass = ExecutionMassStatus::new(client_id, account, *HYPERLIQUID_VENUE, ts, None);
        mass.set_report_window(Some(ts), true);
        mass.add_order_reports(reports);
        mass.add_position_reports(parsed.positions);
        Ok(ScopedExecutionSnapshot {
            dex,
            clearinghouse_ns: parsed.clearinghouse_ns,
            mass,
        })
    }

    fn parse_open_order_reports(
        &self,
        ws: &HyperliquidWebSocketClient,
        ts: UnixNanos,
        orders: DexRows,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let account = self.account_id.context("Account ID not set")?;
        let mut reports = Vec::new();
        let mut oids = AHashSet::new();
        let mut cids = AHashSet::new();
        for (dex, rows) in orders {
            for row in serde_json::from_value::<Vec<WsBasicOrderData>>(rows)? {
                ensure!(
                    row.oid != 0 && oids.insert(row.oid),
                    "Invalid or duplicate open OID {}",
                    row.oid
                );
                ensure!(
                    row.sz > rust_decimal::Decimal::ZERO && row.sz <= row.orig_sz,
                    "Invalid open quantity for {}",
                    row.oid
                );
                let product = self.product_type_for_venue_coin(&row.coin);
                ensure!(
                    self.allows_product(product),
                    "Unexpected product for {}",
                    row.coin
                );
                if product == HyperliquidProductType::Perp {
                    ensure!(
                        perp_dex_from_activity_coin(&row.coin).as_deref() == dex.as_deref(),
                        "Open order belongs to another DEX: {}",
                        row.coin
                    );
                }
                let inst = self
                    .get_or_create_instrument(&row.coin, Some(product))
                    .with_context(|| format!("Unknown open-order coin {}", row.coin))?;
                let mut report = parse_order_status_report_from_basic(
                    &row,
                    &HyperliquidOrderStatusEnum::Open,
                    &inst,
                    account,
                    ts,
                )?;
                crate::execution::resolve_order_report_cloid(ws, &mut report);
                if let Some(cid) = report.client_order_id {
                    ensure!(cids.insert(cid), "Duplicate open client order ID {cid}");
                }
                reports.push(report);
            }
        }

        Ok(reports)
    }

    fn parse_dex_clearinghouse_positions(
        &self,
        ts: UnixNanos,
        states: DexRows,
    ) -> anyhow::Result<ParsedPositions> {
        let account = self.account_id.context("Account ID not set")?;
        let mut positions = Vec::new();
        let mut marks = Vec::new();
        let mut liquidation_prices = HashMap::new();
        let mut liquidation_times_ns = HashMap::new();
        let mut instruments = AHashSet::new();
        let mut default_state = None;
        let mut named = BTreeMap::new();
        let mut clearinghouse_ns = 0;
        for (dex, raw) in states {
            ensure!(
                raw.get("error").is_none() && raw["assetPositions"].is_array(),
                "Incomplete clearinghouse state for {dex:?}"
            );
            let state: ClearinghouseState = serde_json::from_value(raw)?;
            let state_ns = state.time.and_then(|ms| ms.checked_mul(1_000_000));
            clearinghouse_ns = state_ns.unwrap_or_default();
            for row in &state.asset_positions {
                let coin = &row.position.coin;
                ensure!(
                    perp_dex_from_activity_coin(coin).as_deref() == dex.as_deref(),
                    "Position belongs to another DEX: {coin}"
                );
                let inst = self
                    .get_or_create_instrument(coin, Some(HyperliquidProductType::Perp))
                    .with_context(|| format!("Unknown position coin {coin}"))?;
                ensure!(
                    instruments.insert(inst.id()),
                    "Duplicate position for {coin}"
                );
                positions.push(parse_asset_position_status_report(
                    row, &inst, account, ts, ts,
                )?);
                // Use the value and size from the same response, never the entry
                // price or an extra REST request per position.
                let p = &row.position;
                if !p.szi.is_zero() {
                    if let Some(time) = state_ns {
                        liquidation_times_ns.insert(inst.id(), time);
                    }
                    if let Some(price) = p.liquidation_px.filter(|price| *price > Decimal::ZERO) {
                        liquidation_prices.insert(inst.id(), price);
                    }
                    let px = p
                        .position_value
                        .checked_div(p.szi.abs())
                        .context("Invalid position value")?;
                    let price = Price::from_decimal_dp(px, inst.price_precision())?;
                    ensure!(price.raw() > 0, "Missing mark for {coin}");
                    marks.push(MarkPriceUpdate::new(inst.id(), price, ts, ts));
                }
            }
            if let Some(name) = dex {
                if state
                    .asset_positions
                    .iter()
                    .any(|r| !r.position.szi.is_zero())
                {
                    named.insert(name, state);
                }
            } else {
                default_state = Some(state);
            }
        }
        Ok(ParsedPositions {
            positions,
            marks,
            liquidation_prices,
            liquidation_times_ns,
            default_state,
            named,
            clearinghouse_ns,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn execution_snapshot(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
        (required, touched_dexes): (&[String], &[String]),
        sweep: Option<(UnixNanos, DexRows, DexRows)>,
        hints: Option<StartupSnapshotHints>,
    ) -> anyhow::Result<AccountSnapshot> {
        let hints = hints.unwrap_or_default();
        let account = self.account_id.context("Account ID not set")?;
        let ts = sweep
            .as_ref()
            .map_or_else(|| self.clock.get_time_ns(), |s| s.0);
        let collect = async {
            if let Some((_, orders, states)) = sweep {
                // The immediately preceding mirror_rows already validated the
                // directory. Never call this branch across a write.
                ensure!(
                    orders.keys().all(|d| states.contains_key(d)),
                    "Incomplete sweep"
                );
                Ok((orders, states))
            } else {
                self.read_mirror_rows(user, ws, required, touched_dexes, hints.perp_dexs)
                    .await
            }
        };
        let ((orders, states), spot) = tokio::try_join!(collect, async {
            Ok::<_, anyhow::Error>(self.info_spot_clearinghouse_state(user).await?)
        })?;
        HyperliquidWebSocketClient::snapshot_account_phase();
        let reports = self.parse_open_order_reports(ws, ts, orders)?;
        let ParsedPositions {
            mut positions,
            marks,
            liquidation_prices,
            liquidation_times_ns,
            default_state,
            mut named,
            ..
        } = self.parse_dex_clearinghouse_positions(ts, states)?;
        let has_positions = !marks.is_empty();
        let mut default_state = default_state.context("Missing default clearinghouse")?;
        // Only startup can use the mode from the same private subscription.
        // Keep both sides of the funded spot/perp bracket even on a hit.
        let mode = async {
            match hints.abstraction {
                Some(mode) => Ok(mode),
                None => self.info_user_abstraction(user).await,
            }
        };
        let (mode, mut first_spot) = if has_positions
            && spot["balances"]
                .as_array()
                .is_some_and(|rows| !rows.is_empty())
        {
            let (mode, fresh) = tokio::try_join!(mode, self.info_spot_clearinghouse_state(user),)?;
            (mode, Some(fresh))
        } else {
            (mode.await?, None)
        };
        // The sweep may span several mark ticks. Never combine its initial
        // spot balance with a later perp valuation on a funded account.
        let spot = if mode.uses_spot_collateral() && has_positions {
            let mut retries = 0;
            loop {
                let fresh_spot = match first_spot.take() {
                    Some(image) => image,
                    None => self.info_spot_clearinghouse_state(user).await?,
                };
                let named_reads = stream::iter(named.keys().cloned().collect::<Vec<_>>())
                    .map(|dex| async move {
                        let raw = self
                            .info_clearinghouse_state_for_dex(user, Some(&dex))
                            .await?;
                        ensure!(
                            raw.get("error").is_none() && raw["assetPositions"].is_array(),
                            "Incomplete paired state for {dex}"
                        );
                        Ok::<_, anyhow::Error>((
                            dex,
                            serde_json::from_value::<ClearinghouseState>(raw)?,
                        ))
                    })
                    .buffer_unordered(16)
                    .try_collect::<Vec<_>>();
                let (perp, paired) = tokio::try_join!(
                    async { Ok::<_, anyhow::Error>(self.info_clearinghouse_state(user).await?) },
                    named_reads
                )?;
                ensure!(
                    perp.get("error").is_none() && perp["assetPositions"].is_array(),
                    "Incomplete paired clearinghouse state"
                );
                let fresh: ClearinghouseState = serde_json::from_value(perp)?;
                ensure!(
                    position_terms(&default_state) == position_terms(&fresh),
                    "Default positions changed during paired account read, retrying"
                );
                let mut stable = total_upnl(&default_state) == total_upnl(&fresh);
                for (name, after) in paired {
                    let before = named.get_mut(&name).context("Missing paired DEX")?;
                    ensure!(
                        position_terms(before) == position_terms(&after),
                        "Positions changed during paired account read for {name}"
                    );
                    stable &= total_upnl(before) == total_upnl(&after);
                    *before = after;
                }
                default_state = fresh;
                if stable {
                    break fresh_spot;
                }
                ensure!(
                    retries < 2,
                    "Unstable uPnL across three paired account reads"
                );
                retries += 1;
            }
        } else {
            spot
        };
        ensure!(
            spot["balances"].is_array() && spot.get("error").is_none(),
            "Incomplete spot state"
        );
        let spot = serde_json::from_value(spot)?;
        let spot_positions = self.spot_position_reports(&spot, account, None);
        ensure!(spot_positions.complete, "Incomplete spot position reports");
        positions.extend(spot_positions.reports);

        let mut mass = ExecutionMassStatus::new(client_id, account, *HYPERLIQUID_VENUE, ts, None);
        mass.set_report_window(Some(ts), true);
        mass.add_order_reports(reports);
        mass.add_position_reports(positions);
        let ledger_basis = crate::velo::LedgerFingerprint::from_snapshot(
            &default_state,
            &spot,
            mode,
            named.values().map(total_upnl).sum(),
        );
        let (balances, equity) =
            Self::account_from_snapshot(account, ts, &default_state, &spot, mode)?;
        ensure!(!balances.balances.is_empty(), "Missing account balances");
        Ok(AccountSnapshot {
            ledger_basis,
            clearinghouse_ns: default_state
                .time
                .and_then(|ms| ms.checked_mul(1_000_000))
                .unwrap_or_default(),
            mass,
            account: balances,
            equity: equity.context("Missing account equity")?,
            marks,
            liquidation_prices,
            liquidation_times_ns,
        })
    }
}

fn total_upnl(state: &ClearinghouseState) -> Decimal {
    state
        .asset_positions
        .iter()
        .map(|r| r.position.unrealized_pnl)
        .sum()
}

fn position_terms(state: &ClearinghouseState) -> Vec<(ustr::Ustr, Decimal, Option<Decimal>)> {
    let mut terms: Vec<_> = state
        .asset_positions
        .iter()
        .map(|row| {
            let p = &row.position;
            (p.coin, p.szi, p.entry_px)
        })
        .collect();
    terms.sort_unstable();
    terms
}
