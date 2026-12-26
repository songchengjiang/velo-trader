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

type DexRows = BTreeMap<Option<String>, serde_json::Value>;

impl HyperliquidExecutionHandle {
    /// Reread the union of the current directory and all builders discovered
    /// by this sweep. A DEX dropping out of the directory cannot certify it flat.
    pub async fn verify_execution_snapshot(
        &self,
        client_id: ClientId,
        required: &[String],
    ) -> anyhow::Result<AccountSnapshot> {
        HyperliquidWebSocketClient::observe_snapshot(self.http_client.execution_snapshot(
            &self.account_address,
            &self.ws_client,
            client_id,
            required,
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
        HyperliquidWebSocketClient::observe_snapshot(self.execution_snapshot(
            user,
            ws,
            client_id,
            &[],
            None,
        ))
        .await
    }

    /// Complete an order-free discovery round through the same validation as
    /// reconnect. The directory is rechecked even if the WS rows look complete.
    pub async fn execution_snapshot_from_sweep(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
        started: UnixNanos,
        orders: DexRows,
        states: DexRows,
    ) -> anyhow::Result<AccountSnapshot> {
        ensure!(
            orders.contains_key(&None)
                && orders
                    .values()
                    .all(|v| v.as_array().is_some_and(Vec::is_empty)),
            "Expected a complete empty order sweep"
        );
        HyperliquidWebSocketClient::snapshot_account_phase();
        self.execution_snapshot(user, ws, client_id, &[], Some((started, orders, states)))
            .await
    }

    async fn execution_snapshot(
        &self,
        user: &str,
        ws: &HyperliquidWebSocketClient,
        client_id: ClientId,
        required: &[String],
        sweep: Option<(UnixNanos, DexRows, DexRows)>,
    ) -> anyhow::Result<AccountSnapshot> {
        let account = self.account_id.context("Account ID not set")?;
        let ts = sweep
            .as_ref()
            .map_or_else(|| self.clock.get_time_ns(), |s| s.0);
        // The WS subscription depends only on the validated DEX directory.
        // Default orders and spot must both succeed but do not
        // need to delay its start. The funded-account bracket stays below.
        let fresh_read = sweep.is_none();
        let collect = async {
            let directory = self.inner.load_perp_dexs().await?;
            ensure!(
                matches!(directory.first(), Some(None)),
                "Missing default DEX in perpDexs"
            );
            let mut dexes = BTreeSet::from([None]);
            for entry in directory.into_iter().flatten() {
                ensure!(
                    !entry.name.trim().is_empty() && dexes.insert(Some(entry.name)),
                    "Empty or duplicate perpDexs name"
                );
            }

            dexes.extend(required.iter().cloned().map(Some));

            let (orders, states) = if let Some((_, orders, states)) = sweep {
                dexes.extend(orders.keys().cloned());
                ensure!(
                    dexes
                        .iter()
                        .all(|dex| orders.contains_key(dex) && states.contains_key(dex)),
                    "DEX directory changed or incomplete sweep"
                );
                (orders, states)
            } else {
                let names: Vec<_> = dexes.iter().filter_map(Option::as_deref).collect();
                ws.account_snapshots(user, &names).await
            };
            Ok::<_, anyhow::Error>((dexes, orders, states))
        };
        let account_reads = async {
            Ok::<_, anyhow::Error>(tokio::try_join!(
                async {
                    if fresh_read {
                        self.info_frontend_open_orders(user).await.map(Some)
                    } else {
                        Ok(None)
                    }
                },
                self.info_spot_clearinghouse_state(user),
            )?)
        };
        let ((mut dexes, mut orders, mut states), (default_orders, spot)) =
            tokio::try_join!(collect, account_reads)?;
        if let Some(rows) = default_orders {
            orders.insert(None, rows);
        }
        dexes.extend(states.keys().cloned());
        // A subscription ACK is not an empty account. Backfill only missing responses.
        let dex_count = dexes.len();
        let gaps: Vec<_> = dexes
            .into_iter()
            .filter_map(|dex| {
                let missing_orders = !orders.contains_key(&dex);
                let missing_state = !states.contains_key(&dex);
                (missing_orders || missing_state).then_some((dex, missing_orders, missing_state))
            })
            .collect();
        if fresh_read {
            HyperliquidWebSocketClient::snapshot_backfill(dex_count, gaps.len());
        }
        let mut pending = stream::iter(gaps)
            .map(|(dex, missing_orders, missing_state)| async move {
                let rows = if missing_orders {
                    Some(
                        self.info_frontend_open_orders_for_dex(user, dex.as_deref())
                            .await?,
                    )
                } else {
                    None
                };
                let state = if missing_state {
                    Some(
                        self.info_clearinghouse_state_for_dex(user, dex.as_deref())
                            .await?,
                    )
                } else {
                    None
                };
                Ok::<_, super::Error>((dex, rows, state))
            })
            .buffer_unordered(16);
        while let Some((dex, rows, state)) = pending.try_next().await? {
            if let Some(rows) = rows {
                orders.insert(dex.clone(), rows);
            }
            if let Some(state) = state {
                states.insert(dex, state);
            }
        }

        HyperliquidWebSocketClient::snapshot_account_phase();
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

        let mut positions = Vec::new();
        let mut marks = Vec::new();
        let mut liquidation_prices = HashMap::new();
        let mut liquidation_times_ns = HashMap::new();
        let mut instruments = AHashSet::new();
        let mut default_state = None;
        let mut has_positions = false;
        let mut named_dex_upnl = Decimal::ZERO;
        for (dex, raw) in states {
            ensure!(
                raw.get("error").is_none() && raw["assetPositions"].is_array(),
                "Incomplete clearinghouse state for {dex:?}"
            );
            let state: ClearinghouseState = serde_json::from_value(raw)?;
            let state_ns = state.time.and_then(|ms| ms.checked_mul(1_000_000));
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
                    has_positions = true;
                    if dex.is_some() {
                        named_dex_upnl += p.unrealized_pnl;
                    }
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
            if dex.is_none() {
                default_state = Some(state);
            }
        }
        let mut default_state = default_state.context("Missing default clearinghouse")?;
        // Account mode is sampled after orders and positions. A funded
        // spot account can start its bracket read alongside that request:
        // both follow the first perp image and precede the confirming one.
        let (mode, mut first_spot) = if has_positions
            && spot["balances"]
                .as_array()
                .is_some_and(|rows| !rows.is_empty())
        {
            let (mode, fresh) = tokio::try_join!(
                self.info_user_abstraction(user),
                self.info_spot_clearinghouse_state(user),
            )?;
            (mode, Some(fresh))
        } else {
            (self.info_user_abstraction(user).await?, None)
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
                let perp = self.info_clearinghouse_state(user).await?;
                ensure!(
                    perp.get("error").is_none() && perp["assetPositions"].is_array(),
                    "Incomplete paired clearinghouse state"
                );
                let fresh: ClearinghouseState = serde_json::from_value(perp)?;
                ensure!(
                    position_terms(&default_state) == position_terms(&fresh),
                    "Default positions changed during paired account read, retrying"
                );
                let stable = total_upnl(&default_state) == total_upnl(&fresh);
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
            named_dex_upnl,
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
