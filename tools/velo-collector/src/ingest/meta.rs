//! Hyperliquid `POST /info {"type":"meta"}` perpetual universe resolver.

use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

use crate::{
    config::CoinSelection, ingest::http_client::InfoHttpClient,
    validate::is_valid_mainnet_perp_coin,
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PerpMetaResponse {
    universe: Vec<PerpAsset>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PerpAsset {
    name: String,
    sz_decimals: u32,
    #[serde(default)]
    is_delisted: Option<bool>,
}

/// Fetches active mainnet perpetuals (`coin -> szDecimals`), filtering out delisted
/// contracts and HIP-3 (`:`-prefixed) assets.
pub async fn fetch_active_perps(
    http: &InfoHttpClient,
    info_url: &str,
) -> Result<BTreeMap<String, u8>> {
    let bytes = http
        .post_json_ok(info_url, br#"{"type":"meta"}"#)
        .await
        .context("failed to fetch Hyperliquid perp meta")?;
    parse_active_perps(&bytes)
}

pub fn parse_active_perps(bytes: &[u8]) -> Result<BTreeMap<String, u8>> {
    let meta: PerpMetaResponse =
        serde_json::from_slice(bytes).context("invalid Hyperliquid meta JSON")?;
    let mut out = BTreeMap::new();
    for asset in meta.universe {
        if asset.is_delisted == Some(true) {
            continue;
        }
        if !is_valid_mainnet_perp_coin(&asset.name) {
            continue;
        }
        let sz = u8::try_from(asset.sz_decimals)
            .ok()
            .filter(|&v| v <= 6)
            .with_context(|| {
                format!(
                    "unsupported szDecimals {} for {}",
                    asset.sz_decimals, asset.name
                )
            })?;
        out.insert(asset.name, sz);
    }
    ensure!(
        !out.is_empty(),
        "Hyperliquid meta returned zero active perpetuals"
    );
    Ok(out)
}

/// Resolves the requested coin selection against the active perp universe and enforces
/// the total subscription cap (2 subscriptions per coin: `l2Book` + `trades`).
pub fn resolve_selected_coins(
    selection: &CoinSelection,
    universe: &BTreeMap<String, u8>,
    ws: &crate::config::WsConfig,
) -> Result<BTreeMap<String, u8>> {
    let max_total_subs = ws.max_total_subs;
    let legs = ws.redundancy.legs();
    let max_coins = max_total_subs / (2 * legs);
    ensure!(max_coins > 0, "max_total_subs must allow at least 1 coin");

    let selected: BTreeMap<String, u8> = match selection {
        CoinSelection::AllActive => {
            ensure!(
                universe.len() <= max_coins,
                "active perpetuals ({}) exceed subscription capacity ({max_coins}); pass explicit --coins or raise ws.max_total_subs",
                universe.len()
            );
            universe.clone()
        }
        CoinSelection::Explicit(coins) => {
            ensure!(
                coins.len() <= max_coins,
                "requested {} coins ({} subs) exceeds max_total_subs ({max_total_subs})",
                coins.len(),
                coins.len() * 2 * legs
            );
            let mut map = BTreeMap::new();
            for coin in coins {
                let sz = universe.get(coin).copied().with_context(|| {
                    format!("coin `{coin}` not found in active Hyperliquid mainnet perpetuals")
                })?;
                map.insert(coin.clone(), sz);
            }
            map
        }
    };
    ensure!(!selected.is_empty(), "resolved coin list is empty");
    ensure!(
        selected.len().div_ceil((ws.max_subs_per_conn / 2).max(1)) <= ws.max_connections / legs,
        "not enough WS connections for max_subs_per_conn"
    );
    Ok(selected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_delisted_and_hip3_assets() {
        let raw = br#"{
            "universe": [
                {"name": "BTC", "szDecimals": 5},
                {"name": "ETH", "szDecimals": 4, "isDelisted": false},
                {"name": "OLD", "szDecimals": 2, "isDelisted": true},
                {"name": "xyz:TSLA", "szDecimals": 3}
            ]
        }"#;
        let map = parse_active_perps(raw).unwrap();
        assert_eq!(map.len(), 2);
        assert_eq!(map.get("BTC"), Some(&5));
        assert_eq!(map.get("ETH"), Some(&4));
    }
}
