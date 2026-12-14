//! Independent, immutable inputs. The rate file is the original fundingHistory
//! response. A settlement table points to hash-pinned, event-bound receipts.
//! Neither stream is merged into the market data visible to a strategy.
use super::*;
use anyhow::{Context, Result, ensure};
use rust_decimal::Decimal;
use serde_json::json;
use velo_engine_core::backtest_host::funding::{FundingPlan, HOUR_MS, Settlement};
use velo_venues_core::valid_perp_price;

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Rate {
    coin: String,
    time: u64,
    funding_rate: String,
    premium: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Index {
    period_ms: u64,
    event_ms: u64,
    visible_ms: u64,
    rate_visible_ms: u64,
    basis: String,
    source: String,
    path: PathBuf,
    sha256: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    instrument: String,
    event_ns: u64,
    block: u64,
    settlement_oracle_price: String,
    currency: String,
}

#[derive(Default)]
struct Pair {
    rate: Option<(Rate, String)>,
    oracle: Option<(Index, String)>,
}

fn unique<T: Eq>(slot: &mut Option<T>, value: T, id: InstrumentId, period: u64) -> Result<()> {
    ensure!(
        slot.as_ref().is_none_or(|old| old == &value),
        "conflicting funding evidence for {id} period {period}"
    );
    *slot = Some(value);
    Ok(())
}

impl Catalog {
    fn funding_bytes(&self, path: &Path, sha: &str) -> Result<Vec<u8>> {
        ensure!(
            !path.to_string_lossy().contains([':', '\\'])
                && path.components().all(|c| matches!(c, Component::Normal(_))),
            "invalid funding path"
        );
        let path = self
            .root
            .join(path)
            .canonicalize()
            .context("missing funding source")?;
        ensure!(
            path.starts_with(&self.root),
            "funding source outside catalog"
        );
        let bytes = std::fs::read(path)?;
        ensure!(
            format!("{:x}", Sha256::digest(&bytes)).eq_ignore_ascii_case(sha),
            "funding source hash mismatch"
        );
        Ok(bytes)
    }

    pub(crate) fn load_funding(
        &self,
        id: InstrumentId,
        from: u64,
        to: u64,
        sz: u8,
        plan: &mut FundingPlan,
    ) -> Result<()> {
        let mut periods = BTreeMap::<u64, Pair>::new();
        let name = id.to_string();
        let coin = name
            .strip_suffix("-USD-PERP.HYPERLIQUID")
            .context("invalid funding instrument")?;
        let window = from..to;
        let mut prior = BTreeMap::<Source, &Shard>::new();
        for s in &self.entry(id)?.shards {
            if !matches!(s.source, Source::Funding | Source::SettlementOracle)
                || s.from >= to as i64
                || s.to <= from as i64
            {
                continue;
            }
            let bytes = self.funding_bytes(&s.path, &s.sha256)?;
            if let Some(previous) = prior.insert(s.source, s) {
                if previous.from == s.from
                    && previous.to == s.to
                    && previous.sha256.eq_ignore_ascii_case(&s.sha256)
                {
                    continue;
                }
                ensure!(previous.to <= s.from, "overlapping funding shards for {id}");
            }
            let coverage = s.from as u64..s.to as u64;
            if s.source == Source::Funding {
                for rate in serde_json::from_slice::<Vec<Rate>>(&bytes)
                    .context("invalid fundingHistory response")?
                {
                    ensure!(
                        rate.coin == coin && coverage.contains(&rate.time),
                        "fundingHistory coin or ms timestamp mismatch for {id}"
                    );
                    let period = rate.time / HOUR_MS * HOUR_MS;
                    if window.contains(&rate.time) || window.contains(&period) {
                        unique(
                            &mut periods.entry(period).or_default().rate,
                            (rate, s.sha256.clone()),
                            id,
                            period,
                        )?;
                    }
                }
            } else {
                for row in serde_json::from_slice::<Vec<Index>>(&bytes)
                    .context("invalid funding settlement table")?
                {
                    let period = row.period_ms;
                    ensure!(
                        period == row.event_ms / HOUR_MS * HOUR_MS
                            && coverage.contains(&row.event_ms),
                        "funding settlement period or ms timestamp mismatch for {id}"
                    );
                    if window.contains(&row.event_ms) || window.contains(&period) {
                        unique(
                            &mut periods.entry(period).or_default().oracle,
                            (row, s.sha256.clone()),
                            id,
                            period,
                        )?;
                    }
                }
            }
        }
        for (period, pair) in periods {
            let time = pair
                .rate
                .as_ref()
                .map(|(r, _)| r.time)
                .or_else(|| pair.oracle.as_ref().map(|(p, _)| p.event_ms))
                .unwrap();
            let mut settlement = Settlement {
                event_ms: time,
                hourly_rate: None,
                oracle_price: None,
                evidence: json!({}),
            };
            if let Some((row, _)) = &pair.oracle {
                ensure!(
                    row.event_ms == time,
                    "funding event mismatch for {id} period {period}"
                );
            }
            // A known delayed event at or beyond the exclusive end suppresses
            // a nominal-hour gap check. Never open its receipt or score it.
            if window.contains(&time) {
                if let Some((r, hash)) = pair.rate {
                    settlement.hourly_rate = Some(
                        Decimal::from_str_exact(&r.funding_rate)
                            .context("invalid hourly funding rate")?,
                    );
                    settlement.evidence["rate"] = json!({"source":"https://api.hyperliquid.xyz/info","type":"fundingHistory","coin":r.coin,"time":time,"sha256":hash});
                }
                if let Some((row, hash)) = pair.oracle {
                    ensure!(
                        row.basis == "settlement_event"
                            && row.source.starts_with("https://")
                            && row.source.len() > 8,
                        "funding requires settlement event provenance"
                    );
                    ensure!(
                        row.visible_ms >= time
                            && row.rate_visible_ms >= time
                            && row.visible_ms.max(row.rate_visible_ms) <= u64::MAX / 1_000_000,
                        "invalid funding visibility time"
                    );
                    let receipt: Receipt =
                        serde_json::from_slice(&self.funding_bytes(&row.path, &row.sha256)?)
                            .context("invalid funding receipt")?;
                    ensure!(
                        receipt.instrument == name
                            && receipt.event_ns / 1_000_000 == time
                            && receipt.block != 0
                            && receipt.currency == "USD",
                        "funding receipt identity, time, block or currency mismatch"
                    );
                    let price = Decimal::from_str_exact(&receipt.settlement_oracle_price)
                        .context("invalid funding oracle price")?;
                    ensure!(
                        valid_perp_price(price, sz)
                            && nautilus_model::types::Price::from_decimal_dp(price, 6 - sz).is_ok(),
                        "invalid funding oracle precision for {id}"
                    );
                    settlement.oracle_price = Some(price);
                    settlement.evidence["oracle"] =
                        json!({"table_sha256":hash,"index":row,"receipt":receipt});
                }
            }
            plan.insert(id, settlement)?;
        }
        Ok(())
    }
}
