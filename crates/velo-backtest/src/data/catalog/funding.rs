// SPDX-License-Identifier: LGPL-3.0-or-later
//! Independent, immutable inputs. The rate file is the original fundingHistory
//! response. A settlement table points to hash-pinned, event-bound receipts.
//! Neither stream is merged into the market data visible to a strategy.
use super::*;
use anyhow::{Context, Result, ensure};
use nautilus_model::instruments::{Instrument, InstrumentAny};
use rust_decimal::Decimal;
use serde_json::json;
use velo_venues_core::funding::{FundingPlan, HOUR_MS, Settlement};
use velo_venues_core::valid_perp_price;

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Rate {
    coin: String,
    time: u64,
    funding_rate: String,
    premium: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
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
    #[serde(
        default,
        deserialize_with = "present_mark",
        skip_serializing_if = "Option::is_none"
    )]
    mark_price: Option<String>,
    currency: String,
}

// Only a missing key gets the serde default. A present null is not a price.
fn present_mark<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

fn mark_price(raw: &str, id: InstrumentId, sz: u8) -> Result<Decimal> {
    // Decimal also accepts separators and signs. Receipts use ASCII digits
    // with an optional nonempty fraction. Retain the original text in evidence.
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let number = if let Some((whole, fraction)) = raw.split_once('.') {
        ensure!(
            digits(whole) && digits(fraction),
            "invalid funding mark price"
        );
        raw.trim_end_matches('0').trim_end_matches('.')
    } else {
        ensure!(digits(raw), "invalid funding mark price");
        raw
    };
    let value = Decimal::from_str_exact(number).context("invalid funding mark price")?;
    ensure!(
        valid_perp_price(value, sz)
            && nautilus_model::types::Price::from_decimal_dp(value, 6 - sz)
                .is_ok_and(|price| price.as_decimal() == value),
        "invalid funding mark precision for {id}"
    );
    Ok(value)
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
    /// Validate just the settlement inputs for an existing single-file market.
    /// The decoder remains the authority for the instrument, precision and L2.
    /// Return the same canonical catalog fingerprint used for directory runs.
    pub fn funding_for_instrument(
        &self,
        instrument: &InstrumentAny,
        from: u64,
        to: u64,
    ) -> Result<(FundingPlan, String)> {
        let id = instrument.id();
        let sz = instrument.size_precision();
        range(from.try_into()?, to.try_into()?)?;
        ensure!(
            self.precision(id, from as i64, to as i64)? == sz,
            "funding catalog precision mismatch for {id}"
        );
        let plan = self.funding_plan(std::iter::once((id, sz)), from, to)?;
        Ok((plan, self.fingerprint()?))
    }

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
        let bytes = self.control.read_metadata(&path)?;
        let hash = self.control.digest(&bytes)?;
        ensure!(
            format!("{hash:x}").eq_ignore_ascii_case(sha),
            "funding source hash mismatch"
        );
        Ok(bytes)
    }

    fn receipt(&self, id: InstrumentId, sz: u8, row: &Index) -> Result<(Receipt, Option<Decimal>)> {
        let receipt: Receipt = serde_json::from_slice(&self.funding_bytes(&row.path, &row.sha256)?)
            .context("invalid funding receipt")?;
        ensure!(
            receipt.instrument == id.to_string()
                && receipt.event_ns / 1_000_000 == row.event_ms
                && receipt.block != 0
                && receipt.currency == "USD",
            "funding receipt identity, time, block or currency mismatch"
        );
        let mark = receipt
            .mark_price
            .as_deref()
            .map(|raw| mark_price(raw, id, sz))
            .transpose()?;
        Ok((receipt, mark))
    }

    pub(crate) fn funding_plan(
        &self,
        instruments: impl Iterator<Item = (InstrumentId, u8)>,
        from: u64,
        to: u64,
    ) -> Result<FundingPlan> {
        let mut plan = FundingPlan::default();
        let mut outside = BTreeMap::<_, Vec<_>>::new();
        for (id, sz) in instruments {
            for row in self.load_funding(id, from, to, sz, &mut plan)? {
                outside
                    .entry((id.venue, row.period_ms))
                    .or_default()
                    .push((id, sz, row));
            }
        }
        // A validated rate can independently prove timing for its own
        // venue-hour. Neither edge can vouch for the other. Check all
        // candidate times for conflicts even when no receipt is needed.
        for ((venue, period), rows) in outside {
            let verified = plan.event_time(venue, period).is_some();
            for (id, sz, row) in rows {
                if !verified {
                    self.receipt(id, sz, &row)?;
                }
                plan.record_time(venue, row.event_ms)?;
            }
        }
        Ok(plan)
    }

    /// Return out-of-window indices still needing verification. An unverified index
    /// can never change the clock on its own.
    fn load_funding(
        &self,
        id: InstrumentId,
        from: u64,
        to: u64,
        sz: u8,
        plan: &mut FundingPlan,
    ) -> Result<Vec<Index>> {
        let mut periods = BTreeMap::<u64, Pair>::new();
        let name = id.to_string();
        let coin = name
            .strip_suffix("-USD-PERP.HYPERLIQUID")
            .context("invalid funding instrument")?;
        let window = from..to;
        // Shards cover event times. Read both intersected edge hours in
        // full, including a leading shard ending exactly at 'from'.
        // Only 'window' controls the actual cashflows.
        let horizon = from / HOUR_MS * HOUR_MS..to.div_ceil(HOUR_MS) * HOUR_MS;
        let mut outside = Vec::new();
        let mut prior = BTreeMap::<Source, &Shard>::new();
        // Visibility has no maximum delay. Inspect earlier oracle indices
        // first, then read historical rate shards only for carried notices.
        let shards = &self.entry(id)?.shards;
        let mut carried_rates = std::collections::BTreeSet::<i64>::new();
        for s in shards
            .iter()
            .filter(|s| s.source == Source::SettlementOracle)
            .chain(shards.iter().filter(|s| s.source == Source::Funding))
        {
            self.control.check()?;
            if s.from >= horizon.end as i64
                || (s.source == Source::Funding
                    && s.to <= horizon.start as i64
                    && carried_rates.range(s.from..s.to).next().is_none())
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
                    self.control.check()?;
                    ensure!(
                        rate.coin == coin && coverage.contains(&rate.time),
                        "fundingHistory coin or ms timestamp mismatch for {id}"
                    );
                    let period = rate.time / HOUR_MS * HOUR_MS;
                    if horizon.contains(&period) || periods.contains_key(&period) {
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
                    self.control.check()?;
                    let period = row.period_ms;
                    ensure!(
                        period == row.event_ms / HOUR_MS * HOUR_MS
                            && coverage.contains(&row.event_ms),
                        "funding settlement period or ms timestamp mismatch for {id}"
                    );
                    if window.contains(&row.rate_visible_ms) {
                        carried_rates.insert(row.event_ms as i64);
                    }
                    if horizon.contains(&period)
                        || window.contains(&row.visible_ms)
                        || window.contains(&row.rate_visible_ms)
                    {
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
            self.control.check()?;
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
            let mut visibility = (time, time);
            if let Some((row, _)) = &pair.oracle {
                visibility = (row.visible_ms, row.rate_visible_ms);
                ensure!(
                    row.event_ms == time,
                    "funding event mismatch for {id} period {period}"
                );
            }
            if let Some((r, hash)) = pair.rate {
                let rate = Decimal::from_str_exact(&r.funding_rate)
                    .context("invalid hourly funding rate")?;
                // A verified fundingHistory event suffices to exclude the
                // period. Do not depend on an unused holdout price receipt.
                if !window.contains(&time)
                    && !window.contains(&visibility.0)
                    && !window.contains(&visibility.1)
                {
                    plan.record_time(id.venue, time)?;
                    continue;
                }
                settlement.hourly_rate = Some(rate);
                settlement.evidence["rate"] = json!({"source":"https://api.hyperliquid.xyz/info","type":"fundingHistory","coin":r.coin,"time":time,"sha256":hash});
            }
            let mut mark_price = None;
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
                if !window.contains(&time) && !window.contains(&row.visible_ms) {
                    if settlement.hourly_rate.is_some() && window.contains(&row.rate_visible_ms) {
                        plan.insert_with_visibility(id, settlement, visibility.0, visibility.1)?;
                        continue;
                    }
                    outside.push(row);
                    continue;
                }
                let (receipt, mark) = self.receipt(id, sz, &row)?;
                let price = Decimal::from_str_exact(&receipt.settlement_oracle_price)
                    .context("invalid funding oracle price")?;
                ensure!(
                    valid_perp_price(price, sz)
                        && nautilus_model::types::Price::from_decimal_dp(price, 6 - sz).is_ok(),
                    "invalid funding oracle precision for {id}"
                );
                settlement.oracle_price = Some(price);
                mark_price = mark;
                settlement.evidence["oracle"] =
                    json!({"table_sha256":hash,"index":row,"receipt":receipt});
            }
            plan.insert_with_mark(id, settlement, mark_price, visibility.0, visibility.1)?;
        }
        Ok(outside)
    }
}

#[cfg(test)]
mod single_file_tests {
    use super::*;

    #[test]
    fn mark_text_requires_plain_decimal_digits_and_exact_perpetual_prices() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        for raw in [
            "",
            "+1",
            "-1",
            "0",
            "0.0",
            ".1",
            "1.",
            "1.0.0",
            " 1",
            "1 ",
            "５",
            "1e2",
            "_1",
            "1_0",
            "1_",
            "1.0_0",
            "5__2_0_0_0_",
            "0.01",
            "51000.1",
            "1.00000000000000000000000000001",
            "7000000000000000000000000000",
        ] {
            assert!(mark_price(raw, id, 5).is_err(), "accepted {raw:?}");
        }
        for (raw, expected) in [
            ("9999.90", Decimal::new(99999, 1)),
            ("0.1", Decimal::new(1, 1)),
            ("51000.00000000000000000000000000000", Decimal::from(51000)),
        ] {
            assert_eq!(mark_price(raw, id, 5).unwrap(), expected);
        }
    }

    #[test]
    fn single_file_clock_uses_the_decoder_market_and_only_verified_funding_shards() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let btc = velo_venues_core::HyperliquidL2ParquetDecoder::perpetual(id, 5).unwrap();
        let instrument = velo_venues_core::HistoricalDataDecoder::instrument(&btc);
        let from = HOUR_MS + 1;
        let to = HOUR_MS + 7;
        let rates = serde_json::to_vec(&json!([
            {"coin":"BTC","time":HOUR_MS,"fundingRate":"0.001"}
        ]))
        .unwrap();
        let hash = format!("{:x}", Sha256::digest(&rates));
        let rate_file = dir.path().join("rates.json");
        std::fs::write(&rate_file, rates).unwrap();
        let path = dir.path().join("catalog.json");
        let catalog_for = |sz| {
            let meta = json!({"version":1,"instruments":[
                {"instrument_id":id,"aliases":["BTC"],
                 "specs":[{"version":1,"from":HOUR_MS,"to":to,"szDecimals":sz}],
                 "shards":[
                    {"source":"funding","from":HOUR_MS,"to":from,"time_unit":"ms",
                     "path":"rates.json","sha256":hash},
                    {"source":"l2_book","from":from,"to":to,"time_unit":"ms",
                     "path":"unused.parquet","sha256":"0".repeat(64)}
                 ]},
                {"instrument_id":"ETH-USD-PERP.HYPERLIQUID","aliases":["ETH"],
                 "specs":[{"version":1,"from":HOUR_MS,"to":to,"szDecimals":4}],
                 "shards":[{"source":"funding","from":HOUR_MS,"to":from,"time_unit":"ms",
                     "path":"unused.json","sha256":"0".repeat(64)}]}
            ]});
            std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
            Catalog::load(&path).unwrap()
        };
        let catalog = catalog_for(5);
        let (plan, fingerprint) = catalog
            .funding_for_instrument(instrument, from, to)
            .unwrap();
        assert_eq!(plan.event_time(id.venue, HOUR_MS), Some(HOUR_MS));
        assert_eq!(fingerprint, catalog.fingerprint().unwrap());
        assert!(
            catalog_for(4)
                .funding_for_instrument(instrument, from, to)
                .is_err()
        );
        std::fs::write(rate_file, "[]").unwrap();
        assert!(
            catalog
                .funding_for_instrument(instrument, from, to)
                .is_err()
        );
    }
}

#[cfg(test)]
mod review_window_tests {
    use super::*;

    #[test]
    fn review_delayed_excluded_settlement_does_not_depend_on_shard_start() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let at = HOUR_MS + 6;
        let to = HOUR_MS + 3;
        let rates = serde_json::to_vec(&json!([
            {"coin":"BTC","time":at,"fundingRate":"0.001","premium":"0"}
        ]))
        .unwrap();
        let hash = format!("{:x}", Sha256::digest(&rates));
        std::fs::write(dir.path().join("rates.json"), rates).unwrap();
        let mut plans = Vec::new();
        for start in [HOUR_MS - 1, at] {
            let path = dir.path().join("catalog.json");
            std::fs::write(
                &path,
                serde_json::to_vec(&json!({
                    "version":1,
                    "instruments":[{
                        "instrument_id":id,
                        "aliases":["BTC"],
                        "specs":[{"version":1,"from":HOUR_MS - 1,"to":at + 1,"szDecimals":5}],
                        "shards":[{"source":"funding","time_unit":"ms","from":start,
                            "to":at + 1,"path":"rates.json","sha256":hash}]
                    }]
                }))
                .unwrap(),
            )
            .unwrap();
            let catalog = Catalog::load(&path).unwrap();
            let mut plan = FundingPlan::default();
            catalog
                .load_funding(id, HOUR_MS - 1, to, 5, &mut plan)
                .unwrap();
            let described = format!("{plan:?}");
            eprintln!("window_end={to} shard_start={start} known_event={at} {described}");
            plans.push(described);
        }
        assert_eq!(
            plans[0], plans[1],
            "narrowing shard coverage within the same hour changed known settlement timing"
        );
    }

    #[test]
    fn review_unproven_out_of_window_oracle_cannot_cancel_in_window_check() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let at = HOUR_MS + 6;
        let to = HOUR_MS + 3;
        let unproven = serde_json::to_vec(&json!([{
            "period_ms":HOUR_MS,"event_ms":at,"visible_ms":at,"rate_visible_ms":at,
            "basis":"nearest_snapshot","source":"https://synthetic.invalid/nearest.json",
            "path":"absent-receipt.json","sha256":"0".repeat(64)
        }]))
        .unwrap();
        let hash = format!("{:x}", Sha256::digest(&unproven));
        std::fs::write(dir.path().join("index.json"), unproven).unwrap();
        let path = dir.path().join("catalog.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&json!({
                "version":1,
                "instruments":[{
                    "instrument_id":id, "aliases":["BTC"],
                    "specs":[{"version":1,"from":HOUR_MS - 1,"to":at + 1,"szDecimals":5}],
                    "shards":[{"source":"settlement_oracle","time_unit":"ms","from":HOUR_MS - 1,
                        "to":at + 1,"path":"index.json","sha256":hash}]
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let catalog = Catalog::load(&path).unwrap();
        let mut plan = FundingPlan::default();
        let result = catalog.load_funding(id, HOUR_MS - 1, to, 5, &mut plan);
        eprintln!(
            "window_end={to} nearest_snapshot_without_rate_or_receipt={result:?} plan={plan:?}"
        );
        assert!(
            result.is_err() || format!("{plan:?}") == format!("{:?}", FundingPlan::default()),
            "an unproven row must not postpone the missing-funding check"
        );
    }
}
