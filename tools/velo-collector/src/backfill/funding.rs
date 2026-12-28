use super::*;
use crate::{
    ingest::{http_client::InfoHttpClient, ws::TokenBucket},
    storage::publish::BackfillCommitStatus,
    validate::{HOUR_MS, canonical_instrument_id, utc_day_string, validate_funding_history_bytes},
};
use anyhow::{Context, ensure};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

pub fn floor(ms: u64) -> u64 {
    ms / HOUR_MS * HOUR_MS
}
pub fn settled(now: u64) -> u64 {
    floor(now.saturating_sub(30_000))
}

pub struct HyperliquidFundingBackfillProvider {
    pub http: InfoHttpClient,
    pub url: String,
    pub limiter: TokenBucket,
}

#[derive(serde::Deserialize)]
struct Row<'a> {
    coin: &'a str,
    time: u64,
}

impl HyperliquidFundingBackfillProvider {
    pub async fn page(
        &self,
        coin: &str,
        start: u64,
        end: u64,
        sd: &mut watch::Receiver<bool>,
    ) -> Result<Vec<u8>> {
        ensure!(self.limiter.acquire_or_shutdown(20, sd).await, "shutdown");
        let body = serde_json::to_vec(
            &serde_json::json!({"type":"fundingHistory","coin":coin,"startTime":start,"endTime":end}),
        )?;
        let raw = tokio::select! {
            biased;
            _ = sd.changed() => anyhow::bail!("shutdown"),
            r = self.http.post_json_ok(&self.url, &body) => r?,
        };
        let count = serde_json::from_slice::<Vec<&RawValue>>(&raw)?.len();
        ensure!(
            self.limiter
                .acquire_or_shutdown((count / 20) as u32, sd)
                .await,
            "shutdown"
        );
        Ok(raw)
    }
}

impl BackfillProvider for HyperliquidFundingBackfillProvider {
    fn provider_id(&self) -> &'static str {
        "hyperliquid_info_funding_history"
    }
    fn supported_stream(&self) -> ShardSource {
        ShardSource::Funding
    }
    async fn execute(
        &self,
        req: BackfillRequest<'_>,
        publisher: &Publisher,
        sd: &mut watch::Receiver<bool>,
    ) -> Result<BackfillOutcome> {
        let id = canonical_instrument_id(req.coin)?;
        let mut out = BackfillOutcome {
            scanned_windows: req.hours.len(),
            unavailable: req.hours,
            ..Default::default()
        };
        let Some(mut start) = out.unavailable.first().copied() else {
            return Ok(out);
        };
        let end = out
            .unavailable
            .last()
            .unwrap()
            .checked_add(HOUR_MS - 1)
            .context("range overflow")?;
        let mut grouped: BTreeMap<u64, Vec<Box<RawValue>>> = BTreeMap::new();
        while start <= end {
            let raw = self.page(req.coin, start, end, sd).await?;
            let rows: Vec<Box<RawValue>> = serde_json::from_slice(&raw)?;
            let full = rows.len() >= 500;
            let mut last = start;
            for obj in rows {
                let r: Row = serde_json::from_str(obj.get())?;
                ensure!(
                    r.coin == req.coin && r.time >= last && r.time <= end,
                    "invalid fundingHistory coin, order or cursor"
                );
                last = r.time;
                let h = floor(last);
                if out.unavailable.contains(&h) {
                    grouped.entry(h).or_default().push(obj);
                }
            }
            if !full {
                break;
            }
            let next = last.checked_add(1).context("cursor overflow")?;
            ensure!(next > start, "stalled fundingHistory cursor");
            start = next;
        }
        for (h, rows) in grouped {
            ensure!(!*sd.borrow(), "shutdown");
            let raw = serde_json::to_vec(&rows)?;
            ensure!(
                validate_funding_history_bytes(&raw, req.coin, h)?,
                "invalid fundingHistory shard"
            );
            match publisher.commit_funding_backfill_shard(
                &id,
                req.sz_decimals,
                h,
                &raw,
                self.provider_id(),
            )? {
                BackfillCommitStatus::Committed { .. } => {
                    out.days.insert(utc_day_string(h)?);
                    out.backfilled_shards += 1;
                }
                BackfillCommitStatus::AlreadyExists => out.skipped_existing += 1,
            }
            out.unavailable.remove(&h);
            tokio::task::yield_now().await;
        }
        out.unavailable_windows = out.unavailable.len();
        out.revised_days = out.days.len();
        Ok(out)
    }
}
