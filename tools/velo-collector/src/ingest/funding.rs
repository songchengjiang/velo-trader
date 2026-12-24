//! Hourly official `POST /info {"type":"fundingHistory"}` poller with weighted REST token bucket.
//!
//! Stores raw official bytes untouched (`source: "funding"`) and never fabricates
//! `settlement_oracle` receipts.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::Result;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::{
    ingest::{http_client::InfoHttpClient, ws::TokenBucket},
    metrics::Metrics,
    storage::publish::Publisher,
    validate::{
        HOUR_MS, canonical_instrument_id, now_utc_ms, utc_day_string,
        validate_funding_history_bytes,
    },
};

const FUNDING_HISTORY_WEIGHT: u32 = 20;
const RETRY_DELAYS_SECS: [u64; 3] = [30, 90, 210];

pub struct FundingPoller {
    http: InfoHttpClient,
    info_url: String,
    limiter: TokenBucket,
    publisher: Arc<Publisher>,
    metrics: Arc<Metrics>,
    coins: BTreeMap<String, u8>,
}

impl FundingPoller {
    pub fn new(
        http: InfoHttpClient,
        info_url: String,
        rest_weight_per_min: u32,
        publisher: Arc<Publisher>,
        metrics: Arc<Metrics>,
        coins: BTreeMap<String, u8>,
    ) -> Self {
        Self {
            http,
            info_url,
            limiter: TokenBucket::per_minute(rest_weight_per_min),
            publisher,
            metrics,
            coins,
        }
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let mut last_polled_period = (now_utc_ms() / HOUR_MS) * HOUR_MS;
        loop {
            let next_period = last_polled_period + HOUR_MS;
            let trigger_ms = next_period + 30_000;
            let wait_ms = trigger_ms.saturating_sub(now_utc_ms());

            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                }
                _ = tokio::time::sleep(Duration::from_millis(wait_ms)) => {}
            }
            if *shutdown.borrow() {
                break;
            }

            let pending = self
                .poll_period(next_period, &RETRY_DELAYS_SECS, &mut shutdown)
                .await;
            last_polled_period = next_period;

            if let Ok(today) = utc_day_string(now_utc_ms()) {
                let _ = self.publisher.seal_completed_days(&today, &pending);
            }
        }
    }

    /// Polls all coins for one UTC hour `period_ms` with bounded retry delays.
    /// Returns the set of `(instrument_id, day)` pairs that still failed after all retries.
    pub async fn poll_period(
        &self,
        period_ms: u64,
        retry_delays_secs: &[u64],
        shutdown: &mut watch::Receiver<bool>,
    ) -> BTreeSet<(String, String)> {
        let mut remaining: Vec<(String, u8)> =
            self.coins.iter().map(|(c, &sz)| (c.clone(), sz)).collect();
        let mut failed_days = BTreeSet::new();

        for attempt in 0..=retry_delays_secs.len() {
            if remaining.is_empty() || *shutdown.borrow() {
                break;
            }
            let mut next_remaining = Vec::new();
            for (coin, sz) in remaining {
                if *shutdown.borrow() {
                    return failed_days;
                }
                self.limiter.acquire(FUNDING_HISTORY_WEIGHT).await;
                match self.poll_one_coin(&coin, sz, period_ms).await {
                    Ok(true) => {
                        self.metrics
                            .funding_polls_ok
                            .fetch_add(1, Ordering::Relaxed);
                        info!(coin = %coin, period_ms, "published official fundingHistory shard");
                    }
                    Ok(false) => {
                        next_remaining.push((coin, sz));
                    }
                    Err(err) => {
                        warn!(coin = %coin, period_ms, attempt, error = %err, "fundingHistory poll failed");
                        next_remaining.push((coin, sz));
                    }
                }
            }
            remaining = next_remaining;
            if !remaining.is_empty()
                && let Some(&delay_secs) = retry_delays_secs.get(attempt)
            {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() { return failed_days; }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(delay_secs)) => {}
                }
            }
        }

        if !remaining.is_empty() {
            let day = utc_day_string(period_ms).unwrap_or_default();
            for (coin, _) in remaining {
                self.metrics
                    .funding_polls_failed
                    .fetch_add(1, Ordering::Relaxed);
                if let Ok(id) = canonical_instrument_id(&coin) {
                    failed_days.insert((id, day.clone()));
                }
                warn!(coin = %coin, period_ms, "fundingHistory unavailable after all retries");
            }
        }
        failed_days
    }

    pub async fn poll_one_coin(&self, coin: &str, sz_decimals: u8, period_ms: u64) -> Result<bool> {
        let end_time = period_ms + HOUR_MS - 1;
        let req = serde_json::json!({
            "type": "fundingHistory",
            "coin": coin,
            "startTime": period_ms,
            "endTime": end_time,
        });
        let body = serde_json::to_vec(&req)?;
        let (status, raw) = self.http.post_json(&self.info_url, &body).await?;
        if !status.is_success() {
            anyhow::bail!("HTTP {status} from fundingHistory");
        }
        if !validate_funding_history_bytes(&raw, coin, period_ms)? {
            return Ok(false);
        }
        let instrument_id = canonical_instrument_id(coin)?;
        self.publisher
            .commit_funding_shard(&instrument_id, sz_decimals, period_ms, &raw)?;
        Ok(true)
    }
}
