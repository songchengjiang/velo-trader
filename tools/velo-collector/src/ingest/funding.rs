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

use crate::backfill::{
    BackfillProvider, BackfillRequest,
    funding::{HyperliquidFundingBackfillProvider, floor, settled},
};
use crate::validate::DAY_MS;
const RETRY_DELAYS_SECS: [u64; 3] = [30, 90, 210];

pub struct FundingPoller {
    provider: HyperliquidFundingBackfillProvider,
    retention: Option<u64>,
    lookback: u64,
    empty: BTreeMap<(String, u64), u8>,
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
            provider: HyperliquidFundingBackfillProvider {
                http,
                url: info_url,
                limiter: TokenBucket::per_minute(rest_weight_per_min),
            },
            retention: None,
            lookback: 720,
            empty: Default::default(),
            publisher,
            metrics,
            coins,
        }
    }

    pub fn with_audit(mut self, retention: Option<u64>, lookback: u64) -> Self {
        self.retention = retention;
        self.lookback = lookback;
        self
    }

    pub async fn audit_and_backfill_missing(
        &mut self,
        now: u64,
        sd: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let end = settled(now);
        let retention = self.retention.map_or(0, |d| {
            now.saturating_sub(d.saturating_mul(DAY_MS))
                .div_ceil(HOUR_MS)
                * HOUR_MS
        });
        let lower = retention.max(end.saturating_sub(self.lookback.saturating_mul(HOUR_MS)));
        self.empty.retain(|(_, h), _| *h >= lower);
        for (coin, &sz_decimals) in &self.coins {
            if *sd.borrow() {
                break;
            }
            let id = canonical_instrument_id(coin)?;
            let (first, existing) = self.publisher.funding_inventory(&id, false)?;
            let start = floor(first.unwrap_or(end)).max(lower);
            let hours = (start..=end)
                .step_by(HOUR_MS as usize)
                .filter(|h| {
                    !existing.contains(h)
                        && self.empty.get(&(coin.clone(), *h)).copied().unwrap_or(0) < 3
                })
                .collect();
            let req = BackfillRequest {
                coin,
                sz_decimals,
                hours,
            };
            match self.provider.execute(req, &self.publisher, sd).await {
                Ok(r) => {
                    self.metrics
                        .funding_polls_ok
                        .fetch_add(r.backfilled_shards as u64, Ordering::Relaxed);
                    for h in r.unavailable {
                        if h < now.saturating_sub(2 * HOUR_MS) {
                            *self.empty.entry((coin.clone(), h)).or_default() += 1;
                        }
                    }
                }
                Err(err) => {
                    self.metrics
                        .funding_polls_failed
                        .fetch_add(1, Ordering::Relaxed);
                    warn!(coin,error=%err,"funding audit failed");
                }
            }
        }
        Ok(())
    }

    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let mut next = settled(now_utc_ms()) + HOUR_MS;
        let mut retry_at = None;
        let mut next_allowed = tokio::time::Instant::now();
        loop {
            if *shutdown.borrow() {
                break;
            }
            if let Err(err) = self
                .audit_and_backfill_missing(now_utc_ms(), &mut shutdown)
                .await
            {
                warn!(error=%err,"audit failed");
            }
            if *shutdown.borrow() {
                break;
            }
            if let Ok(today) = utc_day_string(now_utc_ms())
                && let Err(err) = self.publisher.seal_completed_days(&today, &BTreeSet::new())
            {
                self.metrics.disk_healthy.store(false, Ordering::Release);
                warn!(error=%err,"day seal failed");
            }
            loop {
                let wait = Duration::from_millis((next + 30_000).saturating_sub(now_utc_ms()));
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => return,
                    _ = tokio::time::sleep(wait) => {
                        self.poll_period(next, &RETRY_DELAYS_SECS, &mut shutdown).await;
                        next = settled(now_utc_ms()) + HOUR_MS;
                        break;
                    }
                    _ = self.metrics.funding_audit.notified() => retry_at = Some(next_allowed),
                    _ = async {
                        match retry_at {
                            Some(t) => tokio::time::sleep_until(t).await,
                            None => std::future::pending().await,
                        }
                    } => {
                        retry_at = None;
                        next_allowed = tokio::time::Instant::now() + Duration::from_secs(60);
                        break;
                    }
                }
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
                match self.poll_live(&coin, sz, period_ms, shutdown).await {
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
            if *shutdown.borrow() {
                return failed_days;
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
        let (_tx, mut sd) = watch::channel(false);
        self.poll_live(coin, sz_decimals, period_ms, &mut sd).await
    }

    async fn poll_live(
        &self,
        coin: &str,
        sz_decimals: u8,
        period_ms: u64,
        sd: &mut watch::Receiver<bool>,
    ) -> Result<bool> {
        let instrument_id = canonical_instrument_id(coin)?;
        if self
            .publisher
            .funding_inventory(&instrument_id, false)?
            .1
            .contains(&period_ms)
        {
            return Ok(true);
        }
        let raw = self
            .provider
            .page(coin, period_ms, period_ms + HOUR_MS - 1, sd)
            .await?;
        if !validate_funding_history_bytes(&raw, coin, period_ms)? {
            return Ok(false);
        }
        self.publisher
            .commit_funding_shard(&instrument_id, sz_decimals, period_ms, &raw)?;
        Ok(true)
    }
}
