//! Lock-free atomic metrics, Prometheus renderer, and periodic summary snapshots.

use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

#[derive(Default)]
pub struct Metrics {
    pub ws_group_active: [AtomicU64; crate::config::HARD_WS_MAX_CONNECTIONS],
    pub ws_groups: AtomicU64,
    pub ws_failovers: AtomicU64,
    pub ws_failover_gaps: AtomicU64,
    pub frames_written: AtomicU64,
    pub frames_dropped_pre_anchor: AtomicU64,
    pub last_written_ms: AtomicU64,
    pub funding_audit: tokio::sync::Notify,
    pub ws_active_conns: AtomicU64,
    pub ws_expected_conns: AtomicU64,
    pub ws_reconnects: AtomicU64,
    pub ws_last_rtt_ms: AtomicU64,

    pub frames_received: AtomicU64,
    pub frames_rejected: AtomicU64,
    pub max_ingest_lag_ms: AtomicU64,
    pub max_queue_depth: AtomicU64,
    pub backpressure_overflows: AtomicU64,
    pub gaps_recorded: AtomicU64,

    pub shards_published: AtomicU64,
    pub last_publish_ms: AtomicU64,
    pub disk_healthy: AtomicBool,
    pub disk_free_bytes: AtomicU64,

    pub funding_polls_ok: AtomicU64,
    pub funding_polls_failed: AtomicU64,

    pub http_active_conns: AtomicU64,
    pub http_active_downloads: AtomicU64,
    pub http_requests: AtomicU64,
    pub http_rate_limited: AtomicU64,
    pub http_bytes_sent: AtomicU64,

    per_reason_gaps: Mutex<BTreeMap<String, u64>>,
}

impl Metrics {
    pub fn new() -> Self {
        let m = Self::default();
        m.disk_healthy.store(true, Ordering::Release);
        m
    }

    pub fn record_gap(&self, reason: &str) {
        self.gaps_recorded.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut map) = self.per_reason_gaps.lock() {
            *map.entry(reason.to_owned()).or_insert(0) += 1;
        }
    }

    pub fn observe_lag_ms(&self, lag_ms: u64) {
        self.max_ingest_lag_ms.fetch_max(lag_ms, Ordering::Relaxed);
    }

    pub fn observe_queue_depth(&self, depth: u64) {
        self.max_queue_depth.fetch_max(depth, Ordering::Relaxed);
    }

    pub fn is_healthy(&self) -> bool {
        self.disk_healthy.load(Ordering::Acquire) && self.group_counts().all(|v| v > 0)
    }

    fn group_counts(&self) -> impl Iterator<Item = u64> + '_ {
        self.ws_group_active
            .iter()
            .take(self.ws_groups.load(Ordering::Acquire) as usize)
            .map(|a| a.load(Ordering::Acquire))
    }

    pub fn degraded_groups(&self) -> u64 {
        let n = self.ws_groups.load(Ordering::Acquire);
        if n == 0 {
            return 0;
        }
        let legs = self.ws_expected_conns.load(Ordering::Acquire) / n;
        self.group_counts().filter(|v| *v < legs).count() as u64
    }

    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        fn push_metric(out: &mut String, kind: &str, name: &str, val: u64) {
            out.push_str("# TYPE ");
            out.push_str(name);
            out.push(' ');
            out.push_str(kind);
            out.push('\n');
            out.push_str(name);
            out.push(' ');
            out.push_str(&val.to_string());
            out.push('\n');
        }

        for (key, m) in [
            ("ws_failovers", &self.ws_failovers),
            ("ws_failover_gaps", &self.ws_failover_gaps),
            ("frames_written", &self.frames_written),
            ("frames_dropped_pre_anchor", &self.frames_dropped_pre_anchor),
        ] {
            push_metric(
                &mut out,
                "counter",
                &format!("velo_collector_{key}_total"),
                m.load(Ordering::Relaxed),
            );
        }
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_last_written_ms",
            self.last_written_ms.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_ws_degraded_groups",
            self.degraded_groups(),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_ws_active_connections",
            self.ws_active_conns.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_ws_expected_connections",
            self.ws_expected_conns.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_ws_reconnects_total",
            self.ws_reconnects.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_ws_last_rtt_ms",
            self.ws_last_rtt_ms.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_frames_received_total",
            self.frames_received.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_frames_rejected_total",
            self.frames_rejected.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_max_ingest_lag_ms",
            self.max_ingest_lag_ms.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_max_queue_depth",
            self.max_queue_depth.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_backpressure_overflow_total",
            self.backpressure_overflows.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_gaps_total",
            self.gaps_recorded.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_shards_published_total",
            self.shards_published.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_disk_free_bytes",
            self.disk_free_bytes.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_funding_polls_ok_total",
            self.funding_polls_ok.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_funding_polls_failed_total",
            self.funding_polls_failed.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_http_active_connections",
            self.http_active_conns.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "gauge",
            "velo_collector_http_active_downloads",
            self.http_active_downloads.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_http_requests_total",
            self.http_requests.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_http_rate_limited_total",
            self.http_rate_limited.load(Ordering::Relaxed),
        );
        push_metric(
            &mut out,
            "counter",
            "velo_collector_http_bytes_sent_total",
            self.http_bytes_sent.load(Ordering::Relaxed),
        );

        if let Ok(map) = self.per_reason_gaps.lock()
            && !map.is_empty()
        {
            out.push_str("# TYPE velo_collector_gaps_by_reason_total counter\n");
            for (reason, count) in map.iter() {
                out.push_str(&format!(
                    "velo_collector_gaps_by_reason_total{{reason=\"{reason}\"}} {count}\n"
                ));
            }
        }
        out
    }
}
