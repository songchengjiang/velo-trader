//! Per-run, monotonic local timings. No clock synchronization with the venue is assumed.
use nautilus_model::identifiers::ClientOrderId;
use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use velo_command::strategy::{LatencySummary, StrategyMetrics};

#[derive(Default)]
pub struct Histogram {
    buckets: [AtomicU64; 32],
    max: AtomicU64,
}

impl Histogram {
    pub fn record(&self, duration: Duration) {
        let us = duration.as_nanos().div_ceil(1000).min(u64::MAX as u128) as u64;
        let bin = (64 - us.saturating_sub(1).leading_zeros()).min(31);
        self.max.fetch_max(us, Relaxed);
        self.buckets[bin as usize].fetch_add(1, Relaxed);
    }

    fn summary(&self) -> LatencySummary {
        let bins = self.buckets.each_ref().map(|n| n.load(Relaxed));
        let count: u64 = bins.iter().sum();
        let max_us = self.max.load(Relaxed);
        let quantile = |pct| {
            let rank = (count * pct as u64).div_ceil(100);
            let mut total = 0;
            for (idx, n) in bins.iter().enumerate() {
                total += n;
                if total >= rank {
                    return if idx == bins.len() - 1 {
                        max_us
                    } else {
                        (1 << idx).min(max_us)
                    };
                }
            }
            max_us
        };
        LatencySummary {
            count,
            p50_us: quantile(50),
            p95_us: quantile(95),
            p99_us: quantile(99),
            max_us,
        }
    }
}

struct Pending {
    started: Instant,
    ingress: Option<Instant>,
    submitted: Option<Instant>,
}

#[derive(Default)]
pub struct RunMetrics {
    pub queue: Histogram,
    pub quote_receive_to_step: Histogram,
    pub book_receive_to_step: Histogram,
    pub receive_to_step_done: Histogram,
    pub callback: Histogram,
    pub cold_query: Histogram,
    pub admission: Histogram,
    pub ingress_to_dispatch: Histogram,
    dispatch_to_submit: Histogram,
    submit_to_accept: Histogram,
    ingress_to_accept: Histogram,
    pub query_conflicts: AtomicU64,
    pub query_timeouts: AtomicU64,
    pub snapshot_hits: AtomicU64,
    pub local_denials: AtomicU64,
    pub queue_high_water: AtomicU64,
    pub rejections: AtomicU64,
    untracked: AtomicU64,
    pending: Mutex<HashMap<ClientOrderId, Pending>>,
    dispatch: Mutex<Option<(Instant, Option<Instant>)>>,
}

impl RunMetrics {
    /// One synchronous dispatch per run. Never hold a metrics lock across an
    /// engine call, since Paper can produce execution events synchronously.
    pub fn measure_dispatch<T>(&self, ingress: Option<Instant>, send: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        if let Some(origin) = ingress {
            self.ingress_to_dispatch
                .record(started.duration_since(origin));
        }
        *self.dispatch.lock().unwrap() = Some((started, ingress));
        let result = send();
        self.dispatch.lock().unwrap().take();
        self.admission.record(started.elapsed());
        result
    }

    // Use the final planned IDs, including each child of a batch.
    pub(crate) fn begin(&self, id: ClientOrderId) -> bool {
        let Some((started, ingress)) = *self.dispatch.lock().unwrap() else {
            return false;
        };
        let mut orders = self.pending.lock().unwrap();
        if orders.len() >= 4096 || orders.contains_key(&id) {
            self.untracked.fetch_add(1, Relaxed);
            return false;
        }
        orders.insert(
            id,
            Pending {
                started,
                ingress,
                submitted: None,
            },
        );
        true
    }

    pub(crate) fn submitted(&self, id: &ClientOrderId) {
        if let Some(order) = self.pending.lock().unwrap().get_mut(id)
            && order.submitted.is_none()
        {
            order.submitted = Some(Instant::now());
            self.dispatch_to_submit.record(order.started.elapsed());
        }
    }

    pub(crate) fn finish(&self, id: &ClientOrderId, accepted: bool) {
        if let Some(order) = self.pending.lock().unwrap().remove(id)
            && accepted
        {
            if let Some(sent) = order.submitted {
                self.submit_to_accept.record(sent.elapsed());
            }
            if let Some(start) = order.ingress {
                self.ingress_to_accept.record(start.elapsed());
            }
        }
    }

    pub fn snapshot(&self) -> StrategyMetrics {
        let latency = [
            ("queue", &self.queue),
            ("quote_receive_to_step", &self.quote_receive_to_step),
            ("book_receive_to_step", &self.book_receive_to_step),
            ("receive_to_step_done", &self.receive_to_step_done),
            ("callback", &self.callback),
            ("cold_query", &self.cold_query),
            ("admission", &self.admission),
            ("ingress_to_dispatch", &self.ingress_to_dispatch),
            ("dispatch_to_submit", &self.dispatch_to_submit),
            ("submit_to_accept", &self.submit_to_accept),
            ("ingress_to_accept", &self.ingress_to_accept),
        ]
        .into_iter()
        .map(|(name, h)| (name.to_owned(), h.summary()))
        .collect();
        StrategyMetrics {
            latency,
            query_conflicts: self.query_conflicts.load(Relaxed),
            query_timeouts: self.query_timeouts.load(Relaxed),
            snapshot_hits: self.snapshot_hits.load(Relaxed),
            local_denials: self.local_denials.load(Relaxed),
            rejections: self.rejections.load(Relaxed),
            queue_high_water: self.queue_high_water.load(Relaxed),
            pending_acks: self.pending.lock().unwrap().len(),
            untracked: self.untracked.load(Relaxed),
        }
    }
}

impl velo_engine_core::bridge::OrderLatencySink for RunMetrics {
    fn record_rejection(&self) {
        self.rejections
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn begin_order(&self, id: ClientOrderId) -> bool {
        self.begin(id)
    }
    fn on_submitted(&self, id: &ClientOrderId) {
        self.submitted(id);
    }
    fn finish_order(&self, id: &ClientOrderId, accepted: bool) {
        self.finish(id, accepted);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tracks_only_correlated_acknowledgements_and_reports_bucket_upper_bounds() {
        let m = RunMetrics::default();
        for us in 1..=100 {
            m.callback.record(Duration::from_micros(us));
        }
        let (a, b) = (ClientOrderId::from("a"), ClientOrderId::from("b"));
        m.measure_dispatch(Some(Instant::now()), || {
            assert!(m.begin(a));
            assert!(!m.begin(a));
            assert!(m.begin(b));
            m.submitted(&a);
            m.finish(&a, true);
        });
        m.finish(&a, true);
        m.finish(&b, false);
        assert!(!m.begin(b));
        let s = m.snapshot();
        assert_eq!(s.pending_acks, 0);
        assert_eq!(s.untracked, 1);
        assert_eq!(s.latency["callback"].p50_us, 64);
        assert_eq!(s.latency["callback"].p99_us, 100);
        assert_eq!(s.latency["submit_to_accept"].count, 1);
        assert_eq!(s.latency["ingress_to_accept"].count, 1);
    }
}
