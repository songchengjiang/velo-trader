use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use serde::Serialize;

static ACTIVE: AtomicBool = AtomicBool::new(false);
static SAMPLES: Mutex<Option<Samples>> = Mutex::new(None);

#[derive(Default)]
struct Samples {
    quotes: HashMap<u64, Instant>,
    orders: HashMap<String, OrderTiming>,
    stages: BTreeMap<&'static str, Vec<Duration>>,
}

struct OrderTiming {
    submitted: Instant,
    received: Option<Instant>,
    reply_ready: Option<Instant>,
}

#[derive(Serialize)]
pub(super) struct StageSummary {
    pub(super) count: usize,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    max_us: f64,
}

pub(super) struct Profile;

impl Profile {
    pub(super) fn start() -> Self {
        let mut samples = SAMPLES.lock().unwrap();
        assert!(
            samples.is_none(),
            "only one latency profile can run at a time"
        );
        *samples = Some(Samples::default());
        ACTIVE.store(true, Relaxed);
        Self
    }

    pub(super) fn finish(self) -> BTreeMap<&'static str, StageSummary> {
        ACTIVE.store(false, Relaxed);
        let samples = SAMPLES.lock().unwrap().take().unwrap();
        samples
            .stages
            .into_iter()
            .map(|(stage, mut times)| {
                times.sort_unstable();
                let count = times.len();
                let micros = |rank: usize| times[rank - 1].as_secs_f64() * 1_000_000.0;
                let summary = StageSummary {
                    count,
                    p50_us: micros((count * 50).div_ceil(100)),
                    p95_us: micros((count * 95).div_ceil(100)),
                    p99_us: micros((count * 99).div_ceil(100)),
                    max_us: micros(count),
                };
                (stage, summary)
            })
            .collect()
    }
}

impl Drop for Profile {
    fn drop(&mut self) {
        ACTIVE.store(false, Relaxed);
        *SAMPLES.lock().unwrap() = None;
    }
}

fn with_samples(update: impl FnOnce(&mut Samples)) {
    if ACTIVE.load(Relaxed)
        && let Some(samples) = SAMPLES.lock().unwrap().as_mut()
    {
        update(samples);
    }
}

impl Samples {
    fn push(&mut self, stage: &'static str, elapsed: Duration) {
        self.stages.entry(stage).or_default().push(elapsed);
    }
}

pub(crate) fn now() -> Option<Instant> {
    ACTIVE.load(Relaxed).then(Instant::now)
}

pub(crate) fn elapsed(stage: &'static str, start: Option<Instant>) {
    if let Some(start) = start {
        record(stage, start.elapsed());
    }
}

pub(crate) fn record(stage: &'static str, elapsed: Duration) {
    with_samples(|samples| samples.push(stage, elapsed));
}

pub(super) fn quote_published(sequence: u64) {
    let published = Instant::now();
    with_samples(|samples| {
        samples.quotes.insert(sequence, published);
    });
}

pub(super) fn quote_dequeued(sequence: u64) {
    let dequeued = Instant::now();
    with_samples(|samples| {
        if let Some(published) = samples.quotes.remove(&sequence) {
            samples.push("quote_publish_to_host", dequeued.duration_since(published));
        }
    });
}

pub(crate) fn ws_submit(cloid: &str) {
    let submitted = Instant::now();
    with_samples(|samples| {
        samples.orders.insert(
            cloid.to_owned(),
            OrderTiming {
                submitted,
                received: None,
                reply_ready: None,
            },
        );
    });
}

pub(crate) fn mock_received(cloid: &str, received: Instant) {
    with_samples(|samples| {
        if let Some(order) = samples.orders.get_mut(cloid) {
            order.received = Some(received);
        }
    });
}

pub(crate) fn mock_reply_ready(cloid: &str) {
    let reply_ready = Instant::now();
    with_samples(|samples| {
        if let Some(order) = samples.orders.get_mut(cloid) {
            order.reply_ready = Some(reply_ready);
        }
    });
}

pub(crate) fn ws_return(cloid: &str) {
    let returned = Instant::now();
    with_samples(|samples| {
        if let Some(order) = samples.orders.remove(cloid)
            && let (Some(received), Some(reply_ready)) = (order.received, order.reply_ready)
        {
            samples.push(
                "adapter_to_mock_receive",
                received.duration_since(order.submitted),
            );
            samples.push(
                "mock_receive_to_reply",
                reply_ready.duration_since(received),
            );
            samples.push(
                "mock_reply_to_adapter_return",
                returned.duration_since(reply_ready),
            );
        }
    });
}
