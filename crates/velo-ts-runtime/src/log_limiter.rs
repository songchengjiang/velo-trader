// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-instance sliding token buckets shared by live and replay log sinks.
use std::time::{Duration, Instant};
use velo_command::strategy_log::{LogLevel, LogLine};
struct Bucket {
    tokens: f64,
    at: Instant,
}
impl Bucket {
    fn new(cap: f64) -> Self {
        Self {
            tokens: cap,
            at: Instant::now(),
        }
    }
    fn take(&mut self, now: Instant, cap: f64, rate: f64) -> bool {
        self.tokens =
            (self.tokens + now.saturating_duration_since(self.at).as_secs_f64() * rate).min(cap);
        self.at = now;
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }
}

pub struct LogLimiter {
    bucket: Bucket,
    reserve: Bucket,
    last_warning: Option<Instant>,
    pending: u64,
}
impl Default for LogLimiter {
    fn default() -> Self {
        Self {
            bucket: Bucket::new(100.),
            reserve: Bucket::new(10.),
            last_warning: None,
            pending: 0,
        }
    }
}
impl LogLimiter {
    /// Runtime events bypass both buckets. A burst of errors can use ten
    /// additional tokens, replenished at five per second.
    pub fn admit(&mut self, level: LogLevel, now: Instant) -> (bool, Option<LogLine>) {
        let admitted = self.bucket.take(now, 100., 50.)
            || (level == LogLevel::Error && self.reserve.take(now, 10., 5.));
        if !admitted {
            self.pending += 1
        }
        let summary = if self.pending != 0
            && self
                .last_warning
                .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(5))
        {
            let n = std::mem::take(&mut self.pending);
            self.last_warning = Some(now);
            Some(LogLine {
                level: LogLevel::Warn,
                hook: None,
                msg: "log_rate_limited".into(),
                fields: [("suppressed".into(), n.into())].into(),
            })
        } else {
            None
        };
        (admitted, summary)
    }
}
