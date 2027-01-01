// SPDX-License-Identifier: LGPL-3.0-or-later
//! Separate submit and cancel budgets. A simulation advances in event time.
use std::time::Instant;
use velo_command::PersistedRiskConfig;

pub struct RateLimits {
    submit: Option<TokenBucketLimiter>,
    cancel: Option<TokenBucketLimiter>,
}

impl RateLimits {
    pub fn parse(cfg: &PersistedRiskConfig) -> Result<Self, String> {
        let parse = |spec: Option<&str>| spec.map(TokenBucketLimiter::parse).transpose();
        Ok(Self {
            submit: parse(cfg.max_order_submit_rate.as_deref())?,
            cancel: parse(cfg.max_cancel_rate.as_deref())?,
        })
    }

    pub fn reconfigure(&mut self, next: Self, now: Option<u64>) {
        TokenBucketLimiter::reconfigure(&mut self.submit, next.submit, now);
        TokenBucketLimiter::reconfigure(&mut self.cancel, next.cancel, now);
    }

    pub(super) fn reset_simulation(&mut self) {
        for limiter in [&mut self.submit, &mut self.cancel].into_iter().flatten() {
            limiter.tokens = limiter.capacity;
            limiter.last_simulated_ns = None;
        }
    }

    pub(super) fn try_submit(&mut self, legs: usize, now: Option<u64>) -> bool {
        self.submit
            .as_mut()
            .is_none_or(|l| l.try_consume(legs, now))
    }

    pub(super) fn try_cancel(&mut self, count: usize, now: Option<u64>) -> bool {
        self.cancel
            .as_mut()
            .is_none_or(|l| l.try_consume(count, now))
    }
}

struct TokenBucketLimiter {
    capacity: f64,
    refill_per_sec: f64,
    tokens: f64,
    last_refill: Instant,
    last_simulated_ns: Option<u64>,
}

impl TokenBucketLimiter {
    fn parse(spec: &str) -> Result<Self, String> {
        let (limit_str, window_str) = spec
            .trim()
            .split_once('/')
            .ok_or_else(|| format!("invalid rate limit '{spec}': expected '<count>/HH:MM:SS'"))?;
        let count: u64 = limit_str
            .trim()
            .parse()
            .map_err(|_| format!("invalid rate limit count in '{spec}'"))?;
        if count == 0 {
            return Err(format!("invalid rate limit '{spec}': count must be > 0"));
        }
        let [h, m, s]: [u64; 3] = window_str
            .trim()
            .split(':')
            .map(str::parse::<u64>)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| format!("invalid rate limit window in '{spec}': expected HH:MM:SS"))?
            .try_into()
            .map_err(|_| format!("invalid rate limit window in '{spec}': expected HH:MM:SS"))?;
        let secs = h
            .saturating_mul(3600)
            .saturating_add(m.saturating_mul(60))
            .saturating_add(s);
        if secs == 0 {
            return Err(format!(
                "invalid rate limit window in '{spec}': duration must be > 0"
            ));
        }
        let cap = count as f64;
        Ok(Self {
            capacity: cap,
            refill_per_sec: cap / (secs as f64),
            tokens: cap,
            last_refill: Instant::now(),
            last_simulated_ns: None,
        })
    }

    fn refill(&mut self, simulated_ns: Option<u64>) {
        let elapsed = match simulated_ns {
            Some(now) => {
                let prev = self.last_simulated_ns.replace(now).unwrap_or(now);
                now.saturating_sub(prev) as f64 / 1e9
            }
            None => {
                let now = Instant::now();
                let delta = now.saturating_duration_since(self.last_refill);
                self.last_refill = now;
                delta.as_secs_f64()
            }
        };
        self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
    }

    fn reconfigure(current: &mut Option<Self>, next: Option<Self>, simulated_ns: Option<u64>) {
        if let (Some(active), Some(limit)) = (current.as_mut(), &next) {
            // Settle elapsed time at the old rate. Raising the limit changes
            // future refill only, and lowering it caps the remaining balance.
            active.refill(simulated_ns);
            active.capacity = limit.capacity;
            active.refill_per_sec = limit.refill_per_sec;
            active.tokens = active.tokens.min(active.capacity);
        } else {
            *current = next;
        }
    }

    fn try_consume(&mut self, cost: usize, simulated_ns: Option<u64>) -> bool {
        self.refill(simulated_ns);
        let needed = cost.max(1) as f64;
        if self.tokens + 1e-9 >= needed {
            self.tokens = (self.tokens - needed).max(0.0);
            true
        } else {
            false
        }
    }
}
