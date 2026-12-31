// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! Per execution account, shared by the WS writer, extension actions and HTTP
//! (including scheduleCancel). This is independent of the IP message budget.
//! https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits

use std::time::Duration;

use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    http::{
        client::HyperliquidHttpClient,
        models::HyperliquidExchangeAction as Action,
        query::{ExchangeActionParams, InfoRequest},
    },
    websocket::OrderDenial,
};

// Local policy, in individual actions. Leave room for protective orders and
// DMS renewals even before the exchange's separate cancellation allowance.
const RESERVE: u64 = 32;
const LOW: u64 = 256;
const NORMAL_POLL: Duration = Duration::from_secs(60);
const LOW_POLL: Duration = Duration::from_secs(10);
const STALE: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug)]
pub(crate) struct Cost {
    units: u64,
    priority: bool,
}

impl Cost {
    fn new(len: usize, priority: bool) -> Self {
        Self {
            units: len.max(1) as u64,
            priority,
        }
    }

    pub(crate) fn action(action: &Action) -> Self {
        match action {
            Action::Order { orders, .. } => Self::new(
                orders.len(),
                !orders.is_empty() && orders.iter().all(|o| o.reduce_only),
            ),
            Action::Modify { modify } => Self::new(1, modify.order.reduce_only),
            Action::BatchModify { modifies } => Self::new(
                modifies.len(),
                !modifies.is_empty() && modifies.iter().all(|m| m.order.reduce_only),
            ),
            Action::Cancel { cancels, .. } => Self::new(cancels.len(), true),
            Action::CancelByCloid { cancels, .. } => Self::new(cancels.len(), true),
            Action::TwapCancel { .. } | Action::ScheduleCancel { .. } => Self::new(1, true),
            Action::TwapPlace { twap } => Self::new(1, twap.reduce_only),
            Action::TrailingStop { reduce_only, .. } => Self::new(1, *reduce_only),
            _ => Self::new(1, false),
        }
    }

    pub(crate) fn legacy(params: &ExchangeActionParams) -> Self {
        match params {
            ExchangeActionParams::Order(p) => Self::new(
                p.orders.len(),
                !p.orders.is_empty() && p.orders.iter().all(|o| o.reduce_only),
            ),
            ExchangeActionParams::Cancel(p) => Self::new(p.cancels.len(), true),
            ExchangeActionParams::Modify(p) => Self::new(1, p.request.order.reduce_only),
            _ => Self::new(1, false),
        }
    }

    pub(crate) fn priority(self) -> bool {
        self.priority
    }

    // Only the execution adapter can request this path for a single
    // corrective shrink. The wire order must retain its reduce-only flag.
    pub(crate) fn corrective_modify() -> Self {
        Self::new(1, true)
    }
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Limits {
    #[serde(rename = "nRequestsCap")]
    cap: u64,
    #[serde(rename = "nRequestsUsed")]
    used: u64,
    #[serde(default, rename = "nRequestsSurplus")]
    surplus: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct State {
    limits: Option<Limits>,
    refreshed: Option<Instant>,
    failures: u64,
    // Requests in flight when a read starts may not yet have reached the
    // venue. Never refund them (or concurrent dispatches) on that read.
    baseline: u64,
    pending: u64,
    charged: u64,
    throttled: u64,
    next_normal: Option<Instant>,
}

impl State {
    fn remaining(self, cancel: bool) -> Option<u64> {
        let limits = self.limits?;
        let extra = if cancel { limits.cap.min(100_000) } else { 0 };
        Some(
            limits
                .cap
                .saturating_add(extra)
                .saturating_add(limits.surplus)
                .saturating_sub(limits.used)
                .saturating_sub(self.charged.saturating_sub(self.baseline))
                .saturating_sub(self.pending),
        )
    }

    fn stale(self) -> bool {
        self.refreshed.is_some_and(|t| t.elapsed() >= STALE)
    }

    fn normal_interval(self, units: u64) -> Option<Duration> {
        let Some(remaining) = self.remaining(false) else {
            // A bounded initial burst allows startup while the first read is
            // in flight. A broken info endpoint must not disable the limiter.
            return Some(
                if self
                    .charged
                    .saturating_add(self.pending)
                    .saturating_add(units)
                    <= LOW
                {
                    Duration::ZERO
                } else {
                    LOW_POLL
                },
            );
        };
        let spendable = remaining.checked_sub(RESERVE)?;
        if units > spendable {
            return None;
        }
        if self.stale() {
            return Some(LOW_POLL);
        }
        if remaining > LOW {
            return Some(Duration::ZERO);
        }
        // Spread the available budget across the next poll interval. A batch
        // consumes the same allowance as its individual actions.
        Some(LOW_POLL * units as u32 / spendable as u32)
    }
}

#[derive(Debug, Default)]
pub(crate) struct AddressQuota {
    state: Mutex<State>,
    pub(crate) refresh: tokio::sync::Notify,
}

pub(crate) struct Reservation<'a> {
    quota: &'a AddressQuota,
    held: u64,
    debit: u64,
    paced_until: Option<Instant>,
}

impl Reservation<'_> {
    pub(crate) fn not_sent(&mut self) {
        self.debit = 0;
    }

    pub(crate) fn acknowledged(&mut self, cost: Cost) {
        self.debit = cost.units;
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        let mut s = self.quota.state.lock();
        s.pending -= self.held;
        s.charged = s.charged.saturating_add(self.debit);
        if self.debit == 0 && s.next_normal == self.paced_until {
            s.next_normal = None;
        }
    }
}

impl AddressQuota {
    pub(crate) fn reserve(
        &self,
        cost: Cost,
        expires: bool,
    ) -> Result<Reservation<'_>, OrderDenial> {
        // A stale expiresAfter costs 5x. Release the extra on acknowledgement,
        // but keep it on uncertain delivery until the next venue read.
        let held = cost.units.saturating_mul(if expires { 5 } else { 1 });
        let mut s = self.state.lock();
        let mut paced_until = None;
        // Always allow cancellations, reductions and DMS. A stale local estimate
        // must never prevent an exit, even after the normal allowance runs out.
        if !cost.priority {
            let now = Instant::now();
            let Some(interval) = s
                .normal_interval(held)
                .filter(|_| s.next_normal.is_none_or(|next| next <= now))
            else {
                s.throttled += 1;
                return Err(OrderDenial::AddressQuota);
            };
            paced_until = (!interval.is_zero()).then(|| now + interval);
            s.next_normal = paced_until;
        }
        let before = s.remaining(false);
        s.pending = s.pending.saturating_add(held);
        if before.is_some_and(|r| r > LOW && r.saturating_sub(held) <= LOW) {
            self.refresh.notify_one();
        }
        Ok(Reservation {
            quota: self,
            held,
            debit: held,
            paced_until,
        })
    }

    fn update(&self, limits: Limits, baseline: u64) {
        let mut s = self.state.lock();
        s.limits = Some(limits);
        s.baseline = baseline;
        s.refreshed = Some(Instant::now());
        if s.remaining(false).is_some_and(|r| r > LOW) {
            s.next_normal = None;
        }
    }

    pub(crate) async fn poll(
        &self,
        http: &HyperliquidHttpClient,
        user: &str,
        cancellation: CancellationToken,
    ) {
        let request = InfoRequest::user_rate_limit(user);
        loop {
            let baseline = self.state.lock().charged;
            let read = async {
                let value = tokio::time::timeout(
                    Duration::from_secs(3),
                    http.send_info_request_raw(&request),
                )
                .await??;
                Ok::<Limits, anyhow::Error>(serde_json::from_value(value)?)
            };
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                result = read => result,
            };
            let delay = match result {
                Ok(limits) => {
                    self.update(limits, baseline);
                    if self.state.lock().remaining(false).is_some_and(|r| r <= LOW) {
                        LOW_POLL
                    } else {
                        NORMAL_POLL
                    }
                }
                Err(err) => {
                    self.state.lock().failures += 1;
                    log::warn!("Hyperliquid userRateLimit refresh failed: {err}");
                    LOW_POLL
                }
            };
            tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                () = tokio::time::sleep(delay) => {},
                () = self.refresh.notified() => {},
            }
        }
    }

    /// At least one ordinary, unexpired action can currently pass admission.
    pub(crate) fn normal_ready(&self) -> bool {
        let s = *self.state.lock();
        s.normal_interval(1).is_some() && s.next_normal.is_none_or(|t| t <= Instant::now())
    }

    pub(crate) fn health(&self) -> Value {
        let s = *self.state.lock();
        let remaining = s.remaining(false);
        let state = match remaining {
            None => "unknown",
            _ if s.stale() => "stale",
            Some(r) if r <= RESERVE => "reserved",
            Some(r) if r <= LOW => "low",
            _ => "normal",
        };
        json!({
            "state": state,
            "cap": s.limits.map(|l| l.cap),
            "used": s.limits.map(|l| l.used),
            "surplus": s.limits.map(|l| l.surplus),
            "remaining": remaining,
            "cancel_remaining": s.remaining(true),
            "refresh_age_ms": s.refreshed.map(|t| t.elapsed().as_millis() as u64),
            "refresh_failures": s.failures,
            "throttled": s.throttled,
            "charged": s.charged,
            "pending": s.pending,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn address_quota_normal_poll_is_60s_and_wakes_immediately_on_low() {
        use axum::{Json, Router, routing::post};

        // Keep Tokio runnable during real I/O so only explicit advances move the
        // poll clock. Bound the wait by wall time, independent of executor speed.
        async fn wait_for_loopback(ready: impl Fn() -> bool) {
            let start = std::time::Instant::now();
            while !ready() {
                assert!(
                    start.elapsed() < Duration::from_secs(10),
                    "loopback stalled"
                );
                tokio::task::yield_now().await;
            }
        }

        let (tx, mut calls) = tokio::sync::mpsc::unbounded_channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = HyperliquidHttpClient::default();
        client.set_info_retry_config(0, Duration::ZERO, Duration::ZERO);
        client.set_base_info_url(format!("http://{}/info", listener.local_addr().unwrap()));
        let router = Router::new().route(
            "/info",
            post(move |Json(req): Json<Value>| {
                let tx = tx.clone();
                async move {
                    assert_eq!(req["type"], "userRateLimit");
                    tx.send(Instant::now()).unwrap();
                    Json(
                        json!({"nRequestsUsed": 0, "nRequestsCap": LOW + 1, "nRequestsSurplus": 0}),
                    )
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let quota = AddressQuota::default();
        let cancel = CancellationToken::new();
        let check = async {
            let start = Instant::now();
            for seconds in [0, 60] {
                let expected = start + Duration::from_secs(seconds);
                wait_for_loopback(|| quota.state.lock().refreshed == Some(expected)).await;
                assert_eq!(calls.try_recv().unwrap(), expected);
                if seconds == 0 {
                    tokio::time::advance(Duration::from_secs(59)).await;
                    tokio::task::yield_now().await;
                    assert!(calls.is_empty());
                    tokio::time::advance(Duration::from_secs(1)).await;
                }
            }
            let now = Instant::now();
            drop(quota.reserve(Cost::new(1, false), false).unwrap());
            assert_eq!(quota.health()["remaining"], LOW);
            wait_for_loopback(|| !calls.is_empty()).await;
            assert_eq!(calls.try_recv().unwrap(), now);
            cancel.cancel();
        };
        tokio::join!(quota.poll(&client, "0xabc", cancel.clone()), check);
        server.abort();
    }

    fn limits(remaining: u64) -> Limits {
        Limits {
            cap: 10_000,
            used: 10_000 - remaining,
            surplus: 0,
        }
    }

    #[test]
    fn wire_format_and_reserved_credit() {
        let req = InfoRequest::user_rate_limit("0xabc");
        assert_eq!(
            serde_json::to_value(req).unwrap(),
            json!({"type":"userRateLimit","user":"0xabc"})
        );
        let quota = AddressQuota::default();
        let data = json!({"cumVlm":"1000000", "nRequestsUsed":0,
                          "nRequestsCap":1_010_000, "nRequestsSurplus":456});
        quota.update(serde_json::from_value(data).unwrap(), 0);
        assert_eq!(quota.health()["remaining"], 1_010_456);
        assert_eq!(quota.health()["cancel_remaining"], 1_110_456);
        assert!(serde_json::from_value::<Limits>(json!({"nRequestsUsed": 0})).is_err());
    }

    #[test]
    fn counts_each_item_and_preserves_only_fully_protective_batches() {
        let mut order =
            json!({"a":0,"b":true,"p":"1","s":"1","r":true,"t":{"limit":{"tif":"Gtc"}}});
        let modify = json!({"oid":42,"order":order});
        let check = |value: Value, units, priority| {
            let cost = Cost::action(&serde_json::from_value(value).unwrap());
            assert_eq!((cost.units, cost.priority), (units, priority));
        };
        check(
            json!({"type":"order","orders":[order,order],"grouping":"na"}),
            2,
            true,
        );
        check(json!({"type":"modify","oid":43,"order":order}), 1, true);
        check(
            json!({"type":"batchModify","modifies":[modify,modify]}),
            2,
            true,
        );
        order["r"] = json!(false);
        check(
            json!({"type":"batchModify","modifies":[modify,{"oid":43,"order":order}]}),
            2,
            false,
        );
        check(
            json!({"type":"order","orders":[order,order,order],"grouping":"na"}),
            3,
            false,
        );
        check(
            json!({"type":"cancel","cancels":[{"a":0,"o":1},{"a":0,"o":2}]}),
            2,
            true,
        );
        let cancel = json!({"asset":0,"cloid":"0x00000000000000000000000000000000"});
        check(
            json!({"type":"cancelByCloid","cancels":[cancel,cancel]}),
            2,
            true,
        );
        check(json!({"type":"scheduleCancel"}), 1, true);
    }

    #[tokio::test(start_paused = true)]
    async fn paces_openings_and_never_locks_out_exits() {
        let quota = AddressQuota::default();
        let normal = Cost::new(1, false);
        quota.update(limits(RESERVE + 2), 0);
        assert!(quota.reserve(Cost::new(3, false), false).is_err());
        drop(quota.reserve(normal, false).unwrap());
        assert!(quota.reserve(normal, false).is_err());
        tokio::time::advance(LOW_POLL / 2).await;
        drop(quota.reserve(normal, false).unwrap());
        assert_eq!(quota.health()["state"], "reserved");
        tokio::time::advance(LOW_POLL).await;
        assert!(quota.reserve(normal, false).is_err());
        drop(quota.reserve(Cost::new(40, true), false).unwrap());
        assert_eq!(quota.health()["remaining"], 0);
        assert_eq!(quota.health()["cancel_remaining"], 9992);
        assert_eq!(quota.health()["throttled"], 3);
        quota.update(limits(500), 42);
        assert_eq!(quota.health()["state"], "normal");
        assert!(quota.reserve(normal, false).is_ok());
    }

    #[test]
    fn corrective_resize_is_charged_but_not_blocked_by_the_previous_modify() {
        for expires in [false, true] {
            let quota = AddressQuota::default();
            quota.update(limits(37), 0);
            let normal = Cost::new(1, false);
            let mut original = quota.reserve(normal, expires).unwrap();
            original.acknowledged(normal);
            drop(original);
            assert!(quota.reserve(normal, false).is_err());
            let corrective = Cost::corrective_modify();
            assert!(corrective.priority());
            drop(quota.reserve(corrective, false).unwrap());
            assert_eq!(quota.health()["remaining"], 35);
            assert!(quota.reserve(normal, false).is_err());
        }
    }

    #[test]
    fn concurrent_refresh_pending_work_and_expiration_penalty() {
        let quota = AddressQuota::default();
        let cost = Cost::new(4, false);
        let mut sent = quota.reserve(cost, true).unwrap();
        let baseline = quota.state.lock().charged;
        drop(quota.reserve(cost, false).unwrap());
        quota.update(limits(500), baseline);
        assert_eq!(quota.health()["remaining"], 476);
        sent.acknowledged(cost);
        drop(sent);
        assert_eq!(quota.health()["remaining"], 492);
        quota.reserve(cost, true).unwrap().not_sent();
        assert_eq!(quota.health()["remaining"], 492);
        drop(quota.reserve(cost, true).unwrap());
        assert_eq!(quota.health()["remaining"], 472);
        assert_eq!(quota.health()["pending"], 0);
        quota.update(limits(490), 28);
        assert_eq!(quota.health()["remaining"], 490);
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_and_stale_snapshots_have_bounded_fallback() {
        let quota = AddressQuota::default();
        let normal = Cost::new(1, false);
        assert_eq!(quota.health()["state"], "unknown");
        drop(
            quota
                .reserve(Cost::new(LOW as usize, false), false)
                .unwrap(),
        );
        drop(quota.reserve(normal, false).unwrap());
        assert!(quota.reserve(normal, false).is_err());
        quota.update(limits(500), LOW + 1);
        tokio::time::advance(STALE).await;
        assert_eq!(quota.health()["state"], "stale");
        drop(quota.reserve(normal, false).unwrap());
        assert!(quota.reserve(normal, false).is_err());
        assert!(quota.reserve(Cost::new(1, true), false).is_ok());
        tokio::time::advance(LOW_POLL).await;
        assert!(quota.reserve(normal, false).is_ok());
    }
}
