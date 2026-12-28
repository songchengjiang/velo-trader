//! Multi-connection Hyperliquid public WebSocket pool with shared IP rate budgets,
//! strict subscription ACK gating, heartbeat monitoring, full-jitter backoff, and
//! non-blocking backpressure sealing.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::{
    sync::{Mutex, mpsc::error::TrySendError, watch},
    time::Instant,
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

use crate::{
    config::{BookFeed, WsConfig},
    ingest::{
        http_client::ensure_rustls_provider,
        l2::{CompactBook, CompactBookFrame, decode_compact_frame},
    },
    metrics::Metrics,
    storage::writer::{CoinEvent, CoinPipelineHandle, ControlCmd, LegEvent},
    validate::{RawBook, RawTrade, now_utc_ms},
};

const MAX_WS_FRAME_BYTES: usize = 4 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const RECONNECT_BASE_BACKOFF: Duration = Duration::from_millis(250);
const RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Weighted REST requests use a refill rate, unlike the hard WS limits.
pub struct TokenBucket {
    capacity: f64,
    refill_per_sec: f64,
    state: Mutex<(f64, Instant)>,
}

impl TokenBucket {
    pub fn per_minute(rate_per_min: u32) -> Self {
        let cap = f64::from(rate_per_min.max(1));
        Self {
            capacity: cap,
            refill_per_sec: cap / 60.0,
            state: Mutex::new((cap, Instant::now())),
        }
    }

    pub async fn acquire_or_shutdown(
        &self,
        mut weight: u32,
        sd: &mut watch::Receiver<bool>,
    ) -> bool {
        while weight > 0 {
            if *sd.borrow() {
                return false;
            }
            let part = weight.min(self.capacity as u32);
            tokio::select! {biased; _=sd.changed()=>return false,_=self.acquire(part)=>weight-=part}
        }
        true
    }
    async fn acquire(&self, weight: u32) {
        let need = f64::from(weight.max(1));
        loop {
            let sleep_dur = {
                let mut guard = self.state.lock().await;
                let now = Instant::now();
                let dt = now.duration_since(guard.1).as_secs_f64();
                if dt > 0.0 {
                    guard.0 = (guard.0 + dt * self.refill_per_sec).min(self.capacity);
                    guard.1 = now;
                }
                if guard.0 >= need {
                    guard.0 -= need;
                    return;
                }
                let deficit = need - guard.0;
                Duration::from_secs_f64((deficit / self.refill_per_sec).max(0.01))
            };
            tokio::time::sleep(sleep_dur).await;
        }
    }
}

/// Each reservation occupies one slot for a full minute. All groups and
/// both legs contend for the same slots, including after a reconnect.
pub struct RollingMinute {
    limit: usize,
    used: std::sync::Mutex<VecDeque<Instant>>,
}

impl RollingMinute {
    fn new(limit: u32) -> Self {
        Self {
            limit: limit.max(1) as usize,
            used: Default::default(),
        }
    }

    fn reserve(&self, clock: impl FnOnce() -> Instant) -> Result<(), Instant> {
        const MINUTE: Duration = Duration::from_secs(60);
        let mut used = self.used.lock().expect("WS quota mutex poisoned");
        // Sample under the lock so reservations are always time ordered.
        let now = clock();
        while used.front().is_some_and(|t| *t + MINUTE <= now) {
            used.pop_front();
        }
        if used.len() == self.limit {
            return Err(used[0] + MINUTE);
        }
        used.push_back(now);
        Ok(())
    }

    pub async fn acquire_or_shutdown(&self, shutdown: &mut watch::Receiver<bool>) -> bool {
        while !*shutdown.borrow() {
            let Err(deadline) = self.reserve(Instant::now) else {
                return true;
            };
            tokio::select! {
                biased;
                _ = shutdown.changed() => return false,
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
        false
    }
}

pub struct WsRateBudget {
    pub connections: RollingMinute,
    pub messages: RollingMinute,
}

impl WsRateBudget {
    pub fn new(cfg: &WsConfig) -> Self {
        Self {
            connections: RollingMinute::new(cfg.conn_per_min),
            messages: RollingMinute::new(cfg.msg_per_min),
        }
    }
}

/// Deterministic coin sharding across `<= max_connections` WebSocket connections.
/// All channels (`l2Book`, `trades`) for a coin stay pinned to the same connection.
pub fn shard_coins(
    coins: &[String],
    max_connections: usize,
    max_subs_per_conn: usize,
) -> Vec<Vec<String>> {
    let mut sorted = coins.to_vec();
    sorted.sort();
    let max_coins_per_conn = (max_subs_per_conn / 2).max(1);
    let min_conns = sorted.len().div_ceil(max_coins_per_conn).max(1);
    let num_conns = min_conns
        .min(max_connections.max(1))
        .min(sorted.len().max(1));
    let mut groups: Vec<Vec<String>> = vec![Vec::new(); num_conns];
    for (idx, coin) in sorted.into_iter().enumerate() {
        groups[idx % num_conns].push(coin);
    }
    groups.retain(|g| !g.is_empty());
    groups
}

/// Spawns all sharded WebSocket connection tasks and returns their join handles.
pub fn spawn_ws_pool(
    ws_url: String,
    ws_cfg: WsConfig,
    handles: BTreeMap<String, CoinPipelineHandle>,
    metrics: Arc<Metrics>,
    shutdown: watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    ensure_rustls_provider();
    let coins: Vec<String> = handles.keys().cloned().collect();
    let legs = ws_cfg.redundancy.legs();
    let groups = shard_coins(
        &coins,
        ws_cfg.max_connections / legs,
        ws_cfg.max_subs_per_conn,
    );
    metrics
        .ws_expected_conns
        .store((groups.len() * legs) as u64, Ordering::Release);
    metrics
        .ws_groups
        .store(groups.len() as u64, Ordering::Release);

    let budget = Arc::new(WsRateBudget::new(&ws_cfg));
    let mut tasks = Vec::with_capacity(groups.len());

    for (conn_id, group_coins) in groups.into_iter().enumerate() {
        let mut group_handles = HashMap::with_capacity(group_coins.len());
        for c in &group_coins {
            if let Some(h) = handles.get(c) {
                group_handles.insert(c.clone(), h.clone());
            }
        }
        for leg in 0..legs {
            let group_handles = group_handles.clone();
            let group_coins = group_coins.clone();
            let url = ws_url.clone();
            let cfg = ws_cfg.clone();
            let budget = Arc::clone(&budget);
            let metrics = Arc::clone(&metrics);
            let shutdown = shutdown.clone();
            tasks.push(tokio::spawn(async move {
                run_ws_connection(
                    conn_id,
                    leg,
                    url,
                    cfg,
                    group_coins,
                    group_handles,
                    budget,
                    metrics,
                    shutdown,
                )
                .await;
            }));
        }
    }
    tasks
}

#[allow(clippy::too_many_arguments)]
async fn run_ws_connection(
    conn_id: usize,
    leg: usize,
    ws_url: String,
    cfg: WsConfig,
    coins: Vec<String>,
    handles: HashMap<String, CoinPipelineHandle>,
    budget: Arc<WsRateBudget>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut attempt: u32 = 0;
    let mut epoch = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        if leg == 1 {
            tokio::select! {_=shutdown.changed()=>break,_=tokio::time::sleep(Duration::from_millis(cfg.standby_stagger_ms))=>{}}
        }
        if !budget.connections.acquire_or_shutdown(&mut shutdown).await {
            break;
        }
        epoch += 1;
        let force = Arc::new(tokio::sync::Notify::new());
        let outcome = tokio::select! {
            _ = force.notified() => Ok(SessionExit::Fault {
                reason: "ws_leg_reset".into(),
                was_active: true,
            }),
            res=run_single_session(conn_id,leg,epoch,force.clone(),&ws_url,&cfg,&coins,&handles,&budget,&metrics,&mut shutdown)=>res,
        };

        if *shutdown.borrow() {
            break;
        }

        let (reason, reset_backoff) = match outcome {
            Ok(SessionExit::Shutdown) => break,
            Ok(SessionExit::Fault { reason, was_active }) => (reason, was_active),
            Err(err) => {
                warn!(conn_id, error = %err, "WS connection failed");
                ("ws_disconnect".to_owned(), false)
            }
        };

        // Wait for the pre-fault queue to drain before starting another epoch.
        let mut barriers = Vec::new();
        for h in handles.values() {
            let (done, rx) = tokio::sync::oneshot::channel();
            let cmd = ControlCmd::LegFault {
                leg,
                epoch,
                reason: reason.clone(),
                done,
            };
            tokio::select! {_=shutdown.changed()=>return,_=h.ctrl_tx.send(cmd)=>barriers.push(rx)}
        }
        for rx in barriers {
            tokio::select! {_=shutdown.changed()=>return,_=rx=>{}}
        }
        metrics.ws_reconnects.fetch_add(1, Ordering::Relaxed);

        if reset_backoff {
            attempt = 0;
        }
        let delay = full_jitter_backoff(attempt, RECONNECT_BASE_BACKOFF, RECONNECT_MAX_BACKOFF);
        attempt = attempt.saturating_add(1);
        warn!(conn_id, reason = %reason, backoff_ms = delay.as_millis() as u64, "reconnecting WS");

        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

enum SessionExit {
    Shutdown,
    Fault { reason: String, was_active: bool },
}

impl SessionExit {
    fn overflow() -> Self {
        Self::Fault {
            reason: "backpressure_overflow".into(),
            was_active: true,
        }
    }
}

#[derive(Deserialize)]
struct WireEnvelope {
    channel: String,
    #[serde(default)]
    data: serde_json::Value,
}

#[allow(clippy::too_many_arguments)]
async fn run_single_session(
    conn_id: usize,
    leg: usize,
    epoch: u64,
    force: Arc<tokio::sync::Notify>,
    ws_url: &str,
    cfg: &WsConfig,
    coins: &[String],
    handles: &HashMap<String, CoinPipelineHandle>,
    budget: &WsRateBudget,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<SessionExit> {
    let connect_fut = connect_async(ws_url);
    let (ws_stream, _) = tokio::select! {
        biased;
        _ = shutdown.changed() => {
            if *shutdown.borrow() { return Ok(SessionExit::Shutdown); }
            return Ok(SessionExit::Fault { reason: "ws_disconnect".into(), was_active: false });
        }
        res = tokio::time::timeout(CONNECT_TIMEOUT, connect_fut) => {
            res.context("WS connect timeout")?.context("WS handshake failed")?
        }
    };

    let (mut sink, mut stream) = ws_stream.split();
    let mut pending: HashSet<(String, String)> = HashSet::with_capacity(coins.len() * 2);
    for coin in coins {
        let (book_ch, book_payload) = match cfg.book_feed {
            BookFeed::Compact => (
                "l2",
                serde_json::json!({
                    "method": "subscribe",
                    "subscription": { "type": "l2", "c": coin }
                })
                .to_string(),
            ),
            BookFeed::Snapshot => (
                "l2Book",
                serde_json::json!({
                    "method": "subscribe",
                    "subscription": { "type": "l2Book", "coin": coin }
                })
                .to_string(),
            ),
        };
        if !budget.messages.acquire_or_shutdown(shutdown).await {
            return Ok(SessionExit::Shutdown);
        }
        sink.send(Message::Text(book_payload.into()))
            .await
            .context("failed to send book subscribe frame")?;
        pending.insert((book_ch.to_owned(), coin.clone()));

        let trades_payload = serde_json::json!({
            "method": "subscribe",
            "subscription": { "type": "trades", "coin": coin }
        })
        .to_string();
        if !budget.messages.acquire_or_shutdown(shutdown).await {
            return Ok(SessionExit::Shutdown);
        }
        sink.send(Message::Text(trades_payload.into()))
            .await
            .context("failed to send trades subscribe frame")?;
        pending.insert(("trades".to_owned(), coin.clone()));
    }

    let ack_deadline = Instant::now() + Duration::from_secs(cfg.subscribe_ack_timeout_secs);
    let ping_interval = Duration::from_secs(cfg.ping_interval_secs);
    let pong_timeout = Duration::from_secs(cfg.pong_timeout_secs);
    let mut next_ping = Instant::now()
        + if leg == 1 {
            ping_interval / 2
        } else {
            ping_interval
        };
    let mut pong_due: Option<(Instant, Instant)> = None; // (sent_at, due_at)
    let mut active = false;
    let dispatch = |coin: &str, event| {
        dispatch_event(
            coin,
            LegEvent {
                leg,
                epoch,
                event,
                received: Instant::now(),
            },
            handles,
            metrics,
        )
    };

    let mut compact_books: HashMap<String, CompactBook> = HashMap::new();

    struct ActiveGuard<'a> {
        metrics: &'a Metrics,
        group: usize,
        active: bool,
    }
    impl Drop for ActiveGuard<'_> {
        fn drop(&mut self) {
            if self.active {
                self.metrics.ws_group_active[self.group].fetch_sub(1, Ordering::AcqRel);
                self.metrics.ws_active_conns.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
    let mut active_guard = ActiveGuard {
        group: conn_id,
        metrics,
        active: false,
    };

    loop {
        let next_deadline = {
            let mut d = pong_due.map_or(next_ping, |(_, due)| due);
            if !active && ack_deadline < d {
                d = ack_deadline;
            }
            d
        };

        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    let _ = tokio::time::timeout(Duration::from_millis(200),sink.send(Message::Close(None))).await;
                    return Ok(SessionExit::Shutdown);
                }
            }
            _ = tokio::time::sleep_until(next_deadline) => {
                let now = Instant::now();
                if !active && now >= ack_deadline {
                    warn!(conn_id, missing = pending.len(), "WS subscription ACK timed out");
                    return Ok(SessionExit::Fault {
                        reason: "ws_subscribe_failed".into(),
                        was_active: false,
                    });
                }
                if let Some((_, due)) = pong_due
                    && now >= due
                {
                    warn!(conn_id, "WS heartbeat pong timed out");
                    return Ok(SessionExit::Fault {
                        reason: "ws_pong_timeout".into(),
                        was_active: active,
                    });
                }
                if now >= next_ping && pong_due.is_none() {
                    // Keep reading market data while waiting for ping quota.
                    if let Err(deadline) = budget.messages.reserve(Instant::now) {
                        next_ping = deadline;
                        continue;
                    }
                    if let Err(err) = sink.send(Message::Text(r#"{"method":"ping"}"#.into())).await {
                        warn!(conn_id, error = %err, "failed to send WS ping");
                        return Ok(SessionExit::Fault {
                            reason: "ws_disconnect".into(),
                            was_active: active,
                        });
                    }
                    let sent = Instant::now();
                    pong_due = Some((sent, sent + pong_timeout));
                    next_ping = sent + ping_interval;
                }
            }
            msg = stream.next() => {
                let Some(msg) = msg else {
                    return Ok(SessionExit::Fault {
                        reason: "ws_disconnect".into(),
                        was_active: active,
                    });
                };
                let msg = match msg {
                    Ok(m) => m,
                    Err(err) => {
                        warn!(conn_id, error = %err, "WS read error");
                        return Ok(SessionExit::Fault {
                            reason: "ws_disconnect".into(),
                            was_active: active,
                        });
                    }
                };
                match msg {
                    Message::Text(text) => {
                        if text.len() > MAX_WS_FRAME_BYTES {
                            warn!(conn_id, bytes = text.len(), "WS frame exceeds 4 MiB cap");
                            return Ok(SessionExit::Fault {
                                reason: "ws_protocol_error".into(),
                                was_active: active,
                            });
                        }
                        let env: WireEnvelope = match serde_json::from_str(&text) {
                            Ok(e) => e,
                            Err(err) => {
                                warn!(conn_id, error = %err, "malformed WS JSON frame");
                                return Ok(SessionExit::Fault {
                                    reason: "ws_protocol_error".into(),
                                    was_active: active,
                                });
                            }
                        };
                        match env.channel.as_str() {
                            "pong" => {
                                if let Some((sent, _)) = pong_due.take() {
                                    let rtt = sent.elapsed().as_millis() as u64;
                                    metrics.ws_last_rtt_ms.store(rtt, Ordering::Relaxed);
                                }
                            }
                            "subscriptionResponse" => {
                                let method = env.data.get("method").and_then(|v| v.as_str());
                                let sub = env.data.get("subscription");
                                let sub_type = sub.and_then(|s| s.get("type")).and_then(|v| v.as_str());
                                let sub_coin = sub
                                    .and_then(|s| s.get("coin").or_else(|| s.get("c")))
                                    .and_then(|v| v.as_str());
                                if method == Some("subscribe")
                                    && let (Some(t), Some(c)) = (sub_type, sub_coin)
                                {
                                    pending.remove(&(t.to_owned(), c.to_owned()));
                                    if !active && pending.is_empty() {
                                        for h in handles.values() {
                                            let cmd = ControlCmd::LegActive { leg, epoch, force: force.clone() };
                                            tokio::select! {
                                                _ = shutdown.changed() => return Ok(SessionExit::Shutdown),
                                                _ = h.ctrl_tx.send(cmd) => {}
                                            }
                                        }
                                        if epoch > 1 {
                                            metrics.funding_audit.notify_one();
                                        }
                                        metrics.ws_group_active[conn_id].fetch_add(1,Ordering::AcqRel);
                                        active = true;
                                        active_guard.active = true;
                                        metrics.ws_active_conns.fetch_add(1, Ordering::AcqRel);
                                        info!(
                                            conn_id,
                                            coins = coins.len(),
                                            book_feed = cfg.book_feed.as_str(),
                                            "WS subscriptions confirmed; stream active"
                                        );
                                    }
                                }
                            }
                            "error" => {
                                warn!(conn_id, data = %env.data, "upstream WS error frame");
                                let reason = if active { "ws_disconnect" } else { "ws_subscribe_failed" };
                                return Ok(SessionExit::Fault {
                                    reason: reason.into(),
                                    was_active: active,
                                });
                            }
                            "l2" => {
                                // Always maintain the compact book baseline (initial snapshot `s` may
                                // arrive before other coins' ACKs), but only dispatch to storage once active.
                                let frame = match decode_compact_frame(&env.data) {
                                    Ok(f) => f,
                                    Err(err) => {
                                        warn!(conn_id, error = %err, "invalid compact l2 frame; resyncing");
                                        metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                        return Ok(SessionExit::Fault {
                                            reason: "ws_l2_resync".into(),
                                            was_active: active,
                                        });
                                    }
                                };
                                match frame {
                                    CompactBookFrame::Snapshot(raw) => {
                                        let coin = raw.coin.clone();
                                        let book = match CompactBook::from_snapshot(raw) {
                                            Ok(b) => b,
                                            Err(err) => {
                                                warn!(conn_id, coin = %coin, error = %err, "invalid compact l2 snapshot");
                                                metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                                return Ok(SessionExit::Fault {
                                                    reason: "ws_l2_resync".into(),
                                                    was_active: active,
                                                });
                                            }
                                        };
                                        let materialized = book.to_raw_book();
                                        compact_books.insert(coin.clone(), book);
                                        if active && !dispatch(&coin, CoinEvent::Book(materialized)) {
                                            return Ok(SessionExit::overflow());
                                        }
                                    }
                                    CompactBookFrame::Update(upd) => {
                                        let coin = upd.coin.clone();
                                        let Some(book) = compact_books.get_mut(&coin) else {
                                            // Wait for initial snapshot `s` before applying deltas.
                                            continue;
                                        };
                                        if let Err(err) = book.apply(upd) {
                                            warn!(conn_id, coin = %coin, error = %err, "compact l2 apply failed; resyncing");
                                            metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                            return Ok(SessionExit::Fault {
                                                reason: "ws_l2_resync".into(),
                                                was_active: active,
                                            });
                                        }
                                        if active {
                                            let materialized = book.to_raw_book();
                                            if !dispatch(&coin, CoinEvent::Book(materialized)) {
                                                return Ok(SessionExit::overflow());
                                            }
                                        }
                                    }
                                }
                            }
                            "l2Book" => {
                                if !active {
                                    continue;
                                }
                                let raw: RawBook = match serde_json::from_value(env.data) {
                                    Ok(b) => b,
                                    Err(err) => {
                                        warn!(conn_id, error = %err, "invalid l2Book frame");
                                        metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                        return Ok(SessionExit::Fault{reason:"ws_protocol_error".into(),was_active:active});
                                    }
                                };
                                let coin = raw.coin.clone();
                                if !dispatch(&coin, CoinEvent::Book(raw)) {
                                    return Ok(SessionExit::overflow());
                                }
                            }
                            "trades" => {
                                if !active {
                                    continue;
                                }
                                let rows: Vec<RawTrade> = match serde_json::from_value(env.data) {
                                    Ok(r) => r,
                                    Err(err) => {
                                        warn!(conn_id, error = %err, "invalid trades frame");
                                        metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                        return Ok(SessionExit::Fault{reason:"ws_protocol_error".into(),was_active:active});
                                    }
                                };
                                for raw in rows {
                                    let coin = raw.coin.clone();
                                    if !dispatch(&coin, CoinEvent::Trade(raw)) {
                                        return Ok(SessionExit::overflow());
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    // Tungstenite handles protocol ping/pong automatically.
                    Message::Ping(_) => {}
                    Message::Pong(_) => {}
                    Message::Close(_) => {
                        return Ok(SessionExit::Fault {
                            reason: "ws_disconnect".into(),
                            was_active: active,
                        });
                    }
                    Message::Binary(_) | Message::Frame(_) => {
                        bail!("unexpected binary WS frame");
                    }
                }
            }
        }
    }
}

fn dispatch_event(
    coin: &str,
    event: LegEvent,
    handles: &HashMap<String, CoinPipelineHandle>,
    metrics: &Metrics,
) -> bool {
    let Some(h) = handles.get(coin) else {
        return true;
    };
    let queue = &h.leg_data_tx[event.leg];
    match queue.try_send(event) {
        Ok(()) => {
            metrics.frames_received.fetch_add(1, Ordering::Relaxed);
            metrics.observe_queue_depth((queue.max_capacity() - queue.capacity()) as u64);
            true
        }
        Err(TrySendError::Full(_)) => {
            metrics
                .backpressure_overflows
                .fetch_add(1, Ordering::Relaxed);
            false
        }
        Err(TrySendError::Closed(_)) => false,
    }
}

fn full_jitter_backoff(attempt: u32, base: Duration, cap: Duration) -> Duration {
    let max_ms = (base.as_millis() as u64)
        .saturating_mul(1u64 << attempt.min(16))
        .min(cap.as_millis() as u64);
    if max_ms == 0 {
        return Duration::ZERO;
    }
    let mut hasher = DefaultHasher::new();
    attempt.hash(&mut hasher);
    now_utc_ms().hash(&mut hasher);
    std::process::id().hash(&mut hasher);
    Duration::from_millis((hasher.finish() % max_ms).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r06_rolling_minute_expires_each_reservation_individually() {
        let budget = WsRateBudget::new(&WsConfig {
            conn_per_min: 10,
            msg_per_min: 20,
            ..Default::default()
        });
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        for (quota, limit) in [(&budget.connections, 10), (&budget.messages, 20)] {
            let reserve = |ms| quota.reserve(|| at(ms));
            for i in 0..limit {
                assert_eq!(reserve(100 * i), Ok(()));
            }
            for ms in [6000, 59999] {
                assert_eq!(reserve(ms), Err(at(60000)));
            }
            assert_eq!(reserve(60000), Ok(()));
            assert_eq!(reserve(60099), Err(at(60100)));
            assert_eq!(reserve(60100), Ok(()));
        }
    }

    #[tokio::test]
    async fn r06_shared_minute_waits_are_interruptible() {
        let budget = WsRateBudget::new(&WsConfig {
            conn_per_min: 1,
            msg_per_min: 2,
            ..Default::default()
        });
        let (tx, mut rx) = watch::channel(false);
        assert!(budget.connections.acquire_or_shutdown(&mut rx).await);
        for _ in 0..2 {
            assert!(budget.messages.acquire_or_shutdown(&mut rx).await);
        }
        let mut peer = rx.clone();
        let wait = async {
            tokio::join!(
                budget.connections.acquire_or_shutdown(&mut rx),
                budget.messages.acquire_or_shutdown(&mut peer)
            )
        };
        tokio::pin!(wait);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut wait)
                .await
                .is_err()
        );
        tx.send(true).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(300), wait)
                .await
                .unwrap(),
            (false, false)
        );
    }

    #[test]
    fn coin_sharding_is_deterministic_and_bounded() {
        let coins: Vec<String> = (0..10).map(|i| format!("COIN{i}")).collect();
        let groups = shard_coins(&coins, 2, 150);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].len(), 10);

        let groups2 = shard_coins(&coins, 4, 10); // max 5 coins/conn -> 2 conns
        assert_eq!(groups2.len(), 2);
        assert_eq!(groups2[0].len() + groups2[1].len(), 10);
    }
}
