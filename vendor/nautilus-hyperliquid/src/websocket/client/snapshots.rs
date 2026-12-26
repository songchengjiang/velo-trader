// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! One bounded account reader per execution client, isolated from the action writer.
//! Only the socket is reused. Each read must collect fresh, account-scoped replies.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures_util::{Stream, StreamExt, stream};
use nautilus_network::websocket::MessageHandler;
use serde_json::{Value, json};
use tokio::{
    sync::mpsc,
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::tungstenite::Message;

use super::{
    HyperliquidWebSocketClient, LOOPBACK_ONLY, NEXT_WEBSOCKET_CLIENT_ID, WebSocketClient,
    WebSocketConfig, WebSocketRateLimits, create_standard_nautilus_headers, require_loopback,
};

use crate::common::consts::{
    HYPERLIQUID_WS_CONNECTIONS_PER_MINUTE, HYPERLIQUID_WS_MESSAGES_PER_MINUTE,
};

type Snapshots = BTreeMap<Option<String>, Value>;

// A full round can cost hundreds of additional unsubscribe messages on
// the same route as execution and quotes. Retire the dedicated reader when
// a new connection costs less of its own budget than draining this batch.
// Both budgets and the connection semaphore still apply to every reader.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Batch {
    OneShot,
    First,
    More,
}

impl Batch {
    fn for_page(index: usize, dex_count: usize) -> Self {
        if index != 0 {
            Self::More
        } else if dex_count <= PAGE_SIZE
            && dex_count + 1
                > (HYPERLIQUID_WS_MESSAGES_PER_MINUTE / HYPERLIQUID_WS_CONNECTIONS_PER_MINUTE)
                    as usize
        {
            Self::OneShot
        } else {
            Self::First
        }
    }
}

const PAGE_SIZE: usize = 500;

// Scoped to the future, including when two reads are joined on one task.
// The caller enforcing the outer deadline can still inspect an interrupted read.
tokio::task_local! {
    static PROGRESS: RefCell<SnapshotProgress>;
}

struct SnapshotProgress {
    started: Instant,
    phase: &'static str,
    dex_count: usize,
    ws_received: usize,
    rest_backfill: usize,
    ws_start: Option<Instant>,
    ws_ms: u128,
    pre_ws_rest_ms: Option<u128>,
    rate_limit_wait: Duration,
    waiting: usize,
    wait_start: Option<Instant>,
    ws_timeout: Option<&'static str>,
}

impl std::fmt::Display for SnapshotProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ws_ms = self
            .ws_start
            .map_or(self.ws_ms, |t| t.elapsed().as_millis());
        let rest_ms = self.started.elapsed().as_millis().saturating_sub(ws_ms);
        let pre = self.pre_ws_rest_ms.unwrap_or(rest_ms);
        let post = rest_ms.saturating_sub(pre);
        write!(
            f,
            "phase={} dex_count={} ws_received={} rest_backfill={} ws_ms={ws_ms} rest_ms={rest_ms} ws_timeout={} pre_ws_rest_ms={pre} post_ws_rest_ms={post} rate_limit_wait_ms={}",
            self.phase,
            self.dex_count,
            self.ws_received,
            self.rest_backfill,
            self.ws_timeout.unwrap_or("none"),
            (self.rate_limit_wait + self.wait_start.map_or(Duration::ZERO, |t| t.elapsed()))
                .as_millis()
        )
    }
}

fn progress(update: impl FnOnce(&mut SnapshotProgress)) {
    let _ = PROGRESS.try_with(|p| update(&mut p.borrow_mut()));
}

// Concurrent REST requests can queue together. Count their union once,
// including a partially elapsed wait when the snapshot watchdog fires.
struct RateWait;

impl Drop for RateWait {
    fn drop(&mut self) {
        progress(|p| {
            p.waiting = p.waiting.saturating_sub(1);
            if p.waiting == 0
                && let Some(start) = p.wait_start.take()
            {
                p.rate_limit_wait += start.elapsed();
            }
        });
    }
}

impl HyperliquidWebSocketClient {
    pub(crate) fn rate_wait() -> impl Drop {
        progress(|p| {
            p.waiting += 1;
            p.wait_start.get_or_insert_with(Instant::now);
        });
        RateWait
    }

    /// Record one account read, preserving the last WS phase if REST fills gaps.
    pub fn observe_snapshot<T>(read: impl Future<Output = T>) -> impl Future<Output = T> {
        // The account reader can be nested inside startup, recovery and
        // command futures. Keep its state out of the caller's stack frame.
        let read = Box::pin(read);
        async move {
            if PROGRESS.try_with(|_| ()).is_ok() {
                return read.await;
            }
            let p = SnapshotProgress {
                started: Instant::now(),
                phase: "rest_directory",
                dex_count: 0,
                ws_received: 0,
                rest_backfill: 0,
                ws_start: None,
                ws_ms: 0,
                pre_ws_rest_ms: None,
                rate_limit_wait: Duration::ZERO,
                waiting: 0,
                wait_start: None,
                ws_timeout: None,
            };
            PROGRESS
                .scope(RefCell::new(p), async {
                    let result = crate::http::rate_limits::critical(read).await;
                    PROGRESS.with(|p| log::info!("account snapshot {}", p.borrow()));
                    result
                })
                .await
        }
    }

    /// Bound a snapshot without losing progress when its future is dropped.
    pub async fn snapshot_until<T, E: std::fmt::Display>(
        deadline: Instant,
        read: impl Future<Output = Result<T, E>>,
    ) -> Result<Result<T, String>, String> {
        Self::observe_snapshot(async {
            let result = timeout_at(deadline, read).await;
            PROGRESS.with(|p| match result {
                Ok(Ok(value)) => Ok(Ok(value)),
                Ok(Err(e)) => Ok(Err(format!("{e} ({})", p.borrow()))),
                Err(_) => Err(p.borrow().to_string()),
            })
        })
        .await
    }

    /// Number of distinct DEXes requiring supplemental reads.
    pub fn snapshot_backfill(dex_count: usize, missing: usize) {
        progress(|p| {
            p.phase = "rest_backfill";
            p.dex_count = dex_count;
            p.rest_backfill = missing;
        });
    }

    pub(crate) fn snapshot_account_phase() {
        progress(|p| p.phase = "rest_account");
    }
}

#[tokio::test(start_paused = true)]
async fn snapshot_counts_overlapping_rate_wait_once_even_on_timeout() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let result = HyperliquidWebSocketClient::snapshot_until(deadline, async {
        let _first = HyperliquidWebSocketClient::rate_wait();
        let _other = HyperliquidWebSocketClient::rate_wait();
        std::future::pending::<Result<(), String>>().await
    })
    .await;
    let detail = result.unwrap_err();
    assert!(detail.contains("rate_limit_wait_ms=1000"), "{detail}");
}

pub(super) struct AccountReader {
    client: WebSocketClient,
    messages: mpsc::Receiver<Value>,
    overflow: Arc<AtomicBool>,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

impl std::fmt::Debug for AccountReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountReader").finish_non_exhaustive()
    }
}

struct Reservations<'a>(&'a WebSocketRateLimits, u64);

impl Drop for Reservations<'_> {
    fn drop(&mut self) {
        self.0.release_client(self.1);
    }
}

impl HyperliquidWebSocketClient {
    async fn connect_account_reader(&self) -> Option<AccountReader> {
        let limits = &self.rate_limits;
        let slot = limits.connection_slots.clone().try_acquire_owned().ok()?;
        let (tx, messages) = mpsc::channel(2048);
        let overflow = Arc::new(AtomicBool::new(false));
        let full = Arc::clone(&overflow);
        let handler: MessageHandler = Arc::new(move |msg| {
            if let Ok(Message::Text(text)) = Message::try_from(msg)
                && let Ok(frame) = serde_json::from_str::<Value>(&text)
                && frame["channel"] != "pong"
                && tx.try_send(frame).is_err()
            {
                full.store(true, Ordering::Release);
            }
        });
        let config = WebSocketConfig::builder()
            .url(self.url().to_owned())
            .headers(create_standard_nautilus_headers())
            .backend(self.transport_backend)
            .maybe_proxy_url(
                self.proxy_url
                    .as_ref()
                    .filter(|_| !LOOPBACK_ONLY)
                    .map(|value| value.expose_secret().to_owned()),
            )
            .heartbeat_interval_secs(25)
            .heartbeat_payload(json!({"method":"ping"}).to_string())
            .connect_timeout_ms(3_000)
            .reconnect_max_attempts(0)
            .build()
            .ok()?;
        let connect = WebSocketClient::builder()
            .config(config)
            .message_handler(handler)
            .rate_limiter(limits.messages.clone())
            .connection_rate_limiter(limits.connections.clone())
            .connection_rate_keys(Arc::from([limits.connection_key()]))
            .connect();
        let client = timeout(Duration::from_secs(3), connect).await.ok()?.ok()?;
        Some(AccountReader {
            client,
            messages,
            overflow,
            _slot: slot,
        })
    }

    /// Overlap the handshake with cancellation verification. No subscription
    /// or position read may start before the terminal and child evidence.
    pub async fn prepare_account_reader(&self) {
        if require_loopback(self.url()).is_err() {
            return;
        }
        let Ok(mut slot) = self.account_reader.try_lock() else {
            return;
        };
        if slot.is_none() {
            *slot = self.connect_account_reader().await;
        }
    }

    /// Missing entries require an individual read. ACKs never prove emptiness.
    pub async fn account_snapshots(
        &self,
        user: &str,
        order_dexes: &[&str],
    ) -> (Snapshots, Snapshots) {
        Self::observe_snapshot(async {
            progress(|p| {
                p.dex_count = order_dexes.len() + 1;
                p.pre_ws_rest_ms = Some(p.started.elapsed().as_millis());
                p.ws_start = Some(Instant::now());
                p.phase = "ws_reader";
            });
            let result = self.read_account_snapshots(user, order_dexes).await;
            progress(|p| {
                p.ws_ms = p.ws_start.take().unwrap().elapsed().as_millis();
                p.phase = "rest_backfill";
            });
            result
        })
        .await
    }

    async fn read_account_snapshots(
        &self,
        user: &str,
        order_dexes: &[&str],
    ) -> (Snapshots, Snapshots) {
        let mut orders = Snapshots::new();
        let mut states = Snapshots::new();
        if order_dexes.is_empty() || require_loopback(self.url()).is_err() {
            return (orders, states);
        }
        let mut slot = self.account_reader.lock().await;
        // Take ownership before the first await so an interrupted round cannot
        // leave a socket with late responses available to the next caller.
        let mut reader = match slot
            .take()
            .filter(|r| r.client.is_active() && r.messages.is_empty())
        {
            Some(reader) => reader,
            None => {
                progress(|p| p.phase = "ws_connect");
                match self.connect_account_reader().await {
                    Some(reader) => reader,
                    None => return (orders, states),
                }
            }
        };
        for (index, batch) in order_dexes.chunks(PAGE_SIZE).enumerate() {
            let page = Batch::for_page(index, order_dexes.len());
            let reservations = Reservations(
                &self.rate_limits,
                NEXT_WEBSOCKET_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            );
            let round =
                reader.read_batch(user, batch, page, &reservations, &mut orders, &mut states);
            let clean = timeout(Duration::from_secs(5), round)
                .await
                .unwrap_or_else(|_| {
                    progress(|p| p.ws_timeout = Some(p.phase));
                    false
                });
            if reader.overflow.load(Ordering::Acquire) {
                return (Snapshots::new(), Snapshots::new());
            }
            // Never pool a socket carrying active subscriptions or late frames.
            if !clean || page == Batch::OneShot || self.signal.load(Ordering::Acquire) {
                return (orders, states);
            }
        }
        *slot = Some(reader);
        (orders, states)
    }
}

impl AccountReader {
    async fn send_snapshot_request(
        client: &WebSocketClient,
        limits: &WebSocketRateLimits,
        payload: Value,
    ) -> bool {
        // Debit the same shared message key exactly once, before the socket
        // write, so a timeout can distinguish throttling from transport delay.
        progress(|p| p.phase = "ws_rate_limit");
        {
            let _wait = HyperliquidWebSocketClient::rate_wait();
            limits.acquire_message().await;
        }
        progress(|p| p.phase = "ws_send");
        client.send_text(payload.to_string(), None).await.is_ok()
    }

    async fn read_batch(
        &mut self,
        user: &str,
        batch: &[&str],
        page: Batch,
        reservations: &Reservations<'_>,
        orders: &mut Snapshots,
        states: &mut Snapshots,
    ) -> bool {
        let want_states = page != Batch::More;
        let limits = reservations.0;
        let client = &self.client;
        let subscriptions = want_states
            .then_some(None)
            .into_iter()
            .chain(batch.iter().copied().map(Some));
        let sending = stream::iter(subscriptions).then(|dex| async move {
            let sub = match dex {
                Some(d) => json!({"type":"openOrders","user":user,"dex":d}),
                None => json!({"type":"allDexsClearinghouseState","user":user}),
            };
            let key = dex.map_or_else(
                || "allDexsClearinghouseState".to_owned(),
                |d| format!("openOrders:{d}"),
            );
            if !matches!(
                limits.reserve_key(reservations.1, key, Some(user.to_ascii_lowercase())),
                Ok(true)
            ) {
                return None;
            }
            let payload = json!({"method":"subscribe","subscription":sub});
            Self::send_snapshot_request(client, limits, payload)
                .await
                .then(|| (dex.map(str::to_owned), sub))
        });
        let Some(mut active) =
            collect_replies(sending, &mut self.messages, user, orders, states).await
        else {
            return false;
        };
        if page == Batch::OneShot {
            return true;
        }

        // Wait for every unsubscribe ACK before lending this reader to another
        // round. Ignore data in flight while the server drains subscriptions.
        for sub in active.values() {
            let payload = json!({"method":"unsubscribe","subscription":sub});
            if !Self::send_snapshot_request(client, limits, payload).await {
                return false;
            }
        }
        progress(|p| p.phase = "ws_unsubscribe_ack");
        while !active.is_empty() {
            let Some(frame) = self.messages.recv().await else {
                return false;
            };
            if frame["channel"] == "error" {
                return false;
            }
            let data = &frame["data"];
            if frame["channel"] == "subscriptionResponse" && data["method"] == "unsubscribe" {
                let sub = &data["subscription"];
                let key = sub["dex"].as_str().map(str::to_owned);
                if active.get(&key) == Some(sub) {
                    active.remove(&key);
                }
            }
        }
        true
    }
}

// Drain responses even while the sender waits for message quota. If the
// round expires, the caller retains only actual replies for sent keys and
// backfills every other DEX. A subscribe ACK proves nothing about exposure.
async fn collect_replies(
    sending: impl Stream<Item = Option<(Option<String>, Value)>>,
    messages: &mut mpsc::Receiver<Value>,
    user: &str,
    orders: &mut Snapshots,
    states: &mut Snapshots,
) -> Option<Snapshots> {
    tokio::pin!(sending);
    let mut active = BTreeMap::new();
    let mut pending = BTreeSet::new();
    let mut sent = false;
    while !sent || !pending.is_empty() || (active.contains_key(&None) && states.is_empty()) {
        let mut frame = tokio::select! {
            biased;
            next = sending.next(), if !sent => {
                match next {
                    Some(subscription) => {
                        let (key, sub) = subscription?;
                        if let Some(dex) = &key {
                            pending.insert(dex.clone());
                        }
                        active.insert(key, sub);
                    }
                    None => {
                        sent = true;
                        progress(|p| p.phase = "ws_receive");
                    }
                }
                continue;
            }
            frame = messages.recv() => frame?,
        };
        if frame["channel"] == "error" {
            return None;
        }
        if !frame["data"]["user"]
            .as_str()
            .is_some_and(|u| u.eq_ignore_ascii_case(user))
        {
            continue;
        }
        match frame["channel"].as_str() {
            Some("openOrders") => {
                let data = &mut frame["data"];
                let Some(dex) = data["dex"].as_str() else {
                    continue;
                };
                let key = Some(dex.to_owned());
                if !active.contains_key(&key) {
                    continue;
                }
                pending.remove(dex);
                if !data["orders"].is_array() {
                    orders.remove(&key);
                    return None;
                }
                orders.insert(key, data["orders"].take());
                progress(|p| p.ws_received = orders.len() + usize::from(!states.is_empty()));
            }
            Some("allDexsClearinghouseState") if active.contains_key(&None) => {
                let raw = frame["data"]["clearinghouseStates"].take();
                let Ok(rows) = serde_json::from_value::<Vec<(String, Value)>>(raw) else {
                    return None;
                };
                let mut received = Snapshots::new();
                for (dex, state) in rows {
                    let key = (!dex.is_empty()).then_some(dex);
                    if received.insert(key, state).is_some() {
                        states.clear();
                        return None;
                    }
                }
                *states = received;
                progress(|p| p.ws_received = orders.len() + usize::from(!states.is_empty()));
            }
            _ => {}
        }
    }

    Some(active)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn throttled_sender_keeps_only_received_account_scoped_images() {
        let sending = stream::iter([None, Some("d1"), Some("d2")])
            .map(|dex| Some((dex.map(str::to_owned), Value::Null)))
            .chain(stream::pending());
        let (tx, mut rx) = mpsc::channel(8);
        for (user, dex) in [("other", "d2"), ("me", "unsent"), ("me", "d1")] {
            tx.try_send(json!({"channel":"openOrders","data":{
                "user":user,"dex":dex,"orders":[{"oid":1}]
            }}))
            .unwrap();
        }
        tx.try_send(json!({"channel":"subscriptionResponse","data":{
            "method":"subscribe","subscription":{"type":"openOrders","user":"me","dex":"d2"}
        }}))
        .unwrap();
        tx.try_send(json!({"channel":"allDexsClearinghouseState","data":{
            "user":"me","clearinghouseStates":[["",{"assetPositions":[]}]]
        }}))
        .unwrap();
        let mut orders = Snapshots::new();
        let mut states = Snapshots::new();
        {
            let read = collect_replies(sending, &mut rx, "me", &mut orders, &mut states);
            tokio::pin!(read);
            assert!(futures_util::poll!(read).is_pending());
        }
        assert_eq!(
            orders,
            BTreeMap::from([(Some("d1".into()), json!([{"oid":1}]))])
        );
        assert_eq!(
            states,
            BTreeMap::from([(None, json!({"assetPositions":[]}))])
        );
    }
}
