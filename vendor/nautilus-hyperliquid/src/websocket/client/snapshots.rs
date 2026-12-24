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

type Snapshots = BTreeMap<Option<String>, Value>;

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
    ws_timeout: Option<&'static str>,
}

impl std::fmt::Display for SnapshotProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ws_ms = self
            .ws_start
            .map_or(self.ws_ms, |t| t.elapsed().as_millis());
        let rest_ms = self.started.elapsed().as_millis().saturating_sub(ws_ms);
        write!(
            f,
            "phase={} dex_count={} ws_received={} rest_backfill={} ws_ms={ws_ms} rest_ms={rest_ms} ws_timeout={}",
            self.phase,
            self.dex_count,
            self.ws_received,
            self.rest_backfill,
            self.ws_timeout.unwrap_or("none")
        )
    }
}

fn progress(update: impl FnOnce(&mut SnapshotProgress)) {
    let _ = PROGRESS.try_with(|p| update(&mut p.borrow_mut()));
}

impl HyperliquidWebSocketClient {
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
                ws_timeout: None,
            };
            PROGRESS
                .scope(RefCell::new(p), async {
                    let result = read.await;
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

    /// Missing entries require an individual read. ACKs never prove emptiness.
    pub async fn account_snapshots(
        &self,
        user: &str,
        order_dexes: &[&str],
    ) -> (Snapshots, Snapshots) {
        Self::observe_snapshot(async {
            progress(|p| {
                p.dex_count = order_dexes.len() + 1;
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
        for (index, batch) in order_dexes.chunks(500).enumerate() {
            let reservations = Reservations(
                &self.rate_limits,
                NEXT_WEBSOCKET_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            );
            let round = reader.read_batch(
                user,
                batch,
                index == 0,
                &reservations,
                &mut orders,
                &mut states,
            );
            let clean = timeout(Duration::from_secs(5), round)
                .await
                .unwrap_or_else(|_| {
                    progress(|p| p.ws_timeout = Some(p.phase));
                    false
                });
            if reader.overflow.load(Ordering::Acquire) {
                return (Snapshots::new(), Snapshots::new());
            }
            if !clean || self.signal.load(Ordering::Acquire) {
                return (orders, states);
            }
        }
        *slot = Some(reader);
        (orders, states)
    }
}

impl AccountReader {
    async fn send_snapshot_request(&self, limits: &WebSocketRateLimits, payload: Value) -> bool {
        // Debit the same shared message key exactly once, before the socket
        // write, so a timeout can distinguish throttling from transport delay.
        progress(|p| p.phase = "ws_rate_limit");
        limits.acquire_message().await;
        progress(|p| p.phase = "ws_send");
        self.client
            .send_text(payload.to_string(), None)
            .await
            .is_ok()
    }

    async fn read_batch(
        &mut self,
        user: &str,
        batch: &[&str],
        want_states: bool,
        reservations: &Reservations<'_>,
        orders: &mut Snapshots,
        states: &mut Snapshots,
    ) -> bool {
        let mut pending: BTreeSet<_> = batch.iter().copied().collect();
        let mut active = BTreeMap::new();
        let limits = reservations.0;
        for dex in want_states
            .then_some(None)
            .into_iter()
            .chain(batch.iter().copied().map(Some))
        {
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
                return false;
            }
            let payload = json!({"method":"subscribe","subscription":sub});
            if !self.send_snapshot_request(limits, payload).await {
                return false;
            }
            active.insert(dex.map(str::to_owned), sub);
        }
        progress(|p| p.phase = "ws_receive");
        while !pending.is_empty() || (want_states && states.is_empty()) {
            let Some(mut frame) = self.messages.recv().await else {
                return false;
            };
            if frame["channel"] == "error" {
                return false;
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
                    if !pending.remove(dex) && !orders.contains_key(&key) {
                        continue;
                    }
                    if !data["orders"].is_array() {
                        orders.remove(&key);
                        return false;
                    }
                    orders.insert(key, data["orders"].take());
                    progress(|p| p.ws_received = orders.len() + usize::from(!states.is_empty()));
                }
                Some("allDexsClearinghouseState") if want_states => {
                    let raw = frame["data"]["clearinghouseStates"].take();
                    let Ok(rows) = serde_json::from_value::<Vec<(String, Value)>>(raw) else {
                        return false;
                    };
                    let mut received = Snapshots::new();
                    for (dex, state) in rows {
                        let key = (!dex.is_empty()).then_some(dex);
                        if received.insert(key, state).is_some() {
                            states.clear();
                            return false;
                        }
                    }
                    *states = received;
                    progress(|p| p.ws_received = orders.len() + usize::from(!states.is_empty()));
                }
                _ => {}
            }
        }

        // Wait for every unsubscribe ACK before lending this reader to another
        // round. Ignore data in flight while the server drains subscriptions.
        for sub in active.values() {
            let payload = json!({"method":"unsubscribe","subscription":sub});
            if !self.send_snapshot_request(limits, payload).await {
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
