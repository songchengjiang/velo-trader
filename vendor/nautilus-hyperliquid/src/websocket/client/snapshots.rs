// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! One bounded account reader per execution client, isolated from the action writer.
//! Only the socket is reused. Each read must collect fresh, account-scoped replies.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use nautilus_network::websocket::MessageHandler;
use serde_json::{Value, json};
use tokio::{sync::mpsc, time::timeout};
use tokio_tungstenite::tungstenite::Message;

use super::{
    HyperliquidWebSocketClient, LOOPBACK_ONLY, NEXT_WEBSOCKET_CLIENT_ID, WebSocketClient,
    WebSocketConfig, WebSocketRateLimits, create_standard_nautilus_headers, require_loopback,
};

type Snapshots = BTreeMap<Option<String>, Value>;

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
            None => match self.connect_account_reader().await {
                Some(reader) => reader,
                None => return (orders, states),
            },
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
                .unwrap_or(false);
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
            if self
                .client
                .send_text(payload.to_string(), Some(&[limits.message_key()]))
                .await
                .is_err()
            {
                return false;
            }
            active.insert(dex.map(str::to_owned), sub);
        }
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
                }
                _ => {}
            }
        }

        // Wait for every unsubscribe ACK before lending this reader to another
        // round. Ignore data in flight while the server drains subscriptions.
        for sub in active.values() {
            let payload = json!({"method":"unsubscribe","subscription":sub});
            if self
                .client
                .send_text(payload.to_string(), Some(&[limits.message_key()]))
                .await
                .is_err()
            {
                return false;
            }
        }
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
