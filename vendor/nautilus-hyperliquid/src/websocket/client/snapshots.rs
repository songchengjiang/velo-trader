// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! One-shot account reads. Keep recovery traffic off the execution socket and its action writer.

use std::{collections::BTreeMap, sync::atomic::Ordering, time::Duration};

use nautilus_network::websocket::channel_message_handler;
use serde_json::{Value, json};
use tokio::time::timeout;

use super::{
    HyperliquidWebSocketClient, LOOPBACK_ONLY, NEXT_WEBSOCKET_CLIENT_ID, WebSocketClient,
    WebSocketConfig, WebSocketRateLimits, create_standard_nautilus_headers, require_loopback,
};

type Snapshots = BTreeMap<Option<String>, Value>;

struct Reservations<'a>(&'a WebSocketRateLimits, u64);

impl Drop for Reservations<'_> {
    fn drop(&mut self) {
        self.0.release_client(self.1);
    }
}

impl HyperliquidWebSocketClient {
    /// Return only explicitly observed account snapshots (orders, clearinghouses).
    /// A missing key always requires a separate read. Acknowledgements never prove emptiness.
    pub async fn account_snapshots(
        &self,
        user: &str,
        order_dexes: &[&str],
    ) -> (Snapshots, Snapshots) {
        let mut orders = Snapshots::new();
        let mut states = Snapshots::new();
        if require_loopback(self.url()).is_err() {
            return (orders, states);
        }
        // Bound each burst and leave subscription slots for normal data and execution.
        for (index, batch) in order_dexes.chunks(500).enumerate() {
            let want_states = index == 0;
            let limits = &self.rate_limits;
            let Ok(_slot) = limits.connection_slots.clone().try_acquire_owned() else {
                break;
            };
            let reservations = Reservations(
                limits,
                NEXT_WEBSOCKET_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            );
            let (handler, mut messages) = channel_message_handler();
            let Ok(config) = WebSocketConfig::builder()
                .url(self.url().to_owned())
                .headers(create_standard_nautilus_headers())
                .backend(self.transport_backend)
                .maybe_proxy_url(
                    self.proxy_url
                        .as_ref()
                        .filter(|_| !LOOPBACK_ONLY)
                        .map(|value| value.expose_secret().to_owned()),
                )
                .connect_timeout_ms(3_000)
                .reconnect_max_attempts(0)
                .build()
            else {
                break;
            };
            let connect = WebSocketClient::builder()
                .config(config)
                .message_handler(handler)
                .rate_limiter(limits.messages.clone())
                .connection_rate_limiter(limits.connections.clone())
                .connection_rate_keys(std::sync::Arc::from([limits.connection_key()]))
                .connect();
            let Ok(Ok(client)) = timeout(Duration::from_secs(3), connect).await else {
                break;
            };
            let mut pending: std::collections::BTreeSet<_> = batch.iter().copied().collect();
            let _ = timeout(Duration::from_secs(5), async {
                let subscriptions = want_states
                    .then_some(None)
                    .into_iter()
                    .chain(batch.iter().copied().map(Some));
                for dex in subscriptions {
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
                        break;
                    }
                    let payload = json!({"method":"subscribe","subscription":sub});
                    if client
                        .send_text(payload.to_string(), Some(&[limits.message_key()]))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                while !pending.is_empty() || (want_states && states.is_empty()) {
                    let Some(message) = messages.recv().await else {
                        break;
                    };
                    if !message.is_text() {
                        continue;
                    }
                    let Ok(mut frame) =
                        serde_json::from_slice::<Value>(message.into_data().as_ref())
                    else {
                        continue;
                    };
                    if frame["channel"] == "error" {
                        break;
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
                                break;
                            }
                            orders.insert(key, data["orders"].take());
                        }
                        Some("allDexsClearinghouseState") if want_states => {
                            let raw = frame["data"]["clearinghouseStates"].take();
                            let Ok(rows) = serde_json::from_value::<Vec<(String, Value)>>(raw)
                            else {
                                break;
                            };
                            let mut received = Snapshots::new();
                            for (dex, state) in rows {
                                let key = (!dex.is_empty()).then_some(dex);
                                if received.insert(key, state).is_some() {
                                    states.clear();
                                    return;
                                }
                            }
                            states = received;
                        }
                        _ => {}
                    }
                }
            })
            .await;
            let _ = timeout(Duration::from_millis(300), client.disconnect()).await;
        }
        (orders, states)
    }
}
