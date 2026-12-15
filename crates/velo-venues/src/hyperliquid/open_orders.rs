//! Short-lived, read-only Hyperliquid open-order snapshots for large HIP-3 universes.

use std::{collections::BTreeSet, time::Duration};

use nautilus_hyperliquid::velo::HyperliquidExecutionHandle;
use nautilus_network::{
    http::create_standard_nautilus_headers,
    websocket::{WebSocketClient, WebSocketConfig, channel_message_handler},
};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep_until, timeout};

// Leave room for execution and market data within the 1,000 subscriptions per IP.
const MAX_SUBSCRIPTIONS: usize = 500;
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(6);
pub(super) const REST_ONLY_LIMIT: usize = 40;

#[derive(Debug, Default)]
pub(super) struct SnapshotFeed {
    next_burst: tokio::sync::Mutex<Option<Instant>>,
}

impl SnapshotFeed {
    /// Never reuse snapshots across reconciliation attempts. Only return explicitly
    /// covered DEXes; the caller fetches everything else, including spot, via REST.
    pub(super) async fn snapshots(
        &self,
        handle: &HyperliquidExecutionHandle,
        dexes: &BTreeSet<Option<String>>,
        mut accept: impl FnMut(&str, Value) -> super::VenueResult<()>,
    ) -> super::VenueResult<()> {
        if dexes.len() <= REST_ONLY_LIMIT {
            return Ok(());
        }
        let names: Vec<_> = dexes.iter().filter_map(Option::as_deref).collect();
        for batch in names.chunks(MAX_SUBSCRIPTIONS) {
            // Recovery can retry every 200ms. Reserve at most 1,200 messages/min
            // sustained, leaving headroom under the shared 2,000/min WS limit.
            let mut next = self.next_burst.lock().await;
            if let Some(when) = *next {
                sleep_until(when).await;
            }
            *next = Some(Instant::now() + Duration::from_millis(50 * batch.len() as u64));
            drop(next);
            let mut pending: BTreeSet<_> = batch.iter().copied().collect();
            let mut invalid = None;
            let _ = timeout(SNAPSHOT_TIMEOUT, async {
                let config = WebSocketConfig::builder()
                    .url(handle.ws_client.url().to_owned())
                    .headers(create_standard_nautilus_headers())
                    .reconnect_max_attempts(0)
                    .build()
                    .ok()?;
                let (handler, mut messages) = channel_message_handler();
                let client = WebSocketClient::builder()
                    .config(config)
                    .message_handler(handler)
                    .connect()
                    .await
                    .ok()?;
                for dex in batch {
                    let sub = json!({
                        "method": "subscribe",
                        "subscription": {
                            "type": "openOrders", "user": handle.account_address, "dex": dex,
                        }
                    });
                    client.send_text(sub.to_string(), None).await.ok()?;
                }
                // An ACK without any data isn't coverage. Leave time for REST
                // fallback inside the four-second initial reconciliation grace.
                let first_snapshot = Instant::now() + Duration::from_secs(2);
                while !pending.is_empty() {
                    let message = if pending.len() == batch.len() {
                        tokio::time::timeout_at(first_snapshot, messages.recv())
                            .await
                            .ok()??
                    } else {
                        messages.recv().await?
                    };
                    if !message.is_text() {
                        continue;
                    }
                    let Ok(mut envelope) =
                        serde_json::from_slice::<Value>(message.into_data().as_ref())
                    else {
                        continue;
                    };
                    // ACKs, error frames, and other users' snapshots never prove an
                    // empty order book. A DEX is covered only by its own orders array.
                    if envelope["channel"] == "error" {
                        break;
                    }
                    if envelope["channel"] != "openOrders" {
                        continue;
                    }
                    let data = &mut envelope["data"];
                    if !data["user"]
                        .as_str()
                        .is_some_and(|user| user.eq_ignore_ascii_case(&handle.account_address))
                        || !data["orders"].is_array()
                    {
                        continue;
                    }
                    let Some(dex) = data["dex"].as_str() else {
                        continue;
                    };
                    if let Ok(index) = batch.binary_search(&dex) {
                        let dex = batch[index];
                        pending.remove(dex);
                        if let Err(err) = accept(dex, data["orders"].take()) {
                            invalid = Some(err);
                            break;
                        }
                    }
                }
                let _ = timeout(Duration::from_millis(300), client.disconnect()).await;
                Some(())
            })
            .await;
            if let Some(err) = invalid {
                return Err(err);
            }
        }
        Ok(())
    }
}
