// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! Account mirror, isolated from the action writer and owned by a single task.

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
    sync::{mpsc, oneshot},
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::tungstenite::Message;

use super::{
    HyperliquidWebSocketClient, LOOPBACK_ONLY, NEXT_WEBSOCKET_CLIENT_ID, WebSocketClient,
    WebSocketConfig, WebSocketRateLimits, create_standard_nautilus_headers, require_loopback,
};

use crate::{
    common::consts::MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS,
    http::models::ClearinghouseState,
    velo::{HyperliquidExecutionGates, PerpDexScope},
    websocket::rate_limits::WsPriority,
};
use MirrorDegradeReason::*;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use std::sync::atomic::AtomicU64;
use tokio_util::sync::CancellationToken;
type Snapshots = BTreeMap<Option<String>, Value>;

// Scoped to the future, including when two reads are joined on one task.
// The caller enforcing the outer deadline can still inspect an interrupted read.
tokio::task_local! {
    static PROGRESS: RefCell<SnapshotProgress>;
}

struct SnapshotProgress {
    mirror_state: &'static str,
    touched_rest: usize,
    missing_dexes: usize,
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
            "phase={} dex_count={} ws_received={} rest_backfill={} ws_ms={ws_ms} rest_ms={rest_ms} ws_timeout={} pre_ws_rest_ms={pre} post_ws_rest_ms={post} rate_limit_wait_ms={} mirror_state={} touched_rest={} missing_dexes={}",
            self.phase,
            self.dex_count,
            self.ws_received,
            self.rest_backfill,
            self.ws_timeout.unwrap_or("none"),
            (self.rate_limit_wait + self.wait_start.map_or(Duration::ZERO, |t| t.elapsed()))
                .as_millis(),
            self.mirror_state,
            self.touched_rest,
            self.missing_dexes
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
                mirror_state: "disconnected",
                touched_rest: 0,
                missing_dexes: 0,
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
        read: impl Future<Output = std::result::Result<T, E>>,
    ) -> std::result::Result<std::result::Result<T, String>, String> {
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
            p.missing_dexes = missing;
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
        std::future::pending::<std::result::Result<(), String>>().await
    })
    .await;
    let detail = result.unwrap_err();
    assert!(detail.contains("rate_limit_wait_ms=1000"), "{detail}");
}

const KEEPALIVE: Duration = Duration::from_secs(25);
const PING_TIMEOUT: Duration = Duration::from_secs(2);
type Names = BTreeSet<String>;
type Result<T> = std::result::Result<T, MirrorDegradeReason>;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MirrorDegradeReason {
    Disconnected,
    ChannelOverflow,
    VenueErrorFrame,
    MalformedFrame,
    PingTimeout,
    SubscriptionQuotaExceeded,
    ScopeLimitExceeded,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum MirrorStatus {
    #[default]
    Disconnected,
    Bootstrapping {
        generation: u64,
    },
    Ready {
        generation: u64,
        synced_at_ms: u64,
    },
    Degraded {
        generation: u64,
        reason: MirrorDegradeReason,
    },
}

impl MirrorStatus {
    fn label(self) -> &'static str {
        match self {
            Self::Disconnected => "disconnected",
            Self::Bootstrapping { .. } => "bootstrapping",
            Self::Ready { .. } => "ready",
            Self::Degraded { .. } => "degraded",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct OutOfScopeDexPosition {
    pub dex: String,
    pub coin: String,
    pub signed_qty: Decimal,
    pub observed_at_ms: u64,
}

impl std::fmt::Display for OutOfScopeDexPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "out_of_scope_dex_position: non-zero position {}={} on out-of-scope DEX '{}'; add '{}' to --perp-dexes or flatten externally",
            self.coin, self.signed_qty, self.dex, self.dex
        )
    }
}

#[derive(Debug, Default)]
pub(crate) struct MirrorHealth {
    pub scope: PerpDexScope,
    pub status: MirrorStatus,
    pub outside: Vec<OutOfScopeDexPosition>,
    pub scope_error: Option<String>,
    validated: bool,
    watched: Names,
    twap_history_seen: bool,
    twap_slices_seen: bool,
    pause_consumer: Option<Arc<tokio::sync::Notify>>,
    twap_revision: u64,
}

#[derive(Debug, Default)]
pub(super) struct PersistentAccountMirror {
    actor: Mutex<Option<ActorHandle>>,
    gates: Mutex<Option<HyperliquidExecutionGates>>,
    touched: Arc<RwLock<Names>>,
    generation: Arc<AtomicU64>,
}

struct ActorHandle {
    user: String,
    commands: mpsc::Sender<Command>,
    shutdown: CancellationToken,
}

impl std::fmt::Debug for ActorHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActorHandle").finish_non_exhaustive()
    }
}

impl Drop for ActorHandle {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

type Reply = oneshot::Sender<Result<(Snapshots, Snapshots)>>;
enum Command {
    Prepare,
    Read(Names, Reply),
}

impl PersistentAccountMirror {
    pub(super) fn stop(&self) {
        self.actor.lock().take();
        if let Some(gates) = self.gates.lock().as_ref() {
            gates.mirror.write().status = MirrorStatus::Disconnected;
        }
    }

    fn gates(&self) -> HyperliquidExecutionGates {
        self.gates
            .lock()
            .get_or_insert_with(HyperliquidExecutionGates::new)
            .clone()
    }
}

impl HyperliquidWebSocketClient {
    pub(crate) fn bind_account_mirror(
        &self,
        scope: PerpDexScope,
        gates: HyperliquidExecutionGates,
    ) {
        gates.mirror.write().scope = scope;
        *self.account_mirror.gates.lock() = Some(gates);
    }

    pub fn record_touched_dex(&self, dex: Option<&str>) {
        if let Some(dex) = dex.filter(|s| !s.is_empty()) {
            self.account_mirror.touched.write().insert(dex.to_owned());
        }
    }

    pub fn touched_dexes(&self) -> Names {
        self.account_mirror.touched.read().clone()
    }

    /// A change detector only. The baseline must come from validated REST,
    /// and a consumer needs a subsequent successful FIFO barrier on this socket.
    pub fn twap_mirror_revision(&self) -> Option<(u64, u64)> {
        let gates = self.account_gates();
        let health = gates.mirror.read();
        let MirrorStatus::Ready { generation, .. } = health.status else {
            return None;
        };
        (health.twap_history_seen && health.twap_slices_seen && health.twap_revision != u64::MAX)
            .then_some((generation, health.twap_revision))
    }

    /// Loopback stress harness. Hold the consumer on the next barrier until
    /// the network producer has actually exhausted all 4096 queue slots.
    #[doc(hidden)]
    pub fn pause_loopback_mirror_until_full(&self) {
        assert!(self.url().starts_with("ws://127.0.0.1:"));
        self.account_gates().mirror.write().pause_consumer = Some(Arc::default());
    }

    pub fn mirror_status(&self) -> MirrorStatus {
        self.account_mirror.gates().mirror.read().status
    }

    pub(crate) fn account_gates(&self) -> HyperliquidExecutionGates {
        self.account_mirror.gates()
    }

    pub(crate) fn mirror_scope(&self) -> PerpDexScope {
        self.account_mirror.gates().mirror.read().scope.clone()
    }

    pub fn mirror_targets(&self, directory: &Names) -> anyhow::Result<Names> {
        let gates = self.account_mirror.gates();
        let mut health = gates.mirror.write();
        let mut targets = match &health.scope {
            PerpDexScope::AutoAll => directory.clone(),
            PerpDexScope::Explicit { dexes } => dexes.iter().cloned().collect(),
        };
        let undeclared = targets.difference(directory).next().cloned();
        targets.extend(health.watched.iter().cloned());
        targets.extend(self.touched_dexes());
        let max = MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS;
        let error = if health.scope == PerpDexScope::AutoAll && directory.len() > max {
            Some(format!(
                "perp_dex_scope_required: Hyperliquid lists {} builder DEXes, exceeding the safe single-IP mirror ceiling ({max}). Restart with --perp-dexes default or --perp-dexes default,<dex1>,<dex2> or set VELO_PERP_DEXES.",
                directory.len()
            ))
        } else if targets.len() > max {
            Some(format!(
                "mirror_subscription_budget_exceeded: {} > {max}",
                targets.len()
            ))
        } else if !health.validated {
            undeclared.map(|name| format!("unknown_perp_dex: {name}"))
        } else {
            None
        };
        if let Some(error) = error {
            let startup = !health.validated;
            let changed = health.scope_error.as_ref() != Some(&error);
            health.scope_error = Some(error.clone());
            drop(health);
            if changed {
                gates.revoke_account_snapshot();
            }
            if startup {
                gates.startup_progress.fail(&error);
            }
            anyhow::bail!(error)
        }
        health.validated = true;
        health.scope_error = None;
        health.watched.extend(targets.iter().cloned());
        Ok(targets)
    }

    fn mirror_sender(&self, user: &str) -> Result<mpsc::Sender<Command>> {
        require_loopback(self.url()).map_err(|_| Disconnected)?;
        let mut slot = self.account_mirror.actor.lock();
        if let Some(handle) = slot.as_ref() {
            if !handle.user.eq_ignore_ascii_case(user) {
                return Err(MalformedFrame);
            }
            if !handle.commands.is_closed() {
                return Ok(handle.commands.clone());
            }
        }
        let config = WebSocketConfig::builder()
            .url(self.url().to_owned())
            .headers(create_standard_nautilus_headers())
            .backend(self.transport_backend)
            .maybe_proxy_url(
                self.proxy_url
                    .as_ref()
                    .filter(|_| !LOOPBACK_ONLY)
                    .map(|v| v.expose_secret().to_owned()),
            )
            .connect_timeout_ms(3000)
            .reconnect_max_attempts(0)
            .build()
            .map_err(|_| Disconnected)?;
        let (commands, rx) = mpsc::channel(32);
        let shutdown = CancellationToken::new();
        *slot = Some(ActorHandle {
            user: user.to_owned(),
            commands: commands.clone(),
            shutdown: shutdown.clone(),
        });
        let actor = Actor {
            config,
            user: user.to_owned(),
            limits: self.rate_limits.clone(),
            gates: self.account_mirror.gates(),
            touched: self.account_mirror.touched.clone(),
            sequence: self.account_mirror.generation.clone(),
        };
        tokio::spawn(async move {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => {},
                () = Box::pin(actor.run(rx)) => {},
            }
        });
        Ok(commands)
    }

    pub async fn prepare_account_mirror(&self, user: &str) {
        if !matches!(
            self.mirror_status(),
            MirrorStatus::Ready { .. } | MirrorStatus::Bootstrapping { .. }
        ) && let Ok(sender) = self.mirror_sender(user)
        {
            let _ = sender.try_send(Command::Prepare);
        }
    }

    pub async fn mirror_barrier_read(
        &self,
        user: &str,
        targets: &Names,
    ) -> Result<(Snapshots, Snapshots)> {
        if targets.len() > MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS {
            let gates = self.account_gates();
            gates.mirror.write().scope_error = Some("mirror_subscription_budget_exceeded".into());
            gates.revoke_account_snapshot();
            return Err(ScopeLimitExceeded);
        }
        progress(|p| {
            p.dex_count = targets.len() + 1;
            p.pre_ws_rest_ms = Some(p.started.elapsed().as_millis());
            p.ws_start = Some(Instant::now());
            p.phase = "ws_barrier";
        });
        let (tx, rx) = oneshot::channel();
        self.mirror_sender(user)?
            .send(Command::Read(targets.clone(), tx))
            .await
            .map_err(|_| Disconnected)?;
        let result = rx.await.map_err(|_| Disconnected)?;
        let status = self.mirror_status();
        progress(|p| {
            p.ws_ms = p.ws_start.take().unwrap().elapsed().as_millis();
            p.mirror_state = status.label();
            if let Ok((orders, states)) = &result {
                p.ws_received = orders.len() + usize::from(!states.is_empty());
                if !matches!(status, MirrorStatus::Ready { .. }) {
                    p.ws_timeout = Some("ws_receive");
                }
            } else if matches!(result, Err(PingTimeout)) {
                p.ws_timeout = Some("ws_barrier");
            }
            p.phase = "rest_backfill";
        });
        result
    }

    pub fn scoped_progress() {
        progress(|p| {
            p.phase = "rest_scoped";
            p.dex_count = 1;
            p.mirror_state = "scoped";
            p.touched_rest = 1;
        });
    }

    pub(crate) fn touched_progress(count: usize) {
        progress(|p| p.touched_rest = count);
    }
}

struct Actor {
    config: WebSocketConfig,
    user: String,
    limits: Arc<WebSocketRateLimits>,
    gates: HyperliquidExecutionGates,
    touched: Arc<RwLock<Names>>,
    sequence: Arc<AtomicU64>,
}

struct Reservations {
    limits: Arc<WebSocketRateLimits>,
    id: u64,
    _slot: tokio::sync::OwnedSemaphorePermit,
}
impl Drop for Reservations {
    fn drop(&mut self) {
        self.limits.release_client(self.id);
    }
}

struct Session {
    client: WebSocketClient,
    messages: mpsc::Receiver<Value>,
    overflow: Arc<AtomicBool>,
    reservations: Reservations,
    image: Image,
    keepalive: Instant,
}

#[derive(Default)]
struct Image {
    subscribed: Names,
    orders: Snapshots,
    states: Snapshots,
    pings_sent: u64,
    pongs_received: u64,
    ping_deadline: Option<Instant>,
}

fn now_ms() -> u64 {
    nautilus_core::time::get_atomic_clock_realtime().get_time_ms()
}

impl Image {
    fn synced(&self) -> bool {
        self.states.contains_key(&None) && self.orders.len() == self.subscribed.len()
    }

    fn barrier_pending(&self, target: u64) -> bool {
        self.pongs_received < target
    }

    fn apply(&mut self, mut frame: Value, actor: &Actor) -> Result<()> {
        let data = &frame["data"];
        match frame["channel"].as_str() {
            Some("pong") if self.pongs_received < self.pings_sent => {
                self.pongs_received += 1;
                if self.pongs_received == self.pings_sent {
                    self.ping_deadline = None;
                }
            }
            Some("subscriptionResponse") => {}
            Some(channel @ ("userTwapHistory" | "userTwapSliceFills")) => {
                let history = channel == "userTwapHistory";
                let field = if history { "history" } else { "twapSliceFills" };
                if !data["user"]
                    .as_str()
                    .is_some_and(|u| u.eq_ignore_ascii_case(&actor.user))
                    || !data[field].is_array()
                {
                    return Err(MalformedFrame);
                }
                // Never infer a terminal or a quantity from these notifications.
                // Even duplicate or empty updates invalidate a prior proof.
                let mut health = actor.gates.mirror.write();
                health.twap_revision = health.twap_revision.saturating_add(1);
                if data["isSnapshot"] == true {
                    if history {
                        health.twap_history_seen = true;
                    } else {
                        health.twap_slices_seen = true;
                    }
                }
            }
            Some("error") => {
                log::error!("Account mirror error: {data}");
                return Err(VenueErrorFrame);
            }
            Some("openOrders" | "allDexsClearinghouseState")
                if !data["user"]
                    .as_str()
                    .is_some_and(|u| u.eq_ignore_ascii_case(&actor.user)) =>
            {
                return Err(MalformedFrame);
            }
            Some("openOrders") => {
                let dex = data["dex"]
                    .as_str()
                    .filter(|d| self.subscribed.contains(*d))
                    .ok_or(MalformedFrame)?
                    .to_owned();
                if !data["orders"].is_array() {
                    return Err(MalformedFrame);
                }
                if data["orders"].as_array().is_some_and(|r| !r.is_empty()) {
                    actor.touched.write().insert(dex.clone());
                }
                self.orders
                    .insert(Some(dex), frame["data"]["orders"].take());
            }
            Some("allDexsClearinghouseState") => {
                let rows: Vec<(String, Value)> =
                    serde_json::from_value(frame["data"]["clearinghouseStates"].take())
                        .map_err(|_| MalformedFrame)?;
                let mut states = Snapshots::new();
                for (name, state) in rows {
                    if states
                        .insert((!name.is_empty()).then_some(name), state)
                        .is_some()
                    {
                        return Err(MalformedFrame);
                    }
                }
                if !states.contains_key(&None) {
                    return Err(MalformedFrame);
                }
                actor.observe_states(&states)?;
                self.states = states;
            }
            _ => return Err(MalformedFrame),
        }
        Ok(())
    }
}

impl Actor {
    fn observe_states(&self, states: &Snapshots) -> Result<()> {
        let scope = self.gates.mirror.read().scope.clone();
        let mut outside = Vec::new();
        let mut watched = Names::new();
        let mut active = Names::new();
        for (key, value) in states {
            if value.get("error").is_some() || !value["assetPositions"].is_array() {
                return Err(MalformedFrame);
            }
            let Some(dex) = key else { continue };
            let state: ClearinghouseState =
                serde::Deserialize::deserialize(value).map_err(|_| MalformedFrame)?;
            if state.withdrawable.is_some_and(|v| v > Decimal::ZERO)
                || state.cross_margin_summary.is_some_and(|s| {
                    s.account_value > Decimal::ZERO || s.total_margin_used > Decimal::ZERO
                })
            {
                watched.insert(dex.clone());
            }
            for row in state.asset_positions {
                let p = row.position;
                if p.szi.is_zero() {
                    continue;
                }
                active.insert(dex.clone());
                if !scope.allows_dex(Some(dex)) {
                    outside.push(OutOfScopeDexPosition {
                        dex: dex.clone(),
                        coin: p.coin.to_string(),
                        signed_qty: p.szi,
                        observed_at_ms: now_ms(),
                    });
                }
            }
        }
        watched.extend(active.iter().cloned());
        self.touched.write().extend(active);
        let mut health = self.gates.mirror.write();
        // Absence from a partial frame is never evidence of a flatten.
        outside.extend(
            health
                .outside
                .iter()
                .filter(|p| !states.contains_key(&Some(p.dex.clone())))
                .cloned(),
        );
        let transition = health.outside.is_empty() != outside.is_empty();
        health.watched.extend(watched);
        health.outside = outside;
        let over = health.watched.len() > MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS;
        if over {
            health.scope_error = Some("mirror_subscription_budget_exceeded".into());
        }
        drop(health);
        if transition || over {
            self.gates.revoke_account_snapshot();
        }
        if over {
            return Err(ScopeLimitExceeded);
        }
        Ok(())
    }

    async fn connect(&self) -> Result<Session> {
        let permit = self
            .limits
            .connection_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| SubscriptionQuotaExceeded)?;
        let reservations = Reservations {
            limits: self.limits.clone(),
            id: NEXT_WEBSOCKET_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            _slot: permit,
        };
        let (tx, messages) = mpsc::channel(4096);
        let overflow = Arc::new(AtomicBool::new(false));
        let full = overflow.clone();
        let gates = self.gates.clone();
        let handler: MessageHandler = Arc::new(move |msg| {
            if let Ok(Message::Text(text)) = Message::try_from(msg) {
                let frame = serde_json::from_str(&text).unwrap_or(Value::Null);
                if tx.try_send(frame).is_err() {
                    full.store(true, Ordering::Release);
                    if let Some(wait) = &gates.mirror.read().pause_consumer {
                        wait.notify_one();
                    }
                }
            }
        });
        let connect = WebSocketClient::builder()
            .config(self.config.clone())
            .message_handler(handler)
            .connection_rate_limiter(self.limits.connections.clone())
            .connection_rate_keys(Arc::from([self.limits.connection_key()]))
            .connect();
        let client = timeout(Duration::from_secs(3), connect)
            .await
            .map_err(|_| Disconnected)?
            .map_err(|e| {
                log::warn!("Account mirror connect failed: {e}");
                Disconnected
            })?;
        let keepalive = Instant::now() + KEEPALIVE;
        let mut session = Session {
            client,
            messages,
            overflow,
            reservations,
            image: Image::default(),
            keepalive,
        };
        session.subscribe(self, None).await?;
        for channel in ["userTwapHistory", "userTwapSliceFills"] {
            session
                .send_subscription(
                    self,
                    channel.to_owned(),
                    json!({"type":channel,"user":self.user}),
                )
                .await?;
        }
        Ok(session)
    }

    async fn run(&self, mut commands: mpsc::Receiver<Command>) {
        let mut session: Option<Session> = None;
        let mut generation = 0;
        loop {
            let event = match session.as_mut() {
                Some(s) => {
                    let keepalive = s.keepalive;
                    tokio::select! {
                        cmd = commands.recv() => Ok(cmd),
                        frame = s.receive(self) => {
                            match frame {
                                Ok(()) => {
                                    if let Err(reason) = s.extend(self, Names::new()).await {
                                        Err(reason)
                                    } else {
                                        continue;
                                    }
                                }
                                Err(reason) => Err(reason),
                            }
                        }
                        _ = tokio::time::sleep_until(keepalive) => {
                            match s.ping(self).await {
                                Ok(_) => {
                                    s.keepalive = Instant::now() + KEEPALIVE;
                                    continue;
                                }
                                Err(reason) => Err(reason),
                            }
                        }
                    }
                }
                None => Ok(commands.recv().await),
            };
            let mut reply = None;
            let result = async {
                let command = event?.ok_or(Disconnected)?;
                let targets = match command {
                    Command::Read(names, tx) => {
                        reply = Some(tx);
                        names
                    }
                    Command::Prepare => Names::new(),
                };
                if session.is_none() {
                    generation = self.sequence.fetch_add(1, Ordering::Relaxed) + 1;
                    {
                        let mut health = self.gates.mirror.write();
                        health.status = MirrorStatus::Bootstrapping { generation };
                        health.twap_history_seen = false;
                        health.twap_slices_seen = false;
                    }
                    session = Some(self.connect().await?);
                    log::info!("Account mirror connected generation={generation}");
                }
                let s = session.as_mut().unwrap();
                if reply.is_some() {
                    s.barrier(self, targets).await?;
                    self.gates.mirror.write().status = if s.image.synced() {
                        MirrorStatus::Ready {
                            generation,
                            synced_at_ms: now_ms(),
                        }
                    } else {
                        MirrorStatus::Bootstrapping { generation }
                    };
                    if let Some(tx) = reply.take() {
                        let _ = tx.send(Ok((s.image.orders.clone(), s.image.states.clone())));
                    }
                }
                Ok::<_, MirrorDegradeReason>(())
            }
            .await;
            if let Err(reason) = result {
                log::warn!("Account mirror degraded generation={generation} reason={reason:?}");
                self.gates.mirror.write().status = MirrorStatus::Degraded { generation, reason };
                self.gates.revoke_account_snapshot();
                if let Some(tx) = reply {
                    let _ = tx.send(Err(reason));
                }
                if let Some(old) = session.take() {
                    old.client.disconnect().await;
                }
                if commands.is_closed() {
                    break;
                }
            }
        }
    }
}

impl Session {
    fn check(&self) -> Result<()> {
        check_overflow(&self.overflow)?;
        if !self.client.is_active() {
            return Err(Disconnected);
        }
        Ok(())
    }

    async fn receive(&mut self, actor: &Actor) -> Result<()> {
        self.check()?;
        if self
            .image
            .ping_deadline
            .is_some_and(|end| Instant::now() >= end)
        {
            return Err(PingTimeout);
        }
        let frame = match self.image.ping_deadline {
            Some(end) => timeout_at(end, self.messages.recv())
                .await
                .map_err(|_| PingTimeout)?,
            None => self.messages.recv().await,
        }
        .ok_or(Disconnected)?;
        self.image.apply(frame, actor)?;
        self.check()
    }

    async fn subscribe(&mut self, actor: &Actor, dex: Option<String>) -> Result<()> {
        let (key, sub) = match dex.as_ref() {
            Some(d) => (
                format!("openOrders:{d}"),
                json!({"type":"openOrders","user":actor.user,"dex":d}),
            ),
            None => (
                "allDexsClearinghouseState".to_owned(),
                json!({"type":"allDexsClearinghouseState","user":actor.user}),
            ),
        };
        self.send_subscription(actor, key, sub).await?;
        if let Some(d) = dex {
            self.image.subscribed.insert(d);
        }
        Ok(())
    }

    async fn send_subscription(&mut self, actor: &Actor, key: String, sub: Value) -> Result<()> {
        if !matches!(
            actor.limits.reserve_key(
                self.reservations.id,
                key,
                Some(actor.user.to_ascii_lowercase())
            ),
            Ok(true)
        ) {
            return Err(SubscriptionQuotaExceeded);
        }
        let wait = actor
            .limits
            .acquire_message_with_priority(WsPriority::Background);
        tokio::pin!(wait);
        loop {
            tokio::select! {
                ()=&mut wait=>break,
                frame=self.receive(actor)=>frame?,
            }
        }
        self.client
            .send_text(
                json!({"method":"subscribe","subscription":sub}).to_string(),
                None,
            )
            .await
            .map_err(|_| Disconnected)
    }

    async fn extend(&mut self, actor: &Actor, mut names: Names) -> Result<()> {
        names.extend(actor.gates.mirror.read().watched.iter().cloned());
        if names.union(&self.image.subscribed).count() > MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS {
            return Err(ScopeLimitExceeded);
        }
        for name in names {
            if !self.image.subscribed.contains(&name) {
                self.subscribe(actor, Some(name)).await?;
            }
        }
        Ok(())
    }

    async fn ping(&mut self, actor: &Actor) -> Result<u64> {
        actor.limits.acquire_message().await;
        self.client
            .send_text(json!({"method":"ping"}).to_string(), None)
            .await
            .map_err(|_| Disconnected)?;
        self.image.pings_sent += 1;
        self.image
            .ping_deadline
            .get_or_insert_with(|| Instant::now() + PING_TIMEOUT);
        Ok(self.image.pings_sent)
    }

    async fn barrier(&mut self, actor: &Actor, targets: Names) -> Result<()> {
        self.extend(actor, targets).await?;
        let end = Instant::now() + Duration::from_secs(4);
        loop {
            while !self.image.synced() {
                match timeout_at(end, self.receive(actor)).await {
                    Ok(frame) => frame?,
                    Err(_) => break,
                }
                self.extend(actor, Names::new()).await?;
            }
            let target = self.ping(actor).await?;
            let paused = actor.gates.mirror.read().pause_consumer.clone();
            if let Some(wait) = paused {
                timeout(PING_TIMEOUT, wait.notified())
                    .await
                    .map_err(|_| PingTimeout)?;
                actor.gates.mirror.write().pause_consumer = None;
            }
            while self.image.barrier_pending(target) {
                self.receive(actor).await?;
            }
            let subscribed = self.image.subscribed.len();
            self.extend(actor, Names::new()).await?;
            if subscribed == self.image.subscribed.len() {
                break;
            }
        }
        self.check()
    }
}

fn check_overflow(flag: &AtomicBool) -> Result<()> {
    if flag.load(Ordering::Acquire) {
        Err(ChannelOverflow)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{common::enums::HyperliquidEnvironment, velo::StartupPhase};
    use futures_util::{SinkExt, StreamExt};
    use nautilus_network::websocket::TransportBackend;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::{WebSocketStream, accept_async};

    fn bound(
        url: &str,
        scope: PerpDexScope,
    ) -> (HyperliquidWebSocketClient, HyperliquidExecutionGates) {
        let client = HyperliquidWebSocketClient::new(
            Some(url.into()),
            HyperliquidEnvironment::Testnet,
            None,
            TransportBackend::default(),
            None,
        );
        let gates = HyperliquidExecutionGates::new();
        gates.opening.bind_account_connection(&gates.connection);
        gates.mark_connected();
        gates.confirm_account_snapshot(gates.connection.state().generation);
        client.bind_account_mirror(scope, gates.clone());
        (client, gates)
    }

    fn actor(scope: PerpDexScope) -> (HyperliquidWebSocketClient, Actor) {
        let url = "ws://127.0.0.1:1/ws";
        let (client, gates) = bound(url, scope);
        let actor = Actor {
            gates,
            config: WebSocketConfig::builder()
                .url(url.to_owned())
                .build()
                .unwrap(),
            user: "me".into(),
            limits: client.rate_limits.clone(),
            sequence: Arc::default(),
            touched: client.account_mirror.touched.clone(),
        };
        (client, actor)
    }

    fn directory(n: usize) -> Names {
        (0..n).map(|i| format!("d{i}")).collect()
    }

    #[test]
    fn over_800_dexes_without_explicit_scope_fails_closed_at_startup_and_runtime() {
        for startup in [true, false] {
            let (client, actor) = actor(PerpDexScope::AutoAll);
            if !startup {
                assert_eq!(client.mirror_targets(&directory(800)).unwrap().len(), 800);
            }
            assert!(
                client
                    .mirror_targets(&directory(if startup { 805 } else { 801 }))
                    .unwrap_err()
                    .to_string()
                    .contains("perp_dex_scope_required")
            );
            assert!(!actor.gates.opening.account_snapshot_current());
            if startup {
                assert!(matches!(
                    *actor.gates.startup_progress.subscribe().borrow(),
                    StartupPhase::Failed { .. }
                ));
            }
        }
    }

    #[test]
    fn explicit_scope_unknown_dex_fails_closed_at_startup() {
        let (client, actor) = actor(PerpDexScope::Explicit {
            dexes: vec!["nonexistent".into()],
        });
        assert!(
            client
                .mirror_targets(&directory(805))
                .unwrap_err()
                .to_string()
                .contains("unknown_perp_dex")
        );
        assert!(matches!(
            *actor.gates.startup_progress.subscribe().borrow(),
            StartupPhase::Failed { .. }
        ));
    }

    #[test]
    fn explicit_scope_out_of_scope_position_blocked_by_o1_safety_net() {
        let (client, actor) = actor(PerpDexScope::Explicit {
            dexes: vec!["d0".into()],
        });
        assert_eq!(
            client.mirror_targets(&directory(805)).unwrap(),
            directory(1)
        );
        let gates = &actor.gates;
        assert!(gates.opening.account_snapshot_current());
        let mut image = Image::default();
        let mut frame = json!({"channel":"allDexsClearinghouseState","data":{"user":"me","clearinghouseStates":[["",{"assetPositions":[]}],["d800",{"assetPositions":[{"type":"oneWay","position":{
            "coin":"d800:ETH","szi":"-1","entryPx":"100","positionValue":"100","marginUsed":"1","unrealizedPnl":"0","returnOnEquity":"0","leverage":{"type":"cross","value":1},"cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
        }}]}]]}});
        image.apply(frame.clone(), &actor).unwrap();
        assert!(!gates.opening.account_snapshot_current());
        assert!(
            gates
                .mirror_error()
                .unwrap()
                .contains("out_of_scope_dex_position")
        );
        assert_eq!(
            gates.out_of_scope_position().unwrap().signed_qty,
            -Decimal::ONE
        );
        let generation = gates.connection.state().generation;
        assert!(!gates.confirm_account_snapshot_if_current(generation, gates.private_revision()));
        frame["data"]["clearinghouseStates"][1][1]["assetPositions"] = json!([]);
        image.apply(frame, &actor).unwrap();
        assert!(gates.mirror_error().is_none());
        assert!(!gates.opening.account_snapshot_current());
        assert!(gates.confirm_account_snapshot_if_current(generation, gates.private_revision()));
        assert!(gates.opening.account_snapshot_current());
    }

    #[test]
    fn explicit_scope_rejects_out_of_scope_opening_and_watches_funded_dex() {
        let (client, actor) = actor(PerpDexScope::Explicit { dexes: vec![] });
        assert!(client.mirror_targets(&directory(805)).unwrap().is_empty());
        actor
            .observe_states(&Snapshots::from([(
                Some("d5".into()),
                json!({"withdrawable":"1","assetPositions":[]}),
            )]))
            .unwrap();
        assert_eq!(
            client.mirror_targets(&directory(805)).unwrap(),
            Names::from(["d5".into()])
        );
        assert!(!client.mirror_scope().allows_dex(Some("d5")));
        assert!(!client.mirror_scope().allows_dex(Some("d0")));
        assert!(actor.gates.opening.account_snapshot_current());
    }

    #[test]
    fn mirror_ping_barrier_waits_for_own_pong_past_in_flight_keepalive() {
        let (_, actor) = actor(PerpDexScope::AutoAll);
        let mut image = Image {
            pings_sent: 2,
            subscribed: directory(1),
            ..Default::default()
        };
        image.apply(json!({"channel":"pong"}), &actor).unwrap();
        assert!(image.barrier_pending(2));
        image.apply(json!({"channel":"openOrders","data":{"dex":"d0","user":"me","orders":[{"oid":42}]}}),&actor).unwrap();
        image.apply(json!({"channel":"pong"}), &actor).unwrap();
        assert!(!image.barrier_pending(2));
        assert_eq!(image.orders[&Some("d0".into())][0]["oid"], 42);
        assert_eq!(
            image.apply(json!({"channel":"pong"}), &actor),
            Err(MalformedFrame)
        );
        assert_eq!(check_overflow(&AtomicBool::new(true)), Err(ChannelOverflow));
    }

    type Peer = WebSocketStream<TcpStream>;
    async fn read(socket: &mut Peer) -> Value {
        let frame = socket.next().await.unwrap().unwrap();
        serde_json::from_str(frame.to_text().unwrap()).unwrap()
    }

    async fn respond(socket: &mut Peer, data: Value) {
        socket.send(Message::text(data.to_string())).await.unwrap();
    }

    async fn connected() -> (HyperliquidWebSocketClient, Peer) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, _) = bound(
            &format!("ws://{}/ws", listener.local_addr().unwrap()),
            PerpDexScope::AutoAll,
        );
        client.prepare_account_mirror("me").await;
        let mut peer = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        assert_eq!(
            read(&mut peer).await["subscription"]["type"],
            "allDexsClearinghouseState"
        );
        respond(&mut peer,json!({"channel":"allDexsClearinghouseState","data":{"user":"me","clearinghouseStates":[["",{"assetPositions":[]}]]}})).await;
        for channel in ["userTwapHistory", "userTwapSliceFills"] {
            assert_eq!(read(&mut peer).await["subscription"]["type"], channel);
        }
        (client, peer)
    }

    #[tokio::test]
    async fn mirror_caller_timeout_does_not_drop_healthy_connection() {
        let (client, mut socket) = connected().await;
        let names = Names::new();
        {
            let mut first = Box::pin(client.mirror_barrier_read("me", &names));
            tokio::select! {
                _=&mut first=>panic!("completed before pong"),
                msg=read(&mut socket)=>assert_eq!(msg["method"],"ping"),
            }
            // Drop exactly as timeout_at does, while the frame is in flight.
        }
        respond(&mut socket, json!({"channel":"pong"})).await;
        let (second, ()) = tokio::join!(client.mirror_barrier_read("me", &names), async {
            assert_eq!(read(&mut socket).await["method"], "ping");
            respond(&mut socket, json!({"channel":"pong"})).await;
        });
        assert!(second.is_ok());
        assert!(matches!(
            client.mirror_status(),
            MirrorStatus::Ready { generation: 1, .. }
        ));
    }

    #[tokio::test]
    async fn mirror_incremental_subscribes_newly_listed_dex_without_teardown() {
        let (client, mut socket) = connected().await;
        for count in [298, 299] {
            let targets = directory(count);
            let (result, ()) = tokio::join!(client.mirror_barrier_read("me", &targets), async {
                for _ in 0..if count == 298 { 298 } else { 1 } {
                    let request = read(&mut socket).await;
                    assert_eq!(request["method"], "subscribe");
                    let dex = &request["subscription"]["dex"];
                    if count == 299 {
                        assert_eq!(dex, "d298");
                    }
                    let orders = if count == 299 {
                        json!([{"oid":42}])
                    } else {
                        json!([])
                    };
                    respond(&mut socket,json!({"channel":"openOrders","data":{"user":"me","dex":dex,"orders":orders}})).await;
                }
                assert_eq!(read(&mut socket).await["method"], "ping");
                respond(&mut socket, json!({"channel":"pong"})).await;
            });
            let (orders, _) = result.unwrap();
            assert_eq!(orders.len(), count);
            if count == 299 {
                assert_eq!(orders[&Some("d298".into())][0]["oid"], 42);
            }
        }
        assert!(matches!(
            client.mirror_status(),
            MirrorStatus::Ready { generation: 1, .. }
        ));
    }
}
