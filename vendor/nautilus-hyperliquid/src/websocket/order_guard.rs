// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

use std::{collections::HashMap, time::Duration};

use arc_swap::ArcSwap;
use futures_util::{StreamExt, stream::FuturesUnordered};
use nautilus_core::{Params, UnixNanos};
use parking_lot::RwLock;
use tokio::sync::watch;

// Private command metadata, never part of the exchange payload.
const MARKET_GENERATION: &str = "velo.market_generation";
const OPENING_GENERATION: &str = "velo.opening_generation";
const QUOTE_DEADLINE_NS: &str = "velo.quote_deadline_ns";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OrderDenial {
    #[error("Hyperliquid execution disconnected. The order was not sent.")]
    Disconnected,
    #[error("Hyperliquid execution reconciliation is required. The order was not sent.")]
    Recovering,
    #[error("The strategy market stream is unavailable. The order was not sent.")]
    MarketDisconnected,
    #[error("Opening orders are paused for this account. The order was not sent.")]
    RiskPaused,
    #[error("Hyperliquid address quota is low. The action was not sent.")]
    AddressQuota,
    #[error("The Hyperliquid WebSocket action queue is full. The action was not sent.")]
    PostQueueFull,
    #[error(
        "The Hyperliquid WebSocket action deadline expired before dispatch. The action was not sent."
    )]
    PostQueueTimeout,
    #[error(
        "Orderbook quote became stale before dispatch (reason=stale_quote). The order was not sent."
    )]
    QuoteStale,
    #[error(
        "Orderbook failed validation before dispatch (reason=book_invalidated). The order was not sent."
    )]
    BookInvalidated,
    #[error("Strategy dispatch authorization expired. The order was not sent.")]
    StrategyInvalidated,
}

impl OrderDenial {
    pub const fn code(self) -> &'static str {
        match self {
            Self::StrategyInvalidated => "strategy_invalidated",
            Self::Disconnected => "execution_disconnected",
            Self::Recovering => "execution_recovering",
            Self::MarketDisconnected => "strategy_market_disconnected",
            Self::RiskPaused => "risk_paused",
            Self::AddressQuota => "address_quota",
            Self::PostQueueFull => "execution_queue_full",
            Self::PostQueueTimeout => "execution_queue_timeout",
            Self::QuoteStale | Self::BookInvalidated => "risk_price_guard",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct OrderGateState {
    /// Local receive-time floor for messages already queued upstream when this gate opened.
    pub opened_ns: u64,
    pub generation: u64,
    pub ready: bool,
}

#[derive(Debug)]
struct AccountSnapshotGate {
    connection: OrderGate,
    // Publish both full-width counters with one CAS. MAX is never a live
    // generation. A revoked revision must not be reused on the same socket.
    confirmed: ArcSwap<(u64, u64)>,
}

/// A synchronous readiness edge, with leases that expire permanently when it closes.
#[derive(Clone, Debug)]
pub struct OrderGate {
    state: watch::Sender<OrderGateState>,
    // Updated inside the watch writer, so open/close retain their notification
    // ordering but account checks never borrow the watch. MAX means closed.
    ready_generation: Arc<AtomicU64>,
    denial: OrderDenial,
    // Shared by every clone, including guards acquired by the WS writer. Only
    // the opening gate is bound; cancellation and reduction remain available.
    snapshot: Arc<std::sync::OnceLock<AccountSnapshotGate>>,
    // MAX denotes explicitly disabled, zero means awaiting the first acknowledgement.
    dms_until: Arc<std::sync::atomic::AtomicU64>,
    // Only the account opening gate uses this table. Reuse its children
    // across pauses so already queued work can never regain authorization.
    strategies: Arc<RwLock<HashMap<String, OrderGate>>>,
}

impl OrderGate {
    /// Pin both the account's opening generation and the connection on which
    /// this quote arrived. Carry the caller's absolute expiry through both
    /// queues. Neither a resume nor a reconnect renews a command.
    ///
    /// # Errors
    ///
    /// Returns a denial for a closed feed or a quote from a previous connection.
    pub fn bind_opening_quote(
        &self,
        opening: &Self,
        params: &mut Option<Params>,
        received: UnixNanos,
        deadline: Option<UnixNanos>,
    ) -> Result<(), OrderDenial> {
        let market = self.state();
        if !market.ready || received.as_u64() < market.opened_ns {
            return Err(OrderDenial::MarketDisconnected);
        }
        let deadline_ns = deadline.map_or(u64::MAX, |at| at.as_u64());
        let mut entries = params
            .as_ref()
            .map(Params::to_shared_map)
            .unwrap_or_default();
        entries.insert(MARKET_GENERATION.into(), Arc::new(market.generation.into()));
        entries.insert(
            OPENING_GENERATION.into(),
            Arc::new(opening.state.borrow().generation.into()),
        );
        entries.insert(QUOTE_DEADLINE_NS.into(), Arc::new(deadline_ns.into()));
        *params = Some(Params::from_shared(entries));
        Ok(())
    }

    pub fn new(denial: OrderDenial) -> Self {
        Self {
            state: watch::Sender::new(OrderGateState {
                opened_ns: 0,
                generation: 0,
                ready: false,
            }),
            ready_generation: Arc::new(AtomicU64::new(u64::MAX)),
            denial,
            snapshot: Arc::default(),
            dms_until: Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX)),
            strategies: Arc::default(),
        }
    }

    fn strategy_gate(&self, sid: &str) -> Self {
        if let Some(gate) = self.strategies.read().get(sid) {
            return gate.clone();
        }
        self.strategies
            .write()
            .entry(sid.to_owned())
            .or_insert_with(|| {
                let gate = Self::new(OrderDenial::StrategyInvalidated);
                gate.open(0);
                gate
            })
            .clone()
    }

    /// Called under the risk lock, including when restoring a strategy circuit.
    pub fn set_strategy_paused(&self, sid: &str, paused: bool) {
        let child = self.strategy_gate(sid);
        let state = child.state();
        if paused && state.ready {
            child.close();
        } else if !paused && !state.ready {
            child.open(state.generation);
        }
    }

    /// Require a successful account read on this exact connection before opening.
    pub fn bind_account_connection(&self, connection: &Self) {
        self.snapshot
            .set(AccountSnapshotGate {
                connection: connection.clone(),
                confirmed: ArcSwap::from_pointee((u64::MAX, 0)),
            })
            .expect("account connection already bound");
    }

    pub(crate) fn requires_account_snapshot(&self) -> bool {
        self.snapshot.get().is_some()
    }

    pub fn confirm_account_snapshot(&self, generation: u64) {
        if generation == u64::MAX {
            if let Some(snapshot) = self.snapshot.get() {
                // Even a repeated revocation fences a confirmation in flight.
                snapshot
                    .confirmed
                    .rcu(|old| (u64::MAX, old.1.saturating_add(1)));
            }
        } else {
            self.confirm_snapshot_if(generation, || true);
        }
    }

    pub(crate) fn confirm_snapshot_if(
        &self,
        generation: u64,
        current: impl FnOnce() -> bool,
    ) -> bool {
        let Some(snapshot) = self.snapshot.get() else {
            return current();
        };
        // Pin the old pair *before* checking the private revision. A revoke
        // invalidates either that check or the CAS. Never retry a stale read.
        let old = snapshot.confirmed.load();
        if generation == u64::MAX
            || snapshot.connection.ready_generation.load(Ordering::Acquire) != generation
            || !current()
        {
            return false;
        }
        if old.0 == generation {
            return self.account_snapshot_epoch() == Some(**old);
        }
        // Reserve MAX for permanent revocation instead of recycling a lease.
        let revision = old.1.saturating_add(1);
        if revision == u64::MAX {
            return false;
        }
        let previous = snapshot
            .confirmed
            .compare_and_swap(&old, Arc::new((generation, revision)));
        Arc::ptr_eq(&old, &previous)
            && self.account_snapshot_epoch() == Some((generation, revision))
    }

    pub fn account_snapshot_current(&self) -> bool {
        self.snapshot.get().is_none() || self.account_snapshot_epoch().is_some()
    }

    /// Lease of the confirmed snapshot, including same-connection revocations.
    pub fn account_snapshot_epoch(&self) -> Option<(u64, u64)> {
        let snapshot = self.snapshot.get()?;
        let ready = &snapshot.connection.ready_generation;
        let generation = ready.load(Ordering::Acquire);
        if generation == u64::MAX {
            return None;
        }
        // An open generation never recurs. Matching reads bracket the
        // atomic pair load on exactly one live connection.
        let confirmed = **snapshot.confirmed.load();
        (confirmed.0 == generation && ready.load(Ordering::Acquire) == generation)
            .then_some(confirmed)
    }

    /// None vetoes the unlink. Once attempted, preserve its exact result:
    /// successful deletion is durable even if the account changed during I/O.
    pub fn with_current_account_snapshot<T>(
        &self,
        expected: (u64, u64),
        commit: impl FnOnce() -> T,
    ) -> Option<T> {
        if self.account_snapshot_epoch() != Some(expected) {
            return None;
        }
        let result = commit();
        if self.account_snapshot_epoch() != Some(expected) {
            // The mismatch is permanent. PreparedResume::finish_if_ready
            // checks this same lease and keeps the session paused after a
            // successful unlink. Returning None here would undo that commit
            // or hide a real filesystem error.
            log::warn!("Account snapshot {expected:?} expired during marker retirement");
        }
        Some(result)
    }

    pub(crate) fn set_dms_deadline(&self, deadline: u64) {
        self.dms_until.store(deadline, Ordering::Release);
    }

    pub(crate) fn dms_deadline(&self) -> Option<u64> {
        let deadline = self.dms_until.load(Ordering::Acquire);
        (deadline != u64::MAX).then_some(deadline)
    }

    /// Whether new exposure is protected or scheduled cancellation is disabled.
    pub fn dms_ready(&self) -> bool {
        let until = self.dms_until.load(Ordering::Acquire);
        until == u64::MAX || until > nautilus_core::time::get_atomic_clock_realtime().get_time_ms()
    }

    pub fn state(&self) -> OrderGateState {
        self.state_with_snapshot().0
    }

    fn state_with_snapshot(&self) -> (OrderGateState, Option<(u64, u64)>) {
        let mut state = *self.state.borrow();
        let snapshot = self.account_snapshot_epoch();
        state.ready &=
            (!self.requires_account_snapshot() || snapshot.is_some()) && self.dms_ready();
        (state, snapshot)
    }

    pub fn subscribe(&self) -> watch::Receiver<OrderGateState> {
        self.state.subscribe()
    }

    pub fn same_gate(&self, other: &Self) -> bool {
        self.state.same_channel(&other.state)
    }

    pub fn close(&self) {
        self.state.send_modify(|state| {
            self.ready_generation.store(u64::MAX, Ordering::Release);
            state.generation = state.generation.saturating_add(1);
            state.ready = false;
        });
    }

    pub fn open(&self, generation: u64) {
        self.state.send_if_modified(|state| {
            if generation == u64::MAX || generation != state.generation || state.ready {
                return false;
            }
            state.opened_ns = nautilus_core::time::get_atomic_clock_realtime()
                .get_time_ns()
                .as_u64();
            state.ready = true;
            self.ready_generation.store(generation, Ordering::Release);
            true
        });
    }
}

#[derive(Clone, Debug)]
struct GateLease {
    gate: OrderGate,
    generation: u64,
    // Only opening leases pin a confirmation. A same-socket revoke and
    // reconfirm must not revive an order already queued for dispatch.
    snapshot: Option<(u64, u64)>,
}

#[derive(Clone, Debug)]
pub struct OrderGuard {
    gates: Vec<GateLease>,
    pre_send_deadline: Option<(tokio::time::Instant, OrderDenial)>,
}

impl OrderGuard {
    /// The market gate is already held by this guard. Match it to the
    /// original admission, then charge queue time against the quote budget.
    pub(crate) fn bind_admission(
        self,
        market: &OrderGate,
        opening: &OrderGate,
        params: Option<&Params>,
    ) -> Result<Self, OrderDenial> {
        let params = params.ok_or(OrderDenial::BookInvalidated)?;
        if params.get_u64(MARKET_GENERATION) != Some(market.state().generation) {
            return Err(OrderDenial::MarketDisconnected);
        }
        if params.get_u64(OPENING_GENERATION) != Some(opening.state.borrow().generation) {
            return Err(OrderDenial::RiskPaused);
        }
        let deadline_ns = params
            .get_u64(QUOTE_DEADLINE_NS)
            .ok_or(OrderDenial::BookInvalidated)?;
        if deadline_ns == u64::MAX {
            return Ok(self);
        }
        let start = tokio::time::Instant::now();
        let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        let remaining = deadline_ns.saturating_sub(now.as_u64());
        let deadline = start
            .checked_add(Duration::from_nanos(remaining))
            .ok_or(OrderDenial::QuoteStale)?;
        self.with_pre_send_deadline(deadline, OrderDenial::QuoteStale)
    }

    pub(crate) fn bind_strategy(
        &mut self,
        opening: &OrderGate,
        sid: &str,
        created_ns: u64,
    ) -> Result<(), OrderDenial> {
        // Also cover commands without market metadata (e.g. internal resizes).
        let account = *opening.state.borrow();
        if !account.ready || (account.generation != 0 && created_ns < account.opened_ns) {
            return Err(OrderDenial::RiskPaused);
        }
        let gate = opening.strategy_gate(sid);
        let state = gate.state();
        // A command may already be in Nautilus's queue at pause/resume,
        // before the adapter has had a chance to acquire a writer lease.
        if !state.ready || (state.generation != 0 && created_ns < state.opened_ns) {
            return Err(OrderDenial::StrategyInvalidated);
        }
        self.push_gate(gate, state.generation, None);
        Ok(())
    }

    fn push_gate(&mut self, gate: OrderGate, generation: u64, snapshot: Option<(u64, u64)>) {
        if self.gates.iter().any(|lease| {
            lease.gate.same_gate(&gate)
                && lease.generation == generation
                && lease.snapshot == snapshot
        }) {
            return;
        }
        self.gates.push(GateLease {
            gate,
            generation,
            snapshot,
        });
    }

    pub(crate) fn extend(&mut self, other: &Self) {
        for lease in &other.gates {
            self.push_gate(lease.gate.clone(), lease.generation, lease.snapshot);
        }
        if let Some((other_deadline, other_denial)) = other.pre_send_deadline {
            self.pre_send_deadline = match self.pre_send_deadline {
                Some((cur_deadline, cur_denial)) if cur_deadline <= other_deadline => {
                    Some((cur_deadline, cur_denial))
                }
                _ => Some((other_deadline, other_denial)),
            };
        }
    }

    pub fn acquire(gates: impl IntoIterator<Item = OrderGate>) -> Result<Self, OrderDenial> {
        let mut guard = Self {
            gates: Vec::new(),
            pre_send_deadline: None,
        };
        for gate in gates {
            // Keep the original connection lease even if an opening
            // lease is acquired alone or the watcher coalesces edges.
            let connection = gate.snapshot.get().map(|snapshot| {
                let connection = &snapshot.connection;
                (connection.clone(), connection.state().generation)
            });
            let (state, epoch) = gate.state_with_snapshot();
            guard.push_gate(gate, state.generation, epoch);
            if let Some((conn, conn_gen)) = connection {
                guard.push_gate(conn, conn_gen, None);
            }
        }
        guard.check()?;
        Ok(guard)
    }

    /// Attaches an absolute pre-send deadline (e.g. quote freshness expiry) enforced at every
    /// pre-dispatch wait point up to the final check before writing to the WebSocket.
    pub fn with_pre_send_deadline(
        mut self,
        deadline: tokio::time::Instant,
        denial: OrderDenial,
    ) -> Result<Self, OrderDenial> {
        self.pre_send_deadline = match self.pre_send_deadline {
            Some((cur_deadline, cur_denial)) if cur_deadline <= deadline => {
                Some((cur_deadline, cur_denial))
            }
            _ => Some((deadline, denial)),
        };
        self.check()?;
        Ok(self)
    }

    pub fn check(&self) -> Result<(), OrderDenial> {
        for lease in &self.gates {
            let (state, snapshot) = lease.gate.state_with_snapshot();
            if !state.ready || state.generation != lease.generation || snapshot != lease.snapshot {
                return Err(lease.gate.denial);
            }
        }
        if let Some((deadline, denial)) = self.pre_send_deadline
            && tokio::time::Instant::now() >= deadline
        {
            return Err(denial);
        }
        Ok(())
    }

    pub async fn invalidated(&self) -> OrderDenial {
        let mut pending = self
            .gates
            .iter()
            .map(|lease| async move {
                let mut state = lease.gate.subscribe();
                let _ = state
                    .wait_for(|state| !state.ready || state.generation != lease.generation)
                    .await;
                lease.gate.denial
            })
            .collect::<FuturesUnordered<_>>();
        let gate_wait = async {
            match pending.next().await {
                Some(denial) => denial,
                None => std::future::pending().await,
            }
        };
        match self.pre_send_deadline {
            Some((deadline, denial)) => {
                tokio::select! {
                    biased;
                    gate_denial = gate_wait => gate_denial,
                    () = tokio::time::sleep_until(deadline) => denial,
                }
            }
            None => gate_wait.await,
        }
    }
}

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::sync::oneshot;

#[derive(Debug)]
pub(super) struct GuardedPost {
    pub guard: OrderGuard,
    pub epoch: u64,
    claim: Arc<AtomicBool>,
    denied: oneshot::Sender<OrderDenial>,
}

impl GuardedPost {
    pub(super) fn new(
        guard: OrderGuard,
        epoch: u64,
    ) -> (Self, Arc<AtomicBool>, oneshot::Receiver<OrderDenial>) {
        let (denied, receiver) = oneshot::channel();
        let claim = Arc::new(AtomicBool::new(false));
        (
            Self {
                guard,
                epoch,
                claim: claim.clone(),
                denied,
            },
            claim,
            receiver,
        )
    }

    pub(super) fn claim_write(&self) -> bool {
        !self.claim.swap(true, Ordering::AcqRel)
    }

    pub(super) fn deny(self, denial: OrderDenial) {
        let _ = self.denied.send(denial);
    }
}

#[test]
fn snapshot_revoke_wins_over_a_delayed_confirmation_cas() {
    let connection = OrderGate::new(OrderDenial::Disconnected);
    let opening = OrderGate::new(OrderDenial::RiskPaused);
    opening.bind_account_connection(&connection);
    connection.open(0);
    assert!(!opening.confirm_snapshot_if(0, || {
        opening.confirm_account_snapshot(u64::MAX);
        true
    }));
    assert!(!opening.account_snapshot_current());
    // A newer valid confirmation cannot stand in for this private read,
    // whether we started from a revoked or a confirmed snapshot.
    for _ in 0..2 {
        assert!(!opening.confirm_snapshot_if(0, || {
            opening.confirm_account_snapshot(u64::MAX);
            opening.confirm_account_snapshot(0);
            true
        }));
        assert!(opening.account_snapshot_current());
    }
}

#[test]
fn snapshot_mismatch_vetoes_only_unattempted_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("pending");
    std::fs::write(&marker, b"paused").unwrap();
    let connection = OrderGate::new(OrderDenial::Disconnected);
    let opening = OrderGate::new(OrderDenial::RiskPaused);
    opening.bind_account_connection(&connection);
    connection.open(0);
    opening.confirm_account_snapshot(0);
    let old = opening.account_snapshot_epoch().unwrap();
    opening.confirm_account_snapshot(u64::MAX);
    opening.confirm_account_snapshot(0);
    let veto = opening.with_current_account_snapshot(old, || std::fs::remove_file(&marker));
    assert!(veto.is_none() && marker.is_file());

    let fresh = opening.account_snapshot_epoch().unwrap();
    let result = opening.with_current_account_snapshot(fresh, || {
        opening.confirm_account_snapshot(u64::MAX);
        std::fs::remove_file(dir.path())
    });
    assert!(result.unwrap().is_err());
    assert!(!opening.account_snapshot_current() && marker.is_file());
}

#[test]
fn snapshot_counters_fail_closed_at_exhaustion() {
    let connection = OrderGate::new(OrderDenial::Disconnected);
    let opening = OrderGate::new(OrderDenial::RiskPaused);
    opening.bind_account_connection(&connection);
    opening.confirm_account_snapshot(0);
    connection.open(0);
    assert!(!opening.account_snapshot_current());
    let snapshot = opening.snapshot.get().unwrap();
    snapshot.confirmed.store(Arc::new((0, u64::MAX - 1)));
    assert!(opening.account_snapshot_current());
    opening.confirm_account_snapshot(u64::MAX);
    opening.confirm_account_snapshot(0);
    assert!(!opening.account_snapshot_current());
    connection
        .state
        .send_modify(|state| state.generation = u64::MAX - 1);
    for _ in 0..2 {
        connection.close();
        connection.open(u64::MAX);
        assert_eq!(connection.state().generation, u64::MAX);
        assert!(!connection.state().ready && !opening.account_snapshot_current());
    }
}

#[test]
fn snapshot_readers_never_mix_confirmations_across_reconnects() {
    let connection = OrderGate::new(OrderDenial::Disconnected);
    let opening = OrderGate::new(OrderDenial::RiskPaused);
    opening.bind_account_connection(&connection);
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            start.wait();
            for generation in 0..1_000 {
                connection.open(generation);
                opening.confirm_account_snapshot(generation);
                opening.confirm_account_snapshot(u64::MAX);
                opening.confirm_account_snapshot(generation);
                connection.close();
            }
        });
        start.wait();
        while !writer.is_finished() {
            if let Some((generation, revision)) = opening.account_snapshot_epoch() {
                assert!(revision == 3 * generation + 1 || revision == 3 * generation + 3);
            }
        }
        writer.join().unwrap();
    });
    assert!(opening.account_snapshot_epoch().is_none());
}

#[test]
fn account_resume_cannot_reauthorize_a_queued_opening_or_batch() {
    use nautilus_model::identifiers::StrategyId;

    let market = OrderGate::new(OrderDenial::MarketDisconnected);
    market.open(0);
    let gates = crate::velo::HyperliquidExecutionGates::new().with_market_gate(market.clone());
    gates.mark_connected();
    gates.mark_recovery_ready();
    let sid = StrategyId::from("RUN-1");
    let now = || nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
    let quote = now();
    let admit = || {
        let mut params = None;
        market
            .bind_opening_quote(&gates.opening, &mut params, quote, None)
            .unwrap();
        params
    };
    let old = admit();
    let leased = gates
        .acquire_command_guard([(sid, now(), old.as_ref())])
        .unwrap();
    gates.set_opening_paused(true);
    assert!(gates.acquire_command_guard([]).is_ok());
    assert!(gates.acquire_cancel_guard().is_ok());
    gates.set_opening_paused(false);
    assert_eq!(leased.check(), Err(OrderDenial::RiskPaused));
    assert!(matches!(
        gates.acquire_strategy_order_guard([(sid, quote)]),
        Err(OrderDenial::RiskPaused)
    ));
    // Even a freshly constructed Nautilus command must retain the original
    // admission. A new decision can still use the same valid market quote.
    let fresh = admit();
    let stale_leg = (sid, now(), old.as_ref());
    let current_leg = (sid, now(), fresh.as_ref());
    assert!(matches!(
        gates.acquire_command_guard([stale_leg]),
        Err(OrderDenial::RiskPaused)
    ));
    assert!(matches!(
        gates.acquire_command_guard([current_leg, stale_leg]),
        Err(OrderDenial::RiskPaused)
    ));
    assert!(gates.acquire_command_guard([current_leg]).is_ok());
}

#[test]
fn opening_requires_the_admitted_market_generation_even_after_reconnect() {
    use nautilus_model::identifiers::StrategyId;

    let market = OrderGate::new(OrderDenial::MarketDisconnected);
    market.open(0);
    let gates = crate::velo::HyperliquidExecutionGates::new().with_market_gate(market.clone());
    gates.mark_connected();
    gates.mark_recovery_ready();
    let sid = StrategyId::from("RUN-1");
    let at = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
    let mut params = None;
    market
        .bind_opening_quote(&gates.opening, &mut params, at, None)
        .unwrap();
    let acquire = || gates.acquire_command_guard([(sid, at, params.as_ref())]);
    let queued = acquire().unwrap();
    assert!(matches!(
        gates.acquire_command_guard([(sid, at, None)]),
        Err(OrderDenial::BookInvalidated)
    ));
    market.close();
    assert!(gates.acquire_command_guard([]).is_ok());
    assert!(gates.acquire_cancel_guard().is_ok());
    market.open(market.state().generation);
    assert_eq!(queued.check(), Err(OrderDenial::MarketDisconnected));
    assert!(matches!(acquire(), Err(OrderDenial::MarketDisconnected)));
}

#[tokio::test(start_paused = true)]
async fn mixed_openings_expire_on_the_earliest_original_quote_deadline() {
    use nautilus_model::identifiers::StrategyId;

    let market = OrderGate::new(OrderDenial::MarketDisconnected);
    market.open(0);
    let gates = crate::velo::HyperliquidExecutionGates::new().with_market_gate(market.clone());
    gates.mark_connected();
    gates.mark_recovery_ready();
    let sid = StrategyId::from("RUN-1");
    let at = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
    let bind = |deadline: UnixNanos| {
        let mut params = None;
        market
            .bind_opening_quote(&gates.opening, &mut params, at, Some(deadline))
            .unwrap();
        params
    };
    let early = bind(UnixNanos::from(at.as_u64() + 4_000_000_000));
    let later = bind(UnixNanos::from(at.as_u64() + 9_000_000_000));
    let batch = gates
        .acquire_command_guard([(sid, at, early.as_ref()), (sid, at, later.as_ref())])
        .unwrap();
    let fresh = gates
        .acquire_command_guard([(sid, at, later.as_ref())])
        .unwrap();
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(batch.check(), Err(OrderDenial::QuoteStale));
    assert!(fresh.check().is_ok());
    let stale = bind(UnixNanos::from(at.as_u64() - 1_000_000_000));
    assert!(matches!(
        gates.acquire_command_guard([(sid, at, stale.as_ref())]),
        Err(OrderDenial::QuoteStale)
    ));
}

#[test]
fn dms_must_be_reconfirmed_after_reconciliation() {
    let gates = crate::velo::HyperliquidExecutionGates::new();
    gates.mark_connected();
    gates.mark_recovery_ready();
    assert_eq!(gates.execution_health()["dms"]["configured"], false);
    gates.opening.set_dms_deadline(u64::MAX - 1);
    gates.dms_armed.store(true, Ordering::Release);
    assert!(gates.is_dms_armed());
    gates.mark_disconnected();
    assert!(!gates.is_dms_armed());
    gates.mark_connected();
    gates.mark_recovery_ready();
    assert_eq!(gates.execution_health()["dms"]["configured"], true);
    assert_eq!(gates.execution_health()["dms"]["armed"], false);
    assert!(gates.acquire_order_guard(true).is_err());
    assert!(gates.acquire_order_guard(false).is_ok());
    assert!(gates.acquire_cancel_guard().is_ok());
    gates.opening.set_dms_deadline(u64::MAX - 1);
    assert!(gates.is_dms_armed());
    assert!(gates.acquire_order_guard(true).is_ok());
}

#[test]
fn dms_expiry_invalidates_queued_openings_only() {
    let gates = crate::velo::HyperliquidExecutionGates::new();
    gates.mark_connected();
    gates.mark_recovery_ready();
    let queued = gates.acquire_order_guard(true).unwrap();
    for deadline in [0, 1] {
        gates.opening.set_dms_deadline(deadline);
        assert!(queued.check().is_err());
        assert!(gates.acquire_order_guard(true).is_err());
        assert!(gates.acquire_order_guard(false).is_ok());
        assert!(gates.acquire_cancel_guard().is_ok());
    }
    gates.opening.set_dms_deadline(u64::MAX - 1);
    assert!(gates.acquire_order_guard(true).is_ok());
}
