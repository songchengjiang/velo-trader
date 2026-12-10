// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::sync::watch;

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
    #[error("The Hyperliquid WebSocket action queue is full. The action was not sent.")]
    PostQueueFull,
    #[error(
        "The Hyperliquid WebSocket action deadline expired before dispatch. The action was not sent."
    )]
    PostQueueTimeout,
}

impl OrderDenial {
    pub const fn code(self) -> &'static str {
        match self {
            Self::Disconnected => "execution_disconnected",
            Self::Recovering => "execution_recovering",
            Self::MarketDisconnected => "strategy_market_disconnected",
            Self::RiskPaused => "risk_paused",
            Self::PostQueueFull => "execution_queue_full",
            Self::PostQueueTimeout => "execution_queue_timeout",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct OrderGateState {
    pub generation: u64,
    pub ready: bool,
}

/// A synchronous readiness edge, with leases that expire permanently when it closes.
#[derive(Clone, Debug)]
pub struct OrderGate {
    state: watch::Sender<OrderGateState>,
    denial: OrderDenial,
}

impl OrderGate {
    pub fn new(denial: OrderDenial) -> Self {
        Self {
            state: watch::Sender::new(OrderGateState {
                generation: 0,
                ready: false,
            }),
            denial,
        }
    }

    pub fn state(&self) -> OrderGateState {
        *self.state.borrow()
    }

    pub fn subscribe(&self) -> watch::Receiver<OrderGateState> {
        self.state.subscribe()
    }

    pub fn close(&self) {
        self.state.send_modify(|state| {
            state.generation += 1;
            state.ready = false;
        });
    }

    pub fn open(&self, generation: u64) {
        self.state.send_if_modified(|state| {
            if generation != state.generation || state.ready {
                return false;
            }
            state.ready = true;
            true
        });
    }
}

#[derive(Clone, Debug)]
pub struct OrderGuard(Vec<(OrderGate, u64)>);

impl OrderGuard {
    pub(super) fn extend(&mut self, other: &Self) {
        self.0.extend(other.0.iter().cloned());
    }

    pub fn acquire(gates: impl IntoIterator<Item = OrderGate>) -> Result<Self, OrderDenial> {
        let guard = Self(
            gates
                .into_iter()
                .map(|gate| {
                    let generation = gate.state().generation;
                    (gate, generation)
                })
                .collect(),
        );
        guard.check()?;
        Ok(guard)
    }

    pub fn check(&self) -> Result<(), OrderDenial> {
        for (gate, generation) in &self.0 {
            let state = gate.state();
            if !state.ready || state.generation != *generation {
                return Err(gate.denial);
            }
        }
        Ok(())
    }

    pub async fn invalidated(&self) -> OrderDenial {
        let mut pending = self
            .0
            .iter()
            .map(|(gate, generation)| async move {
                let mut state = gate.subscribe();
                let _ = state
                    .wait_for(|state| !state.ready || state.generation != *generation)
                    .await;
                gate.denial
            })
            .collect::<FuturesUnordered<_>>();
        match pending.next().await {
            Some(denial) => denial,
            None => std::future::pending().await,
        }
    }
}

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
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
