//! Velo risk admission gate enforcing `max_order_notional`, `max_market_exposure`, and `halt`/`resume`.
//!
//! Production Invariant #5:
//! - `halt` persists `paused = true`, closes every venue `opening_gate`, and switches
//!   `RiskEngine::set_trading_state(TradingState::Reducing)` (blocks opening orders while
//!   allowing `reduce_only` orders and cancellations).
//! - `resume` persists `paused = false`, opens `opening_gate`, and restores
//!   `RiskEngine::set_trading_state(TradingState::Active)`.
//! - `max_order_notional` is checked upfront and pushed to Nautilus `RiskEngine` as backstop.
//! - `max_market_exposure` checks `observed (Cache positions + open orders) + reserved (in-flight +
//!   backtest NextFrameCommandBuffer) + proposed <= limit`.

use std::{
    cell::RefCell,
    collections::HashMap,
    rc::Rc,
    sync::{Arc, Mutex},
};

use nautilus_common::cache::Cache;
use nautilus_model::{
    enums::TradingState,
    identifiers::{ClientOrderId, InstrumentId},
    orders::Order,
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use velo_command::protocol::{CommandError, RiskStatus};
use velo_venues::OrderGate;

use crate::intent_db::{AccountRiskSettings, VeloIntentDatabase};

/// Proposed order checked against Velo risk limits prior to submission.
#[derive(Clone, Debug)]
pub struct ProposedRiskOrder {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub reduce_only: bool,
    pub notional: Option<Decimal>,
}

/// Shared risk gate usable across `LiveNodeHost`, `BacktestHost`, and `paper`.
#[derive(Clone, Debug)]
pub struct RiskAdmissionGate {
    db: Option<VeloIntentDatabase>,
    state: Arc<Mutex<RiskGateState>>,
    opening_gates: Arc<Mutex<Vec<OrderGate>>>,
}

#[derive(Debug, Default)]
struct RiskGateState {
    settings: AccountRiskSettings,
    /// In-flight or backtest-buffered opening reservations keyed by `(InstrumentId, ClientOrderId)`.
    reservations: HashMap<ClientOrderId, (InstrumentId, Decimal)>,
}

impl RiskAdmissionGate {
    /// Creates a DB-backed risk gate (for `mainnet` / `testnet`), loading persisted settings.
    ///
    /// # Errors
    ///
    /// Returns an error if loading persisted settings fails.
    pub fn with_database(db: VeloIntentDatabase) -> anyhow::Result<Self> {
        let settings = db.load_risk_settings()?;
        Ok(Self {
            db: Some(db),
            state: Arc::new(Mutex::new(RiskGateState {
                settings,
                reservations: HashMap::new(),
            })),
            opening_gates: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// Creates an in-memory risk gate (for `paper`, `backtest`, and `replay`).
    #[must_use]
    pub fn in_memory(
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> Self {
        Self {
            db: None,
            state: Arc::new(Mutex::new(RiskGateState {
                settings: AccountRiskSettings {
                    paused: false,
                    max_order_notional,
                    max_market_exposure,
                },
                reservations: HashMap::new(),
            })),
            opening_gates: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Registers a venue `opening_gate` that will mirror `halt` / `resume`.
    pub fn register_opening_gate(&self, gate: OrderGate) {
        let paused = self.status().paused;
        if paused {
            gate.close();
        } else {
            gate.open(gate.state().generation);
        }
        self.opening_gates
            .lock()
            .expect("opening gates poisoned")
            .push(gate);
    }

    /// Synchronizes current persisted `paused` and `max_order_notional` into Nautilus `RiskEngine`.
    pub fn sync_to_risk_engine(
        &self,
        risk_engine: &Rc<RefCell<RiskEngine>>,
        instruments: &[InstrumentId],
    ) {
        let settings = self.settings();
        let mut engine = risk_engine.borrow_mut();
        let target_state = if settings.paused {
            TradingState::Reducing
        } else {
            TradingState::Active
        };
        engine.set_trading_state(target_state);
        if let Some(limit) = settings.max_order_notional {
            for &instrument_id in instruments {
                engine.set_max_notional_per_order(instrument_id, limit);
            }
        }
    }

    /// Returns the current risk settings snapshot.
    #[must_use]
    pub fn settings(&self) -> AccountRiskSettings {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .settings
            .clone()
    }

    /// Returns the IPC [`RiskStatus`] view.
    #[must_use]
    pub fn status(&self) -> RiskStatus {
        let s = self.settings();
        RiskStatus {
            paused: s.paused,
            max_order_notional: s.max_order_notional,
            max_market_exposure: s.max_market_exposure,
        }
    }

    /// Halts or resumes opening orders (`halt` / `resume`), persisting when DB-backed,
    /// flipping all venue `opening_gate`s, and updating `RiskEngine::set_trading_state`.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] if persisting `paused` to SQLite fails.
    pub fn set_paused(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        // Close gates BEFORE persisting so concurrent openings are blocked immediately.
        if paused {
            for gate in self
                .opening_gates
                .lock()
                .expect("opening gates poisoned")
                .iter()
            {
                gate.close();
            }
        }

        if let Some(db) = &self.db {
            db.set_risk_paused(paused)
                .map_err(|e| CommandError::new("risk_unavailable", e.to_string()))?;
        }

        {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.settings.paused = paused;
        }

        if let Some(engine) = risk_engine {
            engine.borrow_mut().set_trading_state(if paused {
                TradingState::Reducing
            } else {
                TradingState::Active
            });
        }

        if !paused {
            for gate in self
                .opening_gates
                .lock()
                .expect("opening gates poisoned")
                .iter()
            {
                gate.open(gate.state().generation);
            }
        }

        Ok(self.status())
    }

    /// Records an in-flight or backtest-buffered opening order reservation.
    pub fn reserve(&self, client_order_id: ClientOrderId, instrument_id: InstrumentId, notional: Decimal) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .reservations
            .insert(client_order_id, (instrument_id, notional));
    }

    /// Releases a previously reserved opening order once observed in `Cache` or terminated.
    pub fn release(&self, client_order_id: &ClientOrderId) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .reservations
            .remove(client_order_id);
    }

    /// Checks a batch of proposed orders against `paused`, `max_order_notional`, and
    /// `max_market_exposure` (reading live positions & open orders from `Cache`), and
    /// atomically reserves their opening notional on admission.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] with code `"risk_paused"`, `"risk_order_limit"`,
    /// `"risk_market_limit"`, or `"risk_price_unbounded"`.
    pub fn admit(
        &self,
        cache: &Cache,
        orders: &[ProposedRiskOrder],
    ) -> Result<(), CommandError> {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let settings = guard.settings.clone();

        let opening_orders: Vec<&ProposedRiskOrder> =
            orders.iter().filter(|o| !o.reduce_only).collect();
        if opening_orders.is_empty() {
            return Ok(());
        }

        if settings.paused {
            return Err(CommandError::new(
                "risk_paused",
                "Opening orders are paused for this account. Use 'resume' to resume opening.",
            ));
        }

        // Per-order notional check
        if let Some(limit) = settings.max_order_notional {
            for order in &opening_orders {
                let notional = order.notional.ok_or_else(|| {
                    CommandError::new(
                        "risk_price_unbounded",
                        "Opening order has no bounded notional price for risk check",
                    )
                })?;
                if notional > limit {
                    return Err(CommandError::new(
                        "risk_order_limit",
                        format!("Order notional {notional} exceeds the per-order limit {limit}"),
                    ));
                }
            }
        }

        // Per-market gross exposure check: observed (positions + open orders) + reserved + proposed <= limit
        if let Some(limit) = settings.max_market_exposure {
            let mut proposed_by_inst: HashMap<InstrumentId, Decimal> = HashMap::new();
            for order in &opening_orders {
                let notional = order.notional.ok_or_else(|| {
                    CommandError::new(
                        "risk_price_unbounded",
                        "Opening order has no bounded notional price for exposure check",
                    )
                })?;
                let entry = proposed_by_inst.entry(order.instrument_id).or_insert(Decimal::ZERO);
                *entry = entry.checked_add(notional).ok_or_else(|| {
                    CommandError::new("risk_unavailable", "Proposed market exposure overflow")
                })?;
            }

            for (instrument_id, proposed) in proposed_by_inst {
                let (observed, active_cids) = observed_market_exposure(cache, instrument_id);
                let reserved: Decimal = guard
                    .reservations
                    .iter()
                    .filter(|(cid, (inst, _))| *inst == instrument_id && !active_cids.contains(*cid))
                    .map(|(_, (_, notional))| *notional)
                    .fold(Decimal::ZERO, |acc, v| acc + v);
                let total = observed
                    .checked_add(reserved)
                    .and_then(|v| v.checked_add(proposed))
                    .ok_or_else(|| {
                        CommandError::new("risk_unavailable", "Market exposure overflow")
                    })?;
                if total > limit {
                    return Err(CommandError::new(
                        "risk_market_limit",
                        format!(
                            "Market exposure exceeds {limit} (venue {observed}, reserved {reserved}, new {proposed})"
                        ),
                    ));
                }
            }
        }

        // Reserve all admitted opening orders.
        for order in opening_orders {
            if let Some(notional) = order.notional {
                guard
                    .reservations
                    .insert(order.client_order_id, (order.instrument_id, notional));
            }
        }

        Ok(())
    }
}

/// Computes observed gross exposure for `instrument_id` directly from Nautilus `Cache`:
/// sum of open position notionals + sum of open non-reduce-only order notionals.
fn observed_market_exposure(
    cache: &Cache,
    instrument_id: InstrumentId,
) -> (Decimal, std::collections::HashSet<ClientOrderId>) {
    let mut exposure = Decimal::ZERO;
    let mut active_cids = std::collections::HashSet::new();

    // 1. Open positions
    let quote_mid = cache.quote(&instrument_id).map(|q| {
        (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
    });
    for pos in cache.positions_open(None, Some(&instrument_id), None, None, None) {
        let ref_px = quote_mid.unwrap_or_else(|| {
            Decimal::try_from(pos.avg_px_open).unwrap_or(Decimal::ZERO)
        });
        let qty = pos.quantity.as_decimal().abs();
        exposure += qty * ref_px;
    }

    // 2. Open non-reduce-only orders
    for order in cache.orders_open(None, Some(&instrument_id), None, None, None) {
        if order.is_reduce_only() {
            continue;
        }
        active_cids.insert(order.client_order_id());
        let remaining = order.leaves_qty().as_decimal();
        let px = order
            .price()
            .or_else(|| order.trigger_price())
            .map(|p| p.as_decimal())
            .or(quote_mid)
            .unwrap_or(Decimal::ZERO);
        exposure += remaining * px;
    }

    (exposure, active_cids)
}
