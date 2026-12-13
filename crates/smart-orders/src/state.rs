//! Pure, runtime-free parent-order state machines (`Chase`, `Swarm`, `LocalTwap`).
//!
//! All timestamps are explicitly passed as `now_ms: u64` (zero `SystemTime::now()`), so Live,
//! Paper, and deterministic Replay share the exact same transition logic.

use nautilus_model::enums::OrderSide;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::slicer::{
    SmartOrderError, ceil_to_tick, exact_integer_steps, floor_to_tick, plan_integer_step_slices,
    plan_swarm_slices,
};

/// Canonical client-order-ID prefix for all smart-order child submissions so `nuke_manager`
/// automatically classifies them and their fills as provably Velo-owned.
pub const SMART_ORDER_CHILD_PREFIX: &str = "VELO-ALGO-";

/// Generates a deterministic child `ClientOrderId` with the mandatory `VELO-ALGO-` prefix.
#[must_use]
pub fn child_client_order_id(parent_id: &str, slice_index: u32, attempt: u32) -> String {
    let stem = parent_id
        .strip_prefix(SMART_ORDER_CHILD_PREFIX)
        .or_else(|| parent_id.strip_prefix("ALGO-"))
        .unwrap_or(parent_id);
    format!("{SMART_ORDER_CHILD_PREFIX}{stem}-S{slice_index}-A{attempt}")
}

/// Supported local smart-order algorithm kinds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SmartOrderKind {
    Chase,
    Swarm,
    LocalTwap,
}

impl SmartOrderKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Chase => "chase",
            Self::Swarm => "swarm",
            Self::LocalTwap => "local_twap",
        }
    }

    #[must_use]
    pub fn parse(input: &str) -> Option<Self> {
        match input {
            "chase" => Some(Self::Chase),
            "swarm" => Some(Self::Swarm),
            "local_twap" => Some(Self::LocalTwap),
            _ => None,
        }
    }
}

/// Lifecycle status of a [`SmartOrderParent`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SmartOrderStatus {
    Active,
    Paused,
    Canceling,
    Completed,
    Canceled,
    Expired,
    Failed,
    Halted,
}

impl SmartOrderStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Canceling => "canceling",
            Self::Completed => "completed",
            Self::Canceled => "canceled",
            Self::Expired => "expired",
            Self::Failed => "failed",
            Self::Halted => "halted",
        }
    }

    #[must_use]
    pub fn parse(input: &str) -> Option<Self> {
        match input {
            "active" => Some(Self::Active),
            "paused" => Some(Self::Paused),
            "canceling" => Some(Self::Canceling),
            "completed" => Some(Self::Completed),
            "canceled" => Some(Self::Canceled),
            "expired" => Some(Self::Expired),
            "failed" => Some(Self::Failed),
            "halted" => Some(Self::Halted),
            _ => None,
        }
    }

    /// Returns `true` for resting terminal states where no further slices or re-pegs can occur.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Canceled | Self::Expired | Self::Failed | Self::Halted
        )
    }

    /// Returns `true` while the parent is still open (`Active`, `Paused`, or `Canceling`).
    #[must_use]
    pub const fn is_active(self) -> bool {
        !self.is_terminal()
    }
}

/// Pure top-of-book quote snapshot passed into smart-order state machines.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MarketQuote {
    pub bid: Decimal,
    pub ask: Decimal,
}

/// Time-in-force requested for a child order.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildTimeInForce {
    Gtc,
    Ioc,
}

/// Child order specification emitted by a pure state transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ChildOrderType {
    Limit {
        price: Decimal,
        time_in_force: ChildTimeInForce,
        post_only: bool,
    },
    Market,
}

/// Side-effect-free action emitted by [`SmartOrderParent`] for the runtime manager to execute.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SmartOrderAction {
    SubmitChild {
        client_order_id: String,
        side: OrderSide,
        qty: Decimal,
        order_type: ChildOrderType,
        reduce_only: bool,
    },
    CancelChild {
        client_order_id: String,
    },
}

/// Child order execution event fed back into [`SmartOrderParent`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChildOrderEvent {
    Filled {
        client_order_id: String,
        cum_filled_qty: Decimal,
        is_closed: bool,
    },
    Canceled {
        client_order_id: String,
        cum_filled_qty: Decimal,
        reason: Option<String>,
    },
    Expired {
        client_order_id: String,
        cum_filled_qty: Decimal,
    },
    Rejected {
        client_order_id: String,
        cum_filled_qty: Decimal,
        reason: String,
    },
    Denied {
        client_order_id: String,
        reason: String,
    },
}

/// Scheduled slice persisted inside `Swarm` and `LocalTwap` algorithm state.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScheduledSlice {
    pub slice_index: u32,
    pub qty: Decimal,
    pub scheduled_at_ms: u64,
    pub dispatched: bool,
}

/// Algorithm-specific persisted state stored inside [`SmartOrderParent`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "algo", rename_all = "snake_case")]
pub enum SmartOrderAlgoState {
    Chase {
        repeg_threshold_ticks: u32,
        attempt: u32,
    },
    Swarm {
        irregular: bool,
        total_slices: u32,
        duration_ms: u64,
        slices: Vec<ScheduledSlice>,
    },
    LocalTwap {
        total_slices: u32,
        duration_ms: u64,
        slices: Vec<ScheduledSlice>,
        next_slice_at_ms: Option<u64>,
    },
}

/// Common metadata required to create any [`SmartOrderParent`].
#[derive(Clone, Debug)]
pub struct SmartOrderParams {
    pub parent_id: String,
    pub account_id: String,
    pub instrument_id: String,
    pub side: OrderSide,
    pub reduce_only: bool,
    pub total_qty: Decimal,
    pub size_increment: Decimal,
    pub price_increment: Decimal,
    pub deadline_ms: Option<u64>,
    pub price_bound: Option<Decimal>,
    pub owner_epoch: u64,
    pub run_epoch: u64,
    pub seed: u64,
    pub now_ms: u64,
}

/// Unified persisted parent-order state machine (serializable directly to SQLite `state_json`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SmartOrderParent {
    pub parent_id: String,
    pub kind: SmartOrderKind,
    pub account_id: String,
    pub instrument_id: String,
    pub side: OrderSide,
    pub reduce_only: bool,
    pub total_qty: Decimal,
    pub filled_qty: Decimal,
    pub remaining_qty: Decimal,
    pub size_increment: Decimal,
    pub price_increment: Decimal,
    pub slice_index: u32,
    pub deadline_ms: Option<u64>,
    pub price_bound: Option<Decimal>,
    pub owner_epoch: u64,
    pub run_epoch: u64,
    pub seed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_strategy_id: Option<String>,
    pub status: SmartOrderStatus,
    pub active_child_id: Option<String>,
    pub active_child_qty: Decimal,
    pub active_child_price: Option<Decimal>,
    pub active_child_filled_qty: Decimal,
    pub awaiting_cancel_confirm: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_target_status: Option<SmartOrderStatus>,
    pub algo: SmartOrderAlgoState,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub last_error: Option<String>,
}

impl SmartOrderParent {
    fn validate_common(params: &SmartOrderParams) -> Result<(), SmartOrderError> {
        let _ = exact_integer_steps(params.total_qty, params.size_increment)?;
        if params.price_increment <= Decimal::ZERO {
            return Err(SmartOrderError::NonPositivePriceIncrement(
                params.price_increment,
            ));
        }
        if let Some(bound) = params.price_bound
            && bound <= Decimal::ZERO
        {
            return Err(SmartOrderError::NonPositivePriceBound(bound));
        }
        Ok(())
    }

    /// Constructs a new `Chase` parent order.
    pub fn new_chase(
        params: SmartOrderParams,
        repeg_threshold_ticks: u32,
    ) -> Result<Self, SmartOrderError> {
        Self::validate_common(&params)?;
        let threshold = repeg_threshold_ticks.max(1);
        Ok(Self {
            parent_id: params.parent_id,
            kind: SmartOrderKind::Chase,
            account_id: params.account_id,
            instrument_id: params.instrument_id,
            side: params.side,
            reduce_only: params.reduce_only,
            total_qty: params.total_qty,
            filled_qty: Decimal::ZERO,
            remaining_qty: params.total_qty,
            size_increment: params.size_increment,
            price_increment: params.price_increment,
            slice_index: 0,
            deadline_ms: params.deadline_ms,
            price_bound: params.price_bound,
            owner_epoch: params.owner_epoch,
            run_epoch: params.run_epoch,
            seed: params.seed,
            owner_strategy_id: None,
            status: SmartOrderStatus::Active,
            active_child_id: None,
            active_child_qty: Decimal::ZERO,
            active_child_price: None,
            active_child_filled_qty: Decimal::ZERO,
            awaiting_cancel_confirm: false,
            cancel_target_status: None,
            algo: SmartOrderAlgoState::Chase {
                repeg_threshold_ticks: threshold,
                attempt: 0,
            },
            created_at_ms: params.now_ms,
            updated_at_ms: params.now_ms,
            last_error: None,
        })
    }

    /// Constructs a new `Swarm` parent order (regular or fixed-seed irregular).
    pub fn new_swarm(
        params: SmartOrderParams,
        total_slices: u32,
        duration_ms: u64,
        irregular: bool,
    ) -> Result<Self, SmartOrderError> {
        Self::validate_common(&params)?;
        let planned = plan_swarm_slices(
            params.total_qty,
            params.size_increment,
            total_slices,
            duration_ms,
            irregular,
            params.seed,
        )?;
        let slices: Vec<ScheduledSlice> = planned
            .into_iter()
            .map(|s| ScheduledSlice {
                slice_index: s.slice_index,
                qty: s.qty,
                scheduled_at_ms: params.now_ms.saturating_add(s.offset_ms),
                dispatched: false,
            })
            .collect();
        Ok(Self {
            parent_id: params.parent_id,
            kind: SmartOrderKind::Swarm,
            account_id: params.account_id,
            instrument_id: params.instrument_id,
            side: params.side,
            reduce_only: params.reduce_only,
            total_qty: params.total_qty,
            filled_qty: Decimal::ZERO,
            remaining_qty: params.total_qty,
            size_increment: params.size_increment,
            price_increment: params.price_increment,
            slice_index: 0,
            deadline_ms: params.deadline_ms,
            price_bound: params.price_bound,
            owner_epoch: params.owner_epoch,
            run_epoch: params.run_epoch,
            seed: params.seed,
            owner_strategy_id: None,
            status: SmartOrderStatus::Active,
            active_child_id: None,
            active_child_qty: Decimal::ZERO,
            active_child_price: None,
            active_child_filled_qty: Decimal::ZERO,
            awaiting_cancel_confirm: false,
            cancel_target_status: None,
            algo: SmartOrderAlgoState::Swarm {
                irregular,
                total_slices,
                duration_ms,
                slices,
            },
            created_at_ms: params.now_ms,
            updated_at_ms: params.now_ms,
            last_error: None,
        })
    }

    /// Constructs a new local `TWAP` parent order over `duration_ms`.
    pub fn new_local_twap(
        params: SmartOrderParams,
        total_slices: u32,
        duration_ms: u64,
    ) -> Result<Self, SmartOrderError> {
        Self::validate_common(&params)?;
        if duration_ms == 0 {
            return Err(SmartOrderError::NonPositiveDuration);
        }
        let max_distinct_slices = duration_ms.min(u64::from(u32::MAX)) as u32;
        let effective_slices = total_slices.min(max_distinct_slices).max(1);
        let qtys =
            plan_integer_step_slices(params.total_qty, params.size_increment, effective_slices)?;
        let deadline_ms = params
            .deadline_ms
            .unwrap_or_else(|| params.now_ms.saturating_add(duration_ms));
        let slices: Vec<ScheduledSlice> = qtys
            .into_iter()
            .enumerate()
            .map(|(idx, qty)| {
                let offset =
                    (u128::from(duration_ms) * (idx as u128) / u128::from(effective_slices)) as u64;
                ScheduledSlice {
                    slice_index: idx as u32,
                    qty,
                    scheduled_at_ms: params.now_ms.saturating_add(offset),
                    dispatched: false,
                }
            })
            .collect();
        let next_slice_at_ms = slices.first().map(|s| s.scheduled_at_ms);
        Ok(Self {
            parent_id: params.parent_id,
            kind: SmartOrderKind::LocalTwap,
            account_id: params.account_id,
            instrument_id: params.instrument_id,
            side: params.side,
            reduce_only: params.reduce_only,
            total_qty: params.total_qty,
            filled_qty: Decimal::ZERO,
            remaining_qty: params.total_qty,
            size_increment: params.size_increment,
            price_increment: params.price_increment,
            slice_index: 0,
            deadline_ms: Some(deadline_ms),
            price_bound: params.price_bound,
            owner_epoch: params.owner_epoch,
            run_epoch: params.run_epoch,
            seed: params.seed,
            owner_strategy_id: None,
            status: SmartOrderStatus::Active,
            active_child_id: None,
            active_child_qty: Decimal::ZERO,
            active_child_price: None,
            active_child_filled_qty: Decimal::ZERO,
            awaiting_cancel_confirm: false,
            cancel_target_status: None,
            algo: SmartOrderAlgoState::LocalTwap {
                total_slices: effective_slices,
                duration_ms,
                slices,
                next_slice_at_ms,
            },
            created_at_ms: params.now_ms,
            updated_at_ms: params.now_ms,
            last_error: None,
        })
    }

    /// Binds an optional strategy owner identity onto this parent order (`None` = manual order).
    #[must_use]
    pub fn with_owner_strategy_id(mut self, owner_strategy_id: Option<String>) -> Self {
        self.owner_strategy_id = owner_strategy_id;
        self
    }

    /// Returns `true` when this parent smart order is owned by a TS strategy instance.
    #[must_use]
    pub fn is_strategy_owned(&self) -> bool {
        self.owner_strategy_id.is_some()
    }

    /// Returns total planned slice count for `Swarm` / `LocalTwap`, or `None` for `Chase`.
    #[must_use]
    pub fn total_slices(&self) -> Option<u32> {
        match &self.algo {
            SmartOrderAlgoState::Chase { .. } => None,
            SmartOrderAlgoState::Swarm { total_slices, .. }
            | SmartOrderAlgoState::LocalTwap { total_slices, .. } => Some(*total_slices),
        }
    }

    /// Returns the next scheduled wakeup timestamp (ms) if any timer is pending.
    #[must_use]
    pub fn next_wakeup_ms(&self) -> Option<u64> {
        if self.status != SmartOrderStatus::Active {
            return None;
        }
        let mut next = self.deadline_ms;
        match &self.algo {
            SmartOrderAlgoState::Chase { .. } => {}
            SmartOrderAlgoState::Swarm { slices, .. }
            | SmartOrderAlgoState::LocalTwap { slices, .. } => {
                if self.active_child_id.is_none()
                    && let Some(slice) = slices.iter().find(|s| !s.dispatched)
                {
                    next = Some(match next {
                        Some(d) => d.min(slice.scheduled_at_ms),
                        None => slice.scheduled_at_ms,
                    });
                }
            }
        }
        next
    }

    /// Computes the clamped passive target price for `Chase`.
    #[must_use]
    pub fn chase_target_price(&self, quote: MarketQuote) -> Option<Decimal> {
        let raw = match self.side {
            OrderSide::Buy => {
                if quote.bid <= Decimal::ZERO {
                    return None;
                }
                match self.price_bound {
                    Some(bound) => quote.bid.min(bound),
                    None => quote.bid,
                }
            }
            OrderSide::Sell => {
                if quote.ask <= Decimal::ZERO {
                    return None;
                }
                match self.price_bound {
                    Some(bound) => quote.ask.max(bound),
                    None => quote.ask,
                }
            }
        };
        let snapped = match self.side {
            OrderSide::Buy => floor_to_tick(raw, self.price_increment),
            OrderSide::Sell => ceil_to_tick(raw, self.price_increment),
        };
        // Re-verify bound strictly after tick snapping.
        let clamped = match (self.side, self.price_bound) {
            (OrderSide::Buy, Some(bound)) if snapped > bound => {
                floor_to_tick(bound, self.price_increment)
            }
            (OrderSide::Sell, Some(bound)) if snapped < bound => {
                ceil_to_tick(bound, self.price_increment)
            }
            _ => snapped,
        };
        (clamped > Decimal::ZERO).then_some(clamped)
    }

    /// Advances the parent state machine on a new quote and/or simulation/clock timestamp `now_ms`.
    pub fn on_tick(&mut self, now_ms: u64, quote: Option<MarketQuote>) -> Vec<SmartOrderAction> {
        if self.status != SmartOrderStatus::Active {
            return Vec::new();
        }
        self.updated_at_ms = self.updated_at_ms.max(now_ms);

        // Enforce deadline first (zero new slices at or past deadline).
        if let Some(deadline) = self.deadline_ms
            && now_ms >= deadline
        {
            if let Some(active_cid) = self.active_child_id.clone() {
                if !self.awaiting_cancel_confirm {
                    self.status = SmartOrderStatus::Canceling;
                    self.cancel_target_status = Some(SmartOrderStatus::Expired);
                    self.awaiting_cancel_confirm = true;
                    return vec![SmartOrderAction::CancelChild {
                        client_order_id: active_cid,
                    }];
                }
                return Vec::new();
            }
            self.status = SmartOrderStatus::Expired;
            self.clear_pending_schedule_on_terminal();
            return Vec::new();
        }

        if self.remaining_qty < self.size_increment {
            if self.active_child_id.is_none() {
                self.status = SmartOrderStatus::Completed;
            }
            return Vec::new();
        }

        match self.kind {
            SmartOrderKind::Chase => self.step_chase(now_ms, quote),
            SmartOrderKind::Swarm | SmartOrderKind::LocalTwap => self.step_scheduled_slices(now_ms),
        }
    }

    fn step_chase(&mut self, now_ms: u64, quote: Option<MarketQuote>) -> Vec<SmartOrderAction> {
        let Some(quote) = quote else {
            return Vec::new();
        };
        let Some(desired_price) = self.chase_target_price(quote) else {
            return Vec::new();
        };
        let (repeg_threshold_ticks, attempt) = match self.algo {
            SmartOrderAlgoState::Chase {
                repeg_threshold_ticks,
                attempt,
            } => (repeg_threshold_ticks, attempt),
            _ => return Vec::new(),
        };

        if let Some(active_cid) = self.active_child_id.clone() {
            // Mandatory cancel-confirm barrier: NEVER submit a replacement while cancel is in flight!
            if self.awaiting_cancel_confirm {
                return Vec::new();
            }
            let threshold = self.price_increment * Decimal::from(repeg_threshold_ticks.max(1));
            let needs_repeg = self
                .active_child_price
                .is_none_or(|cur| (desired_price - cur).abs() >= threshold);
            if needs_repeg {
                self.awaiting_cancel_confirm = true;
                self.updated_at_ms = self.updated_at_ms.max(now_ms);
                return vec![SmartOrderAction::CancelChild {
                    client_order_id: active_cid,
                }];
            }
            return Vec::new();
        }

        // No active child: emit passive limit order for exact `remaining_qty` at `desired_price`.
        let cid = child_client_order_id(&self.parent_id, self.slice_index, attempt);
        let qty = self.remaining_qty;
        self.active_child_id = Some(cid.clone());
        self.active_child_qty = qty;
        self.active_child_price = Some(desired_price);
        self.active_child_filled_qty = Decimal::ZERO;
        self.awaiting_cancel_confirm = false;
        self.updated_at_ms = self.updated_at_ms.max(now_ms);

        vec![SmartOrderAction::SubmitChild {
            client_order_id: cid,
            side: self.side,
            qty,
            order_type: ChildOrderType::Limit {
                price: desired_price,
                time_in_force: ChildTimeInForce::Gtc,
                post_only: false,
            },
            reduce_only: self.reduce_only,
        }]
    }

    fn step_scheduled_slices(&mut self, now_ms: u64) -> Vec<SmartOrderAction> {
        // Strict in-flight guard: wait for current child order to reach terminal before dispatching next.
        if self.active_child_id.is_some() {
            return Vec::new();
        }

        let (slice_index, slice_qty) = match &mut self.algo {
            SmartOrderAlgoState::Swarm { slices, .. } => {
                let Some(next) = slices.iter_mut().find(|s| !s.dispatched) else {
                    self.status = SmartOrderStatus::Completed;
                    return Vec::new();
                };
                if now_ms < next.scheduled_at_ms {
                    return Vec::new();
                }
                next.dispatched = true;
                (next.slice_index, next.qty)
            }
            SmartOrderAlgoState::LocalTwap {
                slices,
                next_slice_at_ms,
                ..
            } => {
                let Some(pos) = slices.iter().position(|s| !s.dispatched) else {
                    *next_slice_at_ms = None;
                    self.status = SmartOrderStatus::Completed;
                    return Vec::new();
                };
                if now_ms < slices[pos].scheduled_at_ms {
                    *next_slice_at_ms = Some(slices[pos].scheduled_at_ms);
                    return Vec::new();
                }
                slices[pos].dispatched = true;
                let idx = slices[pos].slice_index;
                let qty = slices[pos].qty;
                *next_slice_at_ms = slices.get(pos + 1).map(|s| s.scheduled_at_ms);
                (idx, qty)
            }
            SmartOrderAlgoState::Chase { .. } => return Vec::new(),
        };

        // Strictly cap slice quantity by `remaining_qty`.
        let qty = slice_qty.min(self.remaining_qty);
        if qty < self.size_increment {
            self.status = SmartOrderStatus::Completed;
            return Vec::new();
        }

        let cid = child_client_order_id(&self.parent_id, slice_index, 0);
        self.slice_index = self.slice_index.max(slice_index.saturating_add(1));
        self.active_child_id = Some(cid.clone());
        self.active_child_qty = qty;
        self.active_child_price = self.price_bound;
        self.active_child_filled_qty = Decimal::ZERO;
        self.awaiting_cancel_confirm = false;
        self.updated_at_ms = self.updated_at_ms.max(now_ms);

        let order_type = match self.price_bound {
            Some(bound) => ChildOrderType::Limit {
                price: bound,
                time_in_force: ChildTimeInForce::Ioc,
                post_only: false,
            },
            None => ChildOrderType::Market,
        };

        vec![SmartOrderAction::SubmitChild {
            client_order_id: cid,
            side: self.side,
            qty,
            order_type,
            reduce_only: self.reduce_only,
        }]
    }

    /// Feeds a child order execution event into the state machine and returns any follow-up actions.
    pub fn on_child_event(
        &mut self,
        event: ChildOrderEvent,
        now_ms: u64,
        latest_quote: Option<MarketQuote>,
    ) -> Vec<SmartOrderAction> {
        self.apply_child_event(event, now_ms, latest_quote, true)
    }

    /// Reconciles a historical child order execution event during startup recovery WITHOUT
    /// scheduling or installing any follow-up child slice.
    pub fn reconcile_recovered_child_event(&mut self, event: ChildOrderEvent, now_ms: u64) {
        let _ = self.apply_child_event(event, now_ms, None, false);
    }

    fn apply_child_event(
        &mut self,
        event: ChildOrderEvent,
        now_ms: u64,
        latest_quote: Option<MarketQuote>,
        schedule_next: bool,
    ) -> Vec<SmartOrderAction> {
        let ev_cid = match &event {
            ChildOrderEvent::Filled {
                client_order_id, ..
            }
            | ChildOrderEvent::Canceled {
                client_order_id, ..
            }
            | ChildOrderEvent::Expired {
                client_order_id, ..
            }
            | ChildOrderEvent::Rejected {
                client_order_id, ..
            }
            | ChildOrderEvent::Denied {
                client_order_id, ..
            } => client_order_id.as_str(),
        };
        if self.active_child_id.as_deref() != Some(ev_cid) {
            return Vec::new();
        }
        self.updated_at_ms = self.updated_at_ms.max(now_ms);

        match event {
            ChildOrderEvent::Filled {
                cum_filled_qty,
                is_closed,
                ..
            } => {
                self.reconcile_child_fill(cum_filled_qty);
                if !is_closed {
                    // Partial fill while order is still open (or cancel still in flight): wait.
                    return Vec::new();
                }
                self.clear_active_child();
                if self.remaining_qty < self.size_increment {
                    self.status = SmartOrderStatus::Completed;
                    self.cancel_target_status = None;
                    self.clear_pending_schedule_on_terminal();
                    return Vec::new();
                }
                if self.status == SmartOrderStatus::Canceling {
                    self.finish_canceling();
                    return Vec::new();
                }
                if self.status == SmartOrderStatus::Active {
                    match self.kind {
                        SmartOrderKind::Chase => {
                            self.slice_index = self.slice_index.saturating_add(1);
                            if let SmartOrderAlgoState::Chase { attempt, .. } = &mut self.algo {
                                *attempt = 0;
                            }
                            if schedule_next {
                                return self.on_tick(now_ms, latest_quote);
                            }
                        }
                        SmartOrderKind::Swarm | SmartOrderKind::LocalTwap => {
                            if self.all_slices_dispatched() {
                                self.status = SmartOrderStatus::Completed;
                                self.clear_pending_schedule_on_terminal();
                                return Vec::new();
                            }
                            if schedule_next {
                                return self.on_tick(now_ms, latest_quote);
                            }
                        }
                    }
                } else if self.status == SmartOrderStatus::Paused
                    && self.kind == SmartOrderKind::Chase
                {
                    // Advance Chase slice index when a resting child closes while paused so a
                    // subsequent `resume` never reuses a closed child's `ClientOrderId`.
                    self.slice_index = self.slice_index.saturating_add(1);
                    if let SmartOrderAlgoState::Chase { attempt, .. } = &mut self.algo {
                        *attempt = 0;
                    }
                }
                Vec::new()
            }
            ChildOrderEvent::Canceled {
                cum_filled_qty,
                reason,
                ..
            } => {
                let was_expected_cancel = self.awaiting_cancel_confirm;
                self.reconcile_child_fill(cum_filled_qty);
                self.clear_active_child();

                // If the old child filled completely while cancel was in flight, finish cleanly!
                if self.remaining_qty < self.size_increment {
                    self.status = SmartOrderStatus::Completed;
                    self.cancel_target_status = None;
                    self.clear_pending_schedule_on_terminal();
                    return Vec::new();
                }
                if self.status == SmartOrderStatus::Canceling {
                    self.finish_canceling();
                    return Vec::new();
                }
                if self.status != SmartOrderStatus::Active {
                    if self.status == SmartOrderStatus::Paused && self.kind == SmartOrderKind::Chase
                    {
                        self.slice_index = self.slice_index.saturating_add(1);
                        if let SmartOrderAlgoState::Chase { attempt, .. } = &mut self.algo {
                            *attempt = 0;
                        }
                    }
                    return Vec::new();
                }

                match self.kind {
                    SmartOrderKind::Chase => {
                        if !was_expected_cancel && let Some(msg) = reason {
                            self.last_error = Some(msg);
                        }
                        self.slice_index = self.slice_index.saturating_add(1);
                        if let SmartOrderAlgoState::Chase { attempt, .. } = &mut self.algo {
                            *attempt = 0;
                        }
                        if schedule_next {
                            self.on_tick(now_ms, latest_quote)
                        } else {
                            Vec::new()
                        }
                    }
                    SmartOrderKind::Swarm | SmartOrderKind::LocalTwap => {
                        // IOC slice may cancel with 0 or partial fill; proceed to remaining slices.
                        if self.all_slices_dispatched() {
                            self.status = if self.filled_qty > Decimal::ZERO {
                                SmartOrderStatus::Completed
                            } else {
                                SmartOrderStatus::Expired
                            };
                            self.clear_pending_schedule_on_terminal();
                            return Vec::new();
                        }
                        if schedule_next {
                            self.on_tick(now_ms, latest_quote)
                        } else {
                            Vec::new()
                        }
                    }
                }
            }
            ChildOrderEvent::Expired { cum_filled_qty, .. } => {
                self.reconcile_child_fill(cum_filled_qty);
                self.clear_active_child();

                if self.remaining_qty < self.size_increment {
                    self.status = SmartOrderStatus::Completed;
                    self.cancel_target_status = None;
                    self.clear_pending_schedule_on_terminal();
                    return Vec::new();
                }
                if self.status == SmartOrderStatus::Canceling {
                    self.finish_canceling();
                    return Vec::new();
                }
                if self.status != SmartOrderStatus::Active {
                    if self.status == SmartOrderStatus::Paused && self.kind == SmartOrderKind::Chase
                    {
                        self.slice_index = self.slice_index.saturating_add(1);
                        if let SmartOrderAlgoState::Chase { attempt, .. } = &mut self.algo {
                            *attempt = 0;
                        }
                    }
                    return Vec::new();
                }

                match self.kind {
                    SmartOrderKind::Chase => {
                        self.slice_index = self.slice_index.saturating_add(1);
                        if schedule_next {
                            self.on_tick(now_ms, latest_quote)
                        } else {
                            Vec::new()
                        }
                    }
                    SmartOrderKind::Swarm | SmartOrderKind::LocalTwap => {
                        if self.all_slices_dispatched() {
                            self.status = if self.filled_qty > Decimal::ZERO {
                                SmartOrderStatus::Completed
                            } else {
                                SmartOrderStatus::Expired
                            };
                            self.clear_pending_schedule_on_terminal();
                            return Vec::new();
                        }
                        if schedule_next {
                            self.on_tick(now_ms, latest_quote)
                        } else {
                            Vec::new()
                        }
                    }
                }
            }
            ChildOrderEvent::Rejected {
                cum_filled_qty,
                reason,
                ..
            } => {
                self.reconcile_child_fill(cum_filled_qty);
                self.clear_active_child();
                if self.remaining_qty < self.size_increment {
                    self.status = SmartOrderStatus::Completed;
                    self.cancel_target_status = None;
                    self.clear_pending_schedule_on_terminal();
                    return Vec::new();
                }
                if self.status == SmartOrderStatus::Canceling {
                    self.finish_canceling();
                    return Vec::new();
                }
                if self.status.is_terminal() {
                    return Vec::new();
                }
                self.status = SmartOrderStatus::Failed;
                self.last_error = Some(reason);
                self.clear_pending_schedule_on_terminal();
                Vec::new()
            }
            ChildOrderEvent::Denied { reason, .. } => {
                self.clear_active_child();
                if self.status == SmartOrderStatus::Canceling {
                    self.finish_canceling();
                    return Vec::new();
                }
                if self.status.is_terminal() {
                    return Vec::new();
                }
                self.status = SmartOrderStatus::Failed;
                self.last_error = Some(reason);
                self.clear_pending_schedule_on_terminal();
                Vec::new()
            }
        }
    }

    /// Requests cooperative cancellation of this parent order (`cancel algo <id>`).
    ///
    /// Always emits `CancelChild` when an active child exists (idempotent on venue) so a
    /// persisted or interrupted cancel can be cleanly re-driven without stranding.
    pub fn request_cancel(&mut self, now_ms: u64) -> Vec<SmartOrderAction> {
        if self.status.is_terminal() {
            return Vec::new();
        }
        self.updated_at_ms = self.updated_at_ms.max(now_ms);
        if let Some(active_cid) = self.active_child_id.clone() {
            self.status = SmartOrderStatus::Canceling;
            self.cancel_target_status = Some(SmartOrderStatus::Canceled);
            self.awaiting_cancel_confirm = true;
            return vec![SmartOrderAction::CancelChild {
                client_order_id: active_cid,
            }];
        }
        self.status = SmartOrderStatus::Canceled;
        self.cancel_target_status = None;
        self.clear_pending_schedule_on_terminal();
        Vec::new()
    }

    /// Pauses an active parent (used by `Action::Halt` on opening parents).
    pub fn pause(&mut self, now_ms: u64) -> bool {
        if self.status == SmartOrderStatus::Active {
            self.status = SmartOrderStatus::Paused;
            self.updated_at_ms = self.updated_at_ms.max(now_ms);
            return true;
        }
        false
    }

    /// Rolls back a freshly emitted `SubmitChild` that was gated before wire dispatch (e.g. by
    /// an opening `paused`/`nuke`/`restore` gate), restoring the scheduled slice's `dispatched`
    /// flag so a subsequent `resume` does not drop the slice.
    pub fn rollback_undispatched_submit(&mut self, client_order_id: &str, now_ms: u64) {
        if self.active_child_id.as_deref() != Some(client_order_id) {
            return;
        }
        self.active_child_id = None;
        self.active_child_qty = Decimal::ZERO;
        self.active_child_price = None;
        self.active_child_filled_qty = Decimal::ZERO;
        self.awaiting_cancel_confirm = false;
        self.updated_at_ms = self.updated_at_ms.max(now_ms);

        match &mut self.algo {
            SmartOrderAlgoState::Chase { .. } => {}
            SmartOrderAlgoState::Swarm { slices, .. } => {
                if let Some(slice) = slices.iter_mut().rev().find(|s| {
                    s.dispatched
                        && child_client_order_id(&self.parent_id, s.slice_index, 0)
                            == client_order_id
                }) {
                    slice.dispatched = false;
                    if self.slice_index == slice.slice_index.saturating_add(1) {
                        self.slice_index = slice.slice_index;
                    }
                }
            }
            SmartOrderAlgoState::LocalTwap {
                slices,
                next_slice_at_ms,
                ..
            } => {
                if let Some(slice) = slices.iter_mut().rev().find(|s| {
                    s.dispatched
                        && child_client_order_id(&self.parent_id, s.slice_index, 0)
                            == client_order_id
                }) {
                    slice.dispatched = false;
                    *next_slice_at_ms = Some(slice.scheduled_at_ms);
                    if self.slice_index == slice.slice_index.saturating_add(1) {
                        self.slice_index = slice.slice_index;
                    }
                }
            }
        }
    }

    /// Resumes a paused parent (used by `Action::Resume`), rescheduling `LocalTwap` without
    /// burst catch-up.
    pub fn resume(&mut self, now_ms: u64) -> bool {
        if self.status == SmartOrderStatus::Paused {
            self.status = SmartOrderStatus::Active;
            self.updated_at_ms = self.updated_at_ms.max(now_ms);
            if self.kind == SmartOrderKind::LocalTwap {
                self.reschedule_local_twap_on_restart(now_ms);
            }
            return true;
        }
        false
    }

    /// Immediately halts this parent fail-closed (used by `nuke` / `EmergencyStopParticipant`
    /// and startup epoch-mismatch recovery).
    ///
    /// Returns the active child `ClientOrderId` (if any) that should be canceled best-effort.
    pub fn halt(&mut self, now_ms: u64, reason: impl Into<String>) -> Option<String> {
        self.updated_at_ms = self.updated_at_ms.max(now_ms);
        self.status = SmartOrderStatus::Halted;
        self.cancel_target_status = None;
        self.last_error = Some(reason.into());
        self.clear_pending_schedule_on_terminal();
        let active = self.active_child_id.clone();
        if active.is_some() {
            self.awaiting_cancel_confirm = true;
        }
        active
    }

    /// Restart-safe rescheduling for `LocalTwap` with **ZERO burst catch-up**:
    ///
    /// - If `restart_ms >= deadline_ms`: transitions cleanly to `Expired` (zero catch-up orders).
    /// - If `restart_ms < deadline_ms` and `remaining_qty >= size_increment`: re-plans remaining
    ///   undispatched slices strictly forward over `(deadline_ms - restart_ms)` from `restart_ms`.
    pub fn reschedule_local_twap_on_restart(&mut self, restart_ms: u64) {
        if self.kind != SmartOrderKind::LocalTwap || self.status != SmartOrderStatus::Active {
            return;
        }
        self.updated_at_ms = self.updated_at_ms.max(restart_ms);
        let deadline = self.deadline_ms.unwrap_or(restart_ms);
        if restart_ms >= deadline {
            if self.active_child_id.is_none() {
                self.status = SmartOrderStatus::Expired;
                self.clear_pending_schedule_on_terminal();
            }
            return;
        }

        let in_flight_leaves = if self.active_child_id.is_some() {
            (self.active_child_qty - self.active_child_filled_qty).max(Decimal::ZERO)
        } else {
            Decimal::ZERO
        };
        let undispatched_qty = (self.remaining_qty - in_flight_leaves).max(Decimal::ZERO);
        if undispatched_qty < self.size_increment {
            if let SmartOrderAlgoState::LocalTwap {
                slices,
                next_slice_at_ms,
                ..
            } = &mut self.algo
            {
                slices.retain(|s| s.dispatched);
                *next_slice_at_ms = None;
            }
            if self.active_child_id.is_none() {
                self.status = SmartOrderStatus::Completed;
            }
            return;
        }

        let Ok(steps) = exact_integer_steps(undispatched_qty, self.size_increment) else {
            self.status = SmartOrderStatus::Failed;
            self.last_error = Some("Remaining TWAP quantity is not aligned with size step".into());
            self.clear_pending_schedule_on_terminal();
            return;
        };

        let remaining_slice_budget = match &self.algo {
            SmartOrderAlgoState::LocalTwap { slices, .. } => {
                let pending = slices.iter().filter(|s| !s.dispatched).count() as u32;
                pending.max(1)
            }
            _ => return,
        };
        let rem_duration_ms = deadline - restart_ms;
        // Clamp slice count to `rem_duration_ms` so every scheduled slice gets a strictly
        // distinct millisecond timestamp (`t_0 < t_1 < ... < deadline`), preventing same-ms
        // bursts when less than 1 ms per slice remains.
        let max_distinct_slices = rem_duration_ms.min(u64::from(u32::MAX)) as u32;
        let target_slices = remaining_slice_budget
            .min(steps.min(u64::from(u32::MAX)) as u32)
            .min(max_distinct_slices)
            .max(1);
        let Ok(qtys) =
            plan_integer_step_slices(undispatched_qty, self.size_increment, target_slices)
        else {
            self.status = SmartOrderStatus::Failed;
            self.last_error = Some("Failed to re-plan LocalTwap slices on restart".into());
            self.clear_pending_schedule_on_terminal();
            return;
        };

        let base_slice_index = self.slice_index;
        let mut new_slices = Vec::with_capacity(qtys.len());
        for (k, qty) in qtys.into_iter().enumerate() {
            let offset =
                (u128::from(rem_duration_ms) * (k as u128) / u128::from(target_slices)) as u64;
            new_slices.push(ScheduledSlice {
                slice_index: base_slice_index.saturating_add(k as u32),
                qty,
                scheduled_at_ms: restart_ms.saturating_add(offset),
                dispatched: false,
            });
        }

        let next_at = new_slices.first().map(|s| s.scheduled_at_ms);
        if let SmartOrderAlgoState::LocalTwap {
            slices,
            next_slice_at_ms,
            ..
        } = &mut self.algo
        {
            slices.retain(|s| s.dispatched);
            slices.extend(new_slices);
            *next_slice_at_ms = next_at;
        }
    }

    fn reconcile_child_fill(&mut self, cum_filled_qty: Decimal) {
        let clamped_cum = cum_filled_qty
            .max(self.active_child_filled_qty)
            .min(self.active_child_qty);
        let delta = clamped_cum - self.active_child_filled_qty;
        if delta > Decimal::ZERO {
            self.active_child_filled_qty = clamped_cum;
            self.filled_qty = (self.filled_qty + delta).min(self.total_qty);
            self.remaining_qty = self.total_qty - self.filled_qty;
        }
    }

    fn clear_active_child(&mut self) {
        self.active_child_id = None;
        self.active_child_qty = Decimal::ZERO;
        self.active_child_price = None;
        self.active_child_filled_qty = Decimal::ZERO;
        self.awaiting_cancel_confirm = false;
    }

    fn finish_canceling(&mut self) {
        self.status = self
            .cancel_target_status
            .take()
            .unwrap_or(SmartOrderStatus::Canceled);
        self.clear_pending_schedule_on_terminal();
    }

    fn all_slices_dispatched(&self) -> bool {
        match &self.algo {
            SmartOrderAlgoState::Chase { .. } => false,
            SmartOrderAlgoState::Swarm { slices, .. }
            | SmartOrderAlgoState::LocalTwap { slices, .. } => slices.iter().all(|s| s.dispatched),
        }
    }

    fn clear_pending_schedule_on_terminal(&mut self) {
        if let SmartOrderAlgoState::LocalTwap {
            next_slice_at_ms, ..
        } = &mut self.algo
        {
            *next_slice_at_ms = None;
        }
    }
}
