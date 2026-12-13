//! Shared smart-order DSL planning, child-order construction, and persistence/protocol mapping.
//!
//! Used identically by both `apps/velod/src/smart_order_manager.rs` (Live/Paper) and
//! `crates/velo-engine/src/backtest_host.rs` (deterministic Replay).

use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientOrderId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::{LimitOrder, MarketOrder, OrderAny},
    types::{Money, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde_json::json;
use smart_orders::{
    ChildOrderType, ChildTimeInForce, MarketQuote, SmartOrderAction, SmartOrderKind,
    SmartOrderParams, SmartOrderParent, ceil_to_tick, derive_seed, exact_integer_steps,
    floor_to_tick, plan_integer_step_slices, plan_swarm_slices,
};
use velo_command::{
    dsl::{Action, CompiledCommand, Expr, Expression, UnaryOp, Unit},
    protocol::{CommandError, SmartOrderSummary},
    strategy::StrategyTrade,
};
use velo_venues::PARAMS_ORDER_LIMIT_PRICE_CAP;

use crate::{
    intent_db::PersistedSmartOrderParent,
    order_planner::{PlanContext, parse_strategy_amount, parse_strategy_price},
};

/// Default local TWAP duration in seconds when omitted in `twap <side> <amount> into <slices>`.
pub const DEFAULT_LOCAL_TWAP_DURATION_SECS: u64 = 60;

/// Default per-slice spacing (ms) for `swarm` when `over <seconds>` is omitted.
pub const DEFAULT_SWARM_SLICE_INTERVAL_MS: u64 = 200;

/// Maximum slices permitted for a local `Swarm` or `LocalTwap` parent order.
pub const MAX_SMART_ORDER_SLICES: u32 = 500;

fn invalid(err: impl std::fmt::Display) -> CommandError {
    CommandError::new("invalid_input", err.to_string())
}

/// Converts a Nautilus [`QuoteTick`] into a pure [`MarketQuote`] if bid/ask are positive.
#[must_use]
pub fn quote_tick_to_market_quote(quote: QuoteTick) -> Option<MarketQuote> {
    let bid = quote.bid_price.as_decimal();
    let ask = quote.ask_price.as_decimal();
    (bid > Decimal::ZERO && ask > Decimal::ZERO).then_some(MarketQuote { bid, ask })
}

/// Maps a [`SmartOrderParent`] to its IPC [`SmartOrderSummary`].
#[must_use]
pub fn parent_to_summary(parent: &SmartOrderParent) -> SmartOrderSummary {
    SmartOrderSummary {
        parent_id: parent.parent_id.clone(),
        kind: parent.kind.as_str().to_owned(),
        account_id: parent.account_id.clone(),
        instrument_id: parent.instrument_id.clone(),
        side: parent.side,
        reduce_only: parent.reduce_only,
        status: parent.status.as_str().to_owned(),
        total_qty: parent.total_qty,
        filled_qty: parent.filled_qty,
        remaining_qty: parent.remaining_qty,
        slice_index: parent.slice_index,
        total_slices: parent.total_slices(),
        price_bound: parent.price_bound,
        deadline_ms: parent.deadline_ms,
        active_child_id: parent.active_child_id.clone(),
        seed: parent.seed,
        owner_epoch: parent.owner_epoch,
        run_epoch: parent.run_epoch,
        owner_strategy_id: parent.owner_strategy_id.clone(),
        created_at_ms: parent.created_at_ms,
        updated_at_ms: parent.updated_at_ms,
        last_error: parent.last_error.clone(),
    }
}

/// Maps a [`SmartOrderParent`] to its SQLite [`PersistedSmartOrderParent`] row.
///
/// # Errors
///
/// Returns an error if serializing `parent` into JSON fails.
pub fn parent_to_persisted(
    parent: &SmartOrderParent,
) -> Result<PersistedSmartOrderParent, CommandError> {
    let state_json = serde_json::to_string(parent)
        .map_err(|e| CommandError::new("algo_persist_failed", e.to_string()))?;
    Ok(PersistedSmartOrderParent {
        parent_id: parent.parent_id.clone(),
        account_id: parent.account_id.clone(),
        instrument_id: parent.instrument_id.clone(),
        kind: parent.kind.as_str().to_owned(),
        side: parent.side.to_string(),
        reduce_only: parent.reduce_only,
        status: parent.status.as_str().to_owned(),
        total_qty: parent.total_qty.to_string(),
        filled_qty: parent.filled_qty.to_string(),
        remaining_qty: parent.remaining_qty.to_string(),
        price_bound: parent.price_bound.map(|p| p.to_string()),
        deadline_ms: parent.deadline_ms,
        owner_epoch: parent.owner_epoch,
        run_epoch: parent.run_epoch,
        seed: parent.seed,
        state_json,
        created_at_ms: parent.created_at_ms,
        updated_at_ms: parent.updated_at_ms,
    })
}

/// Validated, quantized local smart-order parent plan derived directly from a typed
/// [`StrategyTrade`] (`Chase`, `Swarm`, or `LocalTwap`) without any DSL formatting or parsing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedSmartOrder {
    pub kind: SmartOrderKind,
    pub instrument_id: String,
    pub side: OrderSide,
    pub reduce_only: bool,
    pub total_qty: Decimal,
    pub size_increment: Decimal,
    pub price_increment: Decimal,
    pub price_bound: Option<Decimal>,
    pub duration_ms: Option<u64>,
    pub slices: Option<u32>,
    pub irregular: bool,
    pub seed: Option<u64>,
    pub repeg_threshold_ticks: u32,
    pub parent_notional: Decimal,
    pub budget_price: Decimal,
}

impl PlannedSmartOrder {
    /// Materializes a [`SmartOrderParent`] bound to the host-authoritative account, strategy
    /// owner (`None` for manual, `Some(strategy_id)` for TS strategies), epochs, and clock.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if parent state-machine construction fails validation.
    #[allow(clippy::too_many_arguments)]
    pub fn into_parent(
        self,
        parent_id: String,
        account_id: String,
        owner_strategy_id: Option<String>,
        owner_epoch: u64,
        run_epoch: u64,
        now_ms: u64,
    ) -> Result<SmartOrderParent, CommandError> {
        let effective_seed = self.seed.unwrap_or_else(|| derive_seed(&parent_id));
        let deadline_ms = match self.kind {
            SmartOrderKind::Chase => self.duration_ms.map(|dur| now_ms.saturating_add(dur)),
            SmartOrderKind::Swarm => None,
            SmartOrderKind::LocalTwap => Some(
                now_ms.saturating_add(
                    self.duration_ms
                        .unwrap_or_else(|| DEFAULT_LOCAL_TWAP_DURATION_SECS.saturating_mul(1_000)),
                ),
            ),
        };
        let params = SmartOrderParams {
            parent_id,
            account_id,
            instrument_id: self.instrument_id,
            side: self.side,
            reduce_only: self.reduce_only,
            total_qty: self.total_qty,
            size_increment: self.size_increment,
            price_increment: self.price_increment,
            deadline_ms,
            price_bound: self.price_bound,
            owner_epoch,
            run_epoch,
            seed: effective_seed,
            now_ms,
        };
        let parent = match self.kind {
            SmartOrderKind::Chase => {
                SmartOrderParent::new_chase(params, self.repeg_threshold_ticks)
            }
            SmartOrderKind::Swarm => SmartOrderParent::new_swarm(
                params,
                self.slices.unwrap_or(1),
                self.duration_ms.unwrap_or(0),
                self.irregular,
            ),
            SmartOrderKind::LocalTwap => SmartOrderParent::new_local_twap(
                params,
                self.slices.unwrap_or(1),
                self.duration_ms
                    .unwrap_or_else(|| DEFAULT_LOCAL_TWAP_DURATION_SECS.saturating_mul(1_000)),
            ),
        }
        .map_err(invalid)?;
        Ok(parent.with_owner_strategy_id(owner_strategy_id))
    }
}

/// Plans a typed [`StrategyTrade`] local smart order (`Chase`, `Swarm`, `LocalTwap`) directly into
/// a [`PlannedSmartOrder`] with zero DSL formatting or parsing.
///
/// # Errors
///
/// Returns [`CommandError`] if any amount, price bound, slice count, duration, or step alignment
/// is invalid or required market/balance/position context is missing.
pub fn plan_strategy_smart_order(
    trade: &StrategyTrade,
    ctx: &PlanContext<'_>,
) -> Result<PlannedSmartOrder, CommandError> {
    let size_increment = ctx.instrument.size_increment().as_decimal();
    let price_increment = ctx.instrument.price_increment().as_decimal();
    if price_increment <= Decimal::ZERO {
        return Err(invalid("Instrument price increment must be positive"));
    }

    match trade {
        StrategyTrade::Chase {
            side,
            amount,
            target,
            duration_ms,
            repeg_threshold_ticks,
            reduce_only,
        } => {
            if matches!(duration_ms, Some(0)) {
                return Err(invalid("Chase duration_ms must be positive"));
            }
            if matches!(repeg_threshold_ticks, Some(0)) {
                return Err(invalid("Chase repeg_threshold_ticks must be positive"));
            }
            let amount_expr = parse_strategy_amount(amount, true, true)?;
            let target_expr = parse_strategy_chase_target(target)?;
            let ref_px = reference_price_for_side(ctx, *side)?;
            let price_bound = resolve_chase_bound(ctx, *side, &target_expr, price_increment)?;
            let total_qty = resolve_qty(ctx, &amount_expr, price_bound, *reduce_only)?;
            let total_qty_dec = total_qty.as_decimal();
            let _ = exact_integer_steps(total_qty_dec, size_increment).map_err(invalid)?;
            let budget_px = match side {
                OrderSide::Buy => price_bound.as_decimal(),
                OrderSide::Sell => ref_px.as_decimal().max(price_bound.as_decimal()),
            };
            let parent_notional = total_qty_dec * budget_px;
            Ok(PlannedSmartOrder {
                kind: SmartOrderKind::Chase,
                instrument_id: ctx.instrument.id().to_string(),
                side: *side,
                reduce_only: *reduce_only,
                total_qty: total_qty_dec,
                size_increment,
                price_increment,
                price_bound: Some(price_bound.as_decimal()),
                duration_ms: *duration_ms,
                slices: None,
                irregular: false,
                seed: None,
                repeg_threshold_ticks: repeg_threshold_ticks.unwrap_or(1),
                parent_notional,
                budget_price: budget_px,
            })
        }
        StrategyTrade::Swarm {
            side,
            amount,
            slices,
            irregular,
            seed,
            duration_ms,
            limit_price,
            reduce_only,
        } => {
            if !(1..=MAX_SMART_ORDER_SLICES).contains(slices) {
                return Err(invalid(format!(
                    "Slice count must be between 1 and {MAX_SMART_ORDER_SLICES}"
                )));
            }
            let amount_expr = parse_strategy_amount(amount, true, true)?;
            let ref_px = reference_price_for_side(ctx, *side)?;
            let price_bound = limit_price
                .as_deref()
                .map(|raw| {
                    let expr = parse_strategy_price(raw)?;
                    resolve_price_expr(ctx.instrument, &expr, reference_mid(ctx))
                })
                .transpose()?;
            let sizing_px = price_bound.unwrap_or(ref_px);
            let total_qty = resolve_qty(ctx, &amount_expr, sizing_px, *reduce_only)?;
            let total_qty_dec = total_qty.as_decimal();
            let effective_duration_ms = duration_ms.unwrap_or_else(|| {
                u64::from(slices.saturating_sub(1)).saturating_mul(DEFAULT_SWARM_SLICE_INTERVAL_MS)
            });
            // Pre-validate exact integer-step slice planning at plan time.
            let _ = plan_swarm_slices(
                total_qty_dec,
                size_increment,
                *slices,
                effective_duration_ms,
                *irregular,
                seed.unwrap_or(0),
            )
            .map_err(invalid)?;
            let budget_px =
                budget_price_for_market_or_limit(ctx.instrument, *side, ref_px, price_bound);
            let parent_notional = total_qty_dec * budget_px;
            Ok(PlannedSmartOrder {
                kind: SmartOrderKind::Swarm,
                instrument_id: ctx.instrument.id().to_string(),
                side: *side,
                reduce_only: *reduce_only,
                total_qty: total_qty_dec,
                size_increment,
                price_increment,
                price_bound: price_bound.map(|p| p.as_decimal()),
                duration_ms: Some(effective_duration_ms),
                slices: Some(*slices),
                irregular: *irregular,
                seed: *seed,
                repeg_threshold_ticks: 1,
                parent_notional,
                budget_price: budget_px,
            })
        }
        StrategyTrade::LocalTwap {
            side,
            amount,
            slices,
            duration_ms,
            limit_price,
            reduce_only,
        } => {
            if !(1..=MAX_SMART_ORDER_SLICES).contains(slices) {
                return Err(invalid(format!(
                    "Slice count must be between 1 and {MAX_SMART_ORDER_SLICES}"
                )));
            }
            if matches!(duration_ms, Some(0)) {
                return Err(invalid("LocalTwap duration_ms must be positive"));
            }
            let amount_expr = parse_strategy_amount(amount, true, true)?;
            let ref_px = reference_price_for_side(ctx, *side)?;
            let price_bound = limit_price
                .as_deref()
                .map(|raw| {
                    let expr = parse_strategy_price(raw)?;
                    resolve_price_expr(ctx.instrument, &expr, reference_mid(ctx))
                })
                .transpose()?;
            let sizing_px = price_bound.unwrap_or(ref_px);
            let total_qty = resolve_qty(ctx, &amount_expr, sizing_px, *reduce_only)?;
            let total_qty_dec = total_qty.as_decimal();
            let effective_duration_ms = duration_ms
                .unwrap_or_else(|| DEFAULT_LOCAL_TWAP_DURATION_SECS.saturating_mul(1_000));
            let max_distinct_slices = effective_duration_ms.min(u64::from(u32::MAX)) as u32;
            let effective_slices = (*slices).min(max_distinct_slices).max(1);
            let _ = plan_integer_step_slices(total_qty_dec, size_increment, effective_slices)
                .map_err(invalid)?;
            let budget_px =
                budget_price_for_market_or_limit(ctx.instrument, *side, ref_px, price_bound);
            let parent_notional = total_qty_dec * budget_px;
            Ok(PlannedSmartOrder {
                kind: SmartOrderKind::LocalTwap,
                instrument_id: ctx.instrument.id().to_string(),
                side: *side,
                reduce_only: *reduce_only,
                total_qty: total_qty_dec,
                size_increment,
                price_increment,
                price_bound: price_bound.map(|p| p.as_decimal()),
                duration_ms: Some(effective_duration_ms),
                slices: Some(*slices),
                irregular: false,
                seed: None,
                repeg_threshold_ticks: 1,
                parent_notional,
                budget_price: budget_px,
            })
        }
        _ => Err(CommandError::new(
            "unsupported_command",
            "Strategy trade is not a local smart order",
        )),
    }
}

fn parse_strategy_chase_target(raw: &str) -> Result<Expr, CommandError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 40 {
        return Err(invalid("Chase target price bound must be non-empty"));
    }
    let (sign, rest) = if let Some(after) = trimmed.strip_prefix('+') {
        (Some(UnaryOp::Positive), after)
    } else if let Some(after) = trimmed.strip_prefix('-') {
        (Some(UnaryOp::Negate), after)
    } else {
        (None, trimmed)
    };
    let (unit, num_str) = if let Some(s) = rest.strip_suffix("bps") {
        (Unit::BasisPoints, s)
    } else if let Some(s) = rest.strip_suffix("BPS") {
        (Unit::BasisPoints, s)
    } else if let Some(s) = rest.strip_suffix('%') {
        (Unit::Percent, s)
    } else {
        (Unit::Price, rest)
    };
    let parsed = Decimal::from_str_exact(num_str)
        .map_err(|_| invalid(format!("Invalid chase target {raw:?}")))?;
    if parsed < Decimal::ZERO {
        return Err(invalid(format!("Invalid chase target {raw:?}")));
    }
    let num_expr = Expr {
        unit,
        value: Expression::Number {
            decimal: num_str.to_owned(),
        },
    };
    match sign {
        Some(op) => {
            let signed = Expr {
                unit,
                value: Expression::Unary {
                    op,
                    operand: Box::new(num_expr),
                },
            };
            Ok(Expr {
                unit: Unit::Price,
                value: Expression::RelativePrice {
                    offset: Box::new(signed),
                },
            })
        }
        None => {
            if unit == Unit::Price && parsed <= Decimal::ZERO {
                return Err(invalid("Chase target price bound must be positive"));
            }
            Ok(num_expr)
        }
    }
}

/// Builds a [`SmartOrderParent`] and its conservative parent notional budget from a compiled
/// `Chase`, `Swarm`, or local `Twap` DSL command.
///
/// # Errors
///
/// Returns [`CommandError`] if any parameter, quote, quantity, price bound, or slice plan is invalid.
#[allow(clippy::too_many_arguments)]
pub fn build_smart_order_parent(
    command: &CompiledCommand,
    ctx: &PlanContext<'_>,
    parent_id: String,
    account_id: String,
    owner_epoch: u64,
    run_epoch: u64,
    now_ms: u64,
) -> Result<(SmartOrderParent, Decimal, Option<Decimal>), CommandError> {
    if command.edge || command.condition.is_some() {
        return Err(CommandError::new(
            "unsupported_command",
            "Conditional smart orders and edge routing are not enabled for execution",
        ));
    }

    let size_increment = ctx.instrument.size_increment().as_decimal();
    let price_increment = ctx.instrument.price_increment().as_decimal();
    let default_seed = derive_seed(&parent_id);

    match &command.action {
        Action::Chase {
            side,
            amount,
            risk,
            stop,
            target,
            deadline,
        } => {
            if !*risk && stop.is_some() {
                return Err(CommandError::new(
                    "unsupported_command",
                    "Non-risk `chase ... stop` is not supported; use `chase ... risk <amount> stop <price>` for risk-sized sizing or attach a separate stop order.",
                ));
            }
            let ref_px = reference_price_for_side(ctx, *side)?;
            let price_bound = resolve_chase_bound(ctx, *side, target, price_increment)?;
            let total_qty = if *risk {
                let stop_expr = stop
                    .as_ref()
                    .ok_or_else(|| invalid("Risk-sized chase requires a stop price"))?;
                let stop_px = resolve_price_expr(ctx.instrument, stop_expr, reference_mid(ctx))?;
                resolve_risk_qty(ctx.instrument, amount, ref_px, stop_px)?
            } else {
                resolve_qty(ctx, amount, price_bound, command.reduce_only)?
            };
            let deadline_ms = deadline
                .as_ref()
                .map(parse_positive_duration_ms)
                .transpose()?
                .map(|dur| now_ms.saturating_add(dur));

            let params = SmartOrderParams {
                parent_id,
                account_id,
                instrument_id: ctx.instrument.id().to_string(),
                side: *side,
                reduce_only: command.reduce_only,
                total_qty: total_qty.as_decimal(),
                size_increment,
                price_increment,
                deadline_ms,
                price_bound: Some(price_bound.as_decimal()),
                owner_epoch,
                run_epoch,
                seed: default_seed,
                now_ms,
            };
            let parent = SmartOrderParent::new_chase(params, 1).map_err(invalid)?;
            let budget_px = match side {
                OrderSide::Buy => price_bound.as_decimal(),
                OrderSide::Sell => ref_px.as_decimal().max(price_bound.as_decimal()),
            };
            let parent_notional = parent.total_qty * budget_px;
            Ok((parent, parent_notional, Some(budget_px)))
        }
        Action::Swarm {
            side,
            amount,
            slices,
            irregular,
            seed,
            duration,
            limit_price,
        } => {
            let total_slices = parse_slice_count(slices)?;
            let ref_px = reference_price_for_side(ctx, *side)?;
            let price_bound = limit_price
                .as_ref()
                .map(|expr| resolve_price_expr(ctx.instrument, expr, reference_mid(ctx)))
                .transpose()?;
            let sizing_px = price_bound.unwrap_or(ref_px);
            let total_qty = resolve_qty(ctx, amount, sizing_px, command.reduce_only)?;
            let duration_ms = match duration {
                Some(expr) => parse_nonnegative_duration_ms(expr)?,
                None => u64::from(total_slices.saturating_sub(1))
                    .saturating_mul(DEFAULT_SWARM_SLICE_INTERVAL_MS),
            };
            let effective_seed = seed.unwrap_or(default_seed);
            let params = SmartOrderParams {
                parent_id,
                account_id,
                instrument_id: ctx.instrument.id().to_string(),
                side: *side,
                reduce_only: command.reduce_only,
                total_qty: total_qty.as_decimal(),
                size_increment,
                price_increment,
                deadline_ms: None,
                price_bound: price_bound.map(|p| p.as_decimal()),
                owner_epoch,
                run_epoch,
                seed: effective_seed,
                now_ms,
            };
            let parent = SmartOrderParent::new_swarm(params, total_slices, duration_ms, *irregular)
                .map_err(invalid)?;
            let budget_px =
                budget_price_for_market_or_limit(ctx.instrument, *side, ref_px, price_bound);
            let parent_notional = parent.total_qty * budget_px;
            Ok((parent, parent_notional, Some(budget_px)))
        }
        Action::Twap {
            side,
            amount,
            slices,
            duration,
            limit_price,
        } => {
            let total_slices = parse_slice_count(slices)?;
            let ref_px = reference_price_for_side(ctx, *side)?;
            let price_bound = limit_price
                .as_ref()
                .map(|expr| resolve_price_expr(ctx.instrument, expr, reference_mid(ctx)))
                .transpose()?;
            let sizing_px = price_bound.unwrap_or(ref_px);
            let total_qty = resolve_qty(ctx, amount, sizing_px, command.reduce_only)?;
            let duration_ms = match duration {
                Some(expr) => parse_positive_duration_ms(expr)?,
                None => DEFAULT_LOCAL_TWAP_DURATION_SECS.saturating_mul(1_000),
            };
            let params = SmartOrderParams {
                parent_id,
                account_id,
                instrument_id: ctx.instrument.id().to_string(),
                side: *side,
                reduce_only: command.reduce_only,
                total_qty: total_qty.as_decimal(),
                size_increment,
                price_increment,
                deadline_ms: Some(now_ms.saturating_add(duration_ms)),
                price_bound: price_bound.map(|p| p.as_decimal()),
                owner_epoch,
                run_epoch,
                seed: default_seed,
                now_ms,
            };
            let parent = SmartOrderParent::new_local_twap(params, total_slices, duration_ms)
                .map_err(invalid)?;
            let budget_px =
                budget_price_for_market_or_limit(ctx.instrument, *side, ref_px, price_bound);
            let parent_notional = parent.total_qty * budget_px;
            Ok((parent, parent_notional, Some(budget_px)))
        }
        _ => Err(CommandError::new(
            "unsupported_command",
            "Action is not a local smart order",
        )),
    }
}

/// Converts a [`SmartOrderAction::SubmitChild`] into a standard Nautilus [`OrderAny`] + optional
/// venue params + exact child notional for `RiskAdmissionGate::allocate_child_from_parent`.
///
/// # Errors
///
/// Returns [`CommandError`] if `action` is not `SubmitChild` or price/qty quantization fails.
pub fn build_child_order(
    trader_id: TraderId,
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    action: &SmartOrderAction,
    quote: Option<QuoteTick>,
    ts_init: UnixNanos,
) -> Result<(OrderAny, Option<Params>, Decimal), CommandError> {
    let SmartOrderAction::SubmitChild {
        client_order_id,
        side,
        qty,
        order_type,
        reduce_only,
    } = action
    else {
        return Err(invalid("Expected SubmitChild action"));
    };

    let cid = ClientOrderId::from(client_order_id.as_str());
    let nautilus_qty = instrument
        .try_make_qty_from_decimal(*qty, Some(true))
        .map_err(invalid)?;
    if nautilus_qty.is_zero() {
        return Err(invalid(
            "Smart-order child quantity is zero at instrument step",
        ));
    }

    match order_type {
        ChildOrderType::Limit {
            price,
            time_in_force,
            post_only,
        } => {
            let nautilus_px = instrument
                .try_make_price_from_decimal(*price)
                .map_err(invalid)?;
            let tif = match time_in_force {
                ChildTimeInForce::Gtc => TimeInForce::Gtc,
                ChildTimeInForce::Ioc => TimeInForce::Ioc,
            };
            let order = OrderAny::Limit(LimitOrder::new(
                trader_id,
                strategy_id,
                instrument.id(),
                cid,
                *side,
                nautilus_qty,
                nautilus_px,
                tif,
                None,
                *post_only,
                *reduce_only,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UUID4::new(),
                ts_init,
            ));
            let notional = nautilus_qty.as_decimal() * nautilus_px.as_decimal();
            Ok((order, None, notional))
        }
        ChildOrderType::Market => {
            let ref_px = quote
                .map(|q| match side {
                    OrderSide::Buy => q.ask_price,
                    OrderSide::Sell => q.bid_price,
                })
                .filter(|p| p.is_positive())
                .ok_or_else(|| {
                    CommandError::new(
                        "market_data_unavailable",
                        format!("A fresh quote is unavailable for {}", instrument.id()),
                    )
                })?;
            let budget_px = budget_price_for_market_or_limit(instrument, *side, ref_px, None);
            let params = if *side == OrderSide::Buy {
                let mut cap_map = serde_json::Map::new();
                cap_map.insert(cid.to_string(), json!(budget_px.normalize().to_string()));
                let mut params_obj = serde_json::Map::new();
                params_obj.insert(
                    PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                    serde_json::Value::Object(cap_map),
                );
                serde_json::from_value::<Params>(serde_json::Value::Object(params_obj)).ok()
            } else {
                None
            };
            let order = OrderAny::Market(MarketOrder::new(
                trader_id,
                strategy_id,
                instrument.id(),
                cid,
                *side,
                nautilus_qty,
                TimeInForce::Ioc,
                UUID4::new(),
                ts_init,
                *reduce_only,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            ));
            let notional = nautilus_qty.as_decimal() * budget_px;
            Ok((order, params, notional))
        }
    }
}

fn budget_price_for_market_or_limit(
    instrument: &InstrumentAny,
    side: OrderSide,
    ref_px: Price,
    limit_bound: Option<Price>,
) -> Decimal {
    if let Some(bound) = limit_bound {
        return bound.as_decimal();
    }
    let ref_dec = ref_px.as_decimal();
    match side {
        OrderSide::Buy => velo_venues::derive_market_order_limit_price(
            ref_dec,
            true,
            instrument.price_precision(),
            velo_venues::DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
        )
        .max(ref_dec),
        OrderSide::Sell => ref_dec,
    }
}

fn reference_mid(ctx: &PlanContext<'_>) -> Option<Price> {
    ctx.quote
        .and_then(|q| {
            let mid = (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
            ctx.instrument.try_make_price_from_decimal(mid).ok()
        })
        .or(ctx.mark_price)
}

fn reference_price_for_side(ctx: &PlanContext<'_>, side: OrderSide) -> Result<Price, CommandError> {
    if let Some(q) = ctx.quote {
        let px = match side {
            OrderSide::Buy => q.ask_price,
            OrderSide::Sell => q.bid_price,
        };
        if px.is_positive() {
            return Ok(px);
        }
    }
    if let Some(mark) = ctx.mark_price
        && mark.is_positive()
    {
        return Ok(mark);
    }
    Err(CommandError::new(
        "market_data_unavailable",
        format!("A fresh quote is unavailable for {}", ctx.instrument.id()),
    ))
}

fn eval_signed_literal(expr: &Expr) -> Result<Decimal, CommandError> {
    match &expr.value {
        Expression::Number { decimal } => Decimal::from_str_exact(decimal).map_err(invalid),
        Expression::Unary {
            op: UnaryOp::Positive,
            operand,
        } => eval_signed_literal(operand),
        Expression::Unary {
            op: UnaryOp::Negate,
            operand,
        } => Ok(-eval_signed_literal(operand)?),
        _ => Err(invalid("Expected a literal numeric value")),
    }
}

fn resolve_price_expr(
    instrument: &InstrumentAny,
    expr: &Expr,
    reference: Option<Price>,
) -> Result<Price, CommandError> {
    let raw = match &expr.value {
        Expression::RelativePrice { offset } => {
            let base = reference
                .ok_or_else(|| {
                    CommandError::new(
                        "market_data_unavailable",
                        "Relative price requires a live quote",
                    )
                })?
                .as_decimal();
            let val = eval_signed_literal(offset)?;
            match offset.unit {
                Unit::Percent => base * (Decimal::ONE + val / Decimal::from(100)),
                Unit::BasisPoints => base * (Decimal::ONE + val / Decimal::from(10_000)),
                _ => base + val,
            }
        }
        _ => {
            let val = eval_signed_literal(expr)?;
            match expr.unit {
                Unit::Percent => {
                    let base = reference
                        .ok_or_else(|| {
                            CommandError::new(
                                "market_data_unavailable",
                                "Percentage price requires a live quote",
                            )
                        })?
                        .as_decimal();
                    base * (Decimal::ONE + val / Decimal::from(100))
                }
                Unit::BasisPoints => {
                    let base = reference
                        .ok_or_else(|| {
                            CommandError::new(
                                "market_data_unavailable",
                                "Basis-points price requires a live quote",
                            )
                        })?
                        .as_decimal();
                    base * (Decimal::ONE + val / Decimal::from(10_000))
                }
                _ => val,
            }
        }
    };
    if raw <= Decimal::ZERO {
        return Err(invalid("Price must be positive"));
    }
    instrument.try_make_price_from_decimal(raw).map_err(invalid)
}

fn resolve_chase_bound(
    ctx: &PlanContext<'_>,
    side: OrderSide,
    target: &Expr,
    price_increment: Decimal,
) -> Result<Price, CommandError> {
    let raw = match &target.value {
        Expression::RelativePrice { .. } => {
            resolve_price_expr(ctx.instrument, target, reference_mid(ctx))?.as_decimal()
        }
        _ => {
            let val = eval_signed_literal(target)?;
            match target.unit {
                Unit::Percent => {
                    let base = chase_anchor_price(ctx, side)?;
                    let frac = val / Decimal::from(100);
                    match side {
                        OrderSide::Buy => base * (Decimal::ONE + frac),
                        OrderSide::Sell => base * (Decimal::ONE - frac),
                    }
                }
                Unit::BasisPoints => {
                    let base = chase_anchor_price(ctx, side)?;
                    let frac = val / Decimal::from(10_000);
                    match side {
                        OrderSide::Buy => base * (Decimal::ONE + frac),
                        OrderSide::Sell => base * (Decimal::ONE - frac),
                    }
                }
                _ => val,
            }
        }
    };
    if raw <= Decimal::ZERO {
        return Err(invalid("Chase target price bound must be positive"));
    }
    let snapped = match side {
        OrderSide::Buy => floor_to_tick(raw, price_increment),
        OrderSide::Sell => ceil_to_tick(raw, price_increment),
    };
    if snapped <= Decimal::ZERO {
        return Err(invalid("Chase target price bound must be positive"));
    }
    ctx.instrument
        .try_make_price_from_decimal(snapped)
        .map_err(invalid)
}

fn chase_anchor_price(ctx: &PlanContext<'_>, side: OrderSide) -> Result<Decimal, CommandError> {
    if let Some(q) = ctx.quote {
        let px = match side {
            OrderSide::Buy => q.bid_price,
            OrderSide::Sell => q.ask_price,
        };
        if px.is_positive() {
            return Ok(px.as_decimal());
        }
    }
    if let Some(mark) = ctx.mark_price
        && mark.is_positive()
    {
        return Ok(mark.as_decimal());
    }
    Err(CommandError::new(
        "market_data_unavailable",
        format!("A fresh quote is unavailable for {}", ctx.instrument.id()),
    ))
}

fn resolve_qty(
    ctx: &PlanContext<'_>,
    expr: &Expr,
    price: Price,
    reduce_only: bool,
) -> Result<Quantity, CommandError> {
    let lit = expr
        .literal()
        .ok_or_else(|| invalid("Smart-order amount must be a literal value"))?;
    let val = Decimal::from_str_exact(lit).map_err(invalid)?;
    if val <= Decimal::ZERO {
        return Err(invalid("Smart-order amount must be positive"));
    }
    let raw_qty = match expr.unit {
        Unit::Percent => {
            if val > Decimal::from(100) {
                return Err(invalid("Percentage size must be between 0% and 100%"));
            }
            let frac = val / Decimal::from(100);
            if reduce_only {
                let (_, pos_size) = ctx.open_position_qty.ok_or_else(|| {
                    CommandError::new(
                        "no_open_position",
                        "Percentage reduce-only smart order requires an open position",
                    )
                })?;
                pos_size * frac
            } else {
                let avail = ctx.available_quote_balance.ok_or_else(|| {
                    CommandError::new(
                        "account_not_configured",
                        "Percentage sizing requires an available account balance",
                    )
                })?;
                (avail * frac) / price.as_decimal()
            }
        }
        Unit::QuoteAmount => {
            let money =
                Money::from_decimal_exact(val, ctx.instrument.quote_currency()).map_err(invalid)?;
            money.as_decimal() / price.as_decimal()
        }
        Unit::Quantity | Unit::Scalar | Unit::Unspecified => val,
        _ => return Err(invalid("Unsupported smart-order amount unit")),
    };
    let qty = ctx
        .instrument
        .try_make_qty_from_decimal(raw_qty, Some(true))
        .map_err(invalid)?;
    if qty.is_zero() {
        return Err(invalid(
            "Quantity must be positive at the instrument step size",
        ));
    }
    Ok(qty)
}

fn resolve_risk_qty(
    instrument: &InstrumentAny,
    risk_amount: &Expr,
    entry_price: Price,
    stop_price: Price,
) -> Result<Quantity, CommandError> {
    let lit = risk_amount
        .literal()
        .ok_or_else(|| invalid("Risk amount must be a literal value"))?;
    let risk_usd = Decimal::from_str_exact(lit).map_err(invalid)?;
    if risk_usd <= Decimal::ZERO {
        return Err(invalid("Risk amount must be positive"));
    }
    let distance = (entry_price.as_decimal() - stop_price.as_decimal()).abs();
    if distance.is_zero() {
        return Err(invalid("Risk stop price must differ from entry price"));
    }
    let raw_qty = risk_usd / distance;
    let qty = instrument
        .try_make_qty_from_decimal(raw_qty, Some(true))
        .map_err(invalid)?;
    if qty.is_zero() {
        return Err(invalid("Risk-sized quantity is below minimum step size"));
    }
    Ok(qty)
}

fn parse_slice_count(expr: &Expr) -> Result<u32, CommandError> {
    let lit = expr
        .literal()
        .ok_or_else(|| invalid("Slice count must be a positive whole integer"))?;
    let val = Decimal::from_str_exact(lit).map_err(invalid)?;
    if !val.fract().is_zero() || val <= Decimal::ZERO {
        return Err(invalid("Slice count must be a positive whole integer"));
    }
    let slices = val
        .to_u32()
        .filter(|&s| (1..=MAX_SMART_ORDER_SLICES).contains(&s))
        .ok_or_else(|| {
            invalid(format!(
                "Slice count must be between 1 and {MAX_SMART_ORDER_SLICES}"
            ))
        })?;
    Ok(slices)
}

fn parse_positive_duration_ms(expr: &Expr) -> Result<u64, CommandError> {
    let lit = expr
        .literal()
        .ok_or_else(|| invalid("Duration must be a positive number of seconds"))?;
    let secs = Decimal::from_str_exact(lit).map_err(invalid)?;
    if secs <= Decimal::ZERO {
        return Err(invalid("Duration must be positive"));
    }
    let ms = (secs * Decimal::from(1_000))
        .round()
        .to_u64()
        .filter(|&v| v > 0)
        .ok_or_else(|| invalid("Duration exceeds supported range"))?;
    Ok(ms)
}

fn parse_nonnegative_duration_ms(expr: &Expr) -> Result<u64, CommandError> {
    let lit = expr
        .literal()
        .ok_or_else(|| invalid("Duration must be a nonnegative number of seconds"))?;
    let secs = Decimal::from_str_exact(lit).map_err(invalid)?;
    if secs < Decimal::ZERO {
        return Err(invalid("Duration must be nonnegative"));
    }
    let ms = (secs * Decimal::from(1_000))
        .round()
        .to_u64()
        .ok_or_else(|| invalid("Duration exceeds supported range"))?;
    Ok(ms)
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::InstrumentId,
        instruments::CryptoPerpetual,
        types::{Currency, Price, Quantity},
    };
    use velo_command::dsl::compile;

    use super::*;

    fn btc_instrument() -> InstrumentAny {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::build_checked(
                id,
                id.symbol,
                Currency::BTC(),
                Currency::USDC(),
                Currency::USDC(),
                false,
                2,
                4,
                Price::from("0.01"),
                Quantity::from("0.0001"),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UnixNanos::from(1u64),
                UnixNanos::from(1u64),
            )
            .unwrap(),
        )
    }

    #[test]
    fn non_risk_chase_with_stop_is_rejected_fail_closed() {
        let inst = btc_instrument();
        let quote = QuoteTick::new(
            inst.id(),
            Price::from("50000.00"),
            Price::from("50001.00"),
            Quantity::from("5.0000"),
            Quantity::from("5.0000"),
            UnixNanos::from(10u64),
            UnixNanos::from(10u64),
        );
        let plan_ctx = PlanContext {
            trader_id: TraderId::from("TRADER-1"),
            strategy_id: StrategyId::from("VELO-MANUAL-001"),
            instrument: &inst,
            quote: Some(quote),
            mark_price: None,
            available_quote_balance: Some(Decimal::from(100_000)),
            open_position_qty: None,
            ts_init: UnixNanos::from(10u64),
        };

        // Non-risk `chase ... stop` MUST reject fail-closed rather than silently dropping `stop`.
        let bad = compile("chase buy 0.01 stop 49000 to 50050 for BTC").unwrap();
        let err = build_smart_order_parent(
            &bad,
            &plan_ctx,
            "ALGO-BAD-STOP".into(),
            "HYPERLIQUID-001".into(),
            1,
            1,
            1_000,
        )
        .unwrap_err();
        assert_eq!(err.code, "unsupported_command");

        // Risk-sized `chase ... risk ... stop` remains supported cleanly.
        let good = compile("chase buy risk 100$ stop 49000 to 50050 for BTC").unwrap();
        let (parent, _, _) = build_smart_order_parent(
            &good,
            &plan_ctx,
            "ALGO-GOOD-RISK".into(),
            "HYPERLIQUID-001".into(),
            1,
            1,
            1_000,
        )
        .unwrap();
        assert!(parent.total_qty > Decimal::ZERO);
    }

    #[test]
    fn build_child_market_buy_emits_cid_keyed_limit_price_cap_object() {
        let inst = btc_instrument();
        let quote = QuoteTick::new(
            inst.id(),
            Price::from("50000.00"),
            Price::from("50001.00"),
            Quantity::from("5.0000"),
            Quantity::from("5.0000"),
            UnixNanos::from(10u64),
            UnixNanos::from(10u64),
        );
        let action = SmartOrderAction::SubmitChild {
            client_order_id: "VELO-ALGO-CAP-S0-A0".into(),
            side: OrderSide::Buy,
            qty: Decimal::from_str_exact("0.0100").unwrap(),
            order_type: ChildOrderType::Market,
            reduce_only: false,
        };
        let (order, params, notional) = build_child_order(
            TraderId::from("TRADER-1"),
            StrategyId::from("VELO-MANUAL-001"),
            &inst,
            &action,
            Some(quote),
            UnixNanos::from(10u64),
        )
        .unwrap();
        let expected_cap =
            budget_price_for_market_or_limit(&inst, OrderSide::Buy, quote.ask_price, None)
                .normalize();
        assert_eq!(
            notional,
            Decimal::from_str_exact("0.0100").unwrap() * expected_cap
        );

        let params = params.expect("market buy must carry Params with limit price cap");
        let cap_obj = params
            .get(PARAMS_ORDER_LIMIT_PRICE_CAP)
            .and_then(|v| v.as_object())
            .expect("PARAMS_ORDER_LIMIT_PRICE_CAP must be a CID-keyed JSON object");
        let parsed = cap_obj
            .get(nautilus_model::orders::Order::client_order_id(&order).as_str())
            .and_then(|v| v.as_str())
            .and_then(|s| Decimal::from_str_exact(s).ok())
            .expect("CID entry must parse as exact positive Decimal");
        assert_eq!(parsed, expected_cap);
    }
}
