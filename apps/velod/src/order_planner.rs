//! Venue-agnostic order planner translating Velo DSL actions into standard Nautilus orders.
//!
//! Produces standard `OrderAny` / `Vec<OrderAny>` + `Option<Params>` + `Vec<ProposedRiskOrder>`
//! without any exchange-specific dependencies.

use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::QuoteTick,
    enums::{
        ContingencyType, OrderSide, TimeInForce, TrailingOffsetType, TriggerType,
    },
    identifiers::{ClientOrderId, OrderListId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::{
        LimitIfTouchedOrder, LimitOrder, MarketIfTouchedOrder, MarketOrder, Order, OrderAny,
        StopLimitOrder, StopMarketOrder, TrailingStopMarketOrder,
    },
    types::{Money, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde_json::json;
use velo_command::{
    dsl::{Action, CompiledCommand, Expr, Expression, Unit},
    protocol::CommandError,
    strategy::{MAX_STRATEGY_BATCH_ORDERS, StrategyBatchOrder, StrategyTimeInForce},
};
use velo_venues::{
    PARAMS_CLOSE_POSITION, PARAMS_GROUPING, PARAMS_ORDER_LIMIT_PRICE_CAP,
    PARAMS_ORDER_SLIPPAGE_BPS, PARAMS_TRAILING_RETRACEMENT_PCT, PARAMS_TRAILING_RETRACEMENT_PX,
};

use crate::risk_gate::ProposedRiskOrder;

fn invalid(error: impl std::fmt::Display) -> CommandError {
    CommandError::new("invalid_input", error.to_string())
}

/// Maximum number of ladder slices permitted in a single `scale` order.
pub const MAX_SCALE_ORDERS: usize = 20;

/// Maximum number of independent legs permitted in a single batch `SubmitOrderList`.
pub const MAX_BATCH_ORDERS: usize = MAX_STRATEGY_BATCH_ORDERS;

/// Context supplied to [`OrderPlanner`] for evaluating sizes and prices.
#[derive(Clone, Debug)]
pub struct PlanContext<'a> {
    pub trader_id: TraderId,
    pub strategy_id: StrategyId,
    pub instrument: &'a InstrumentAny,
    pub quote: Option<QuoteTick>,
    pub mark_price: Option<Price>,
    pub available_quote_balance: Option<Decimal>,
    pub open_position_qty: Option<(OrderSide, Decimal)>,
    pub ts_init: UnixNanos,
}

/// Output of [`OrderPlanner::plan`]: either a single order or an atomic order list.
#[derive(Clone, Debug)]
pub enum PlannedSubmission {
    Single {
        order: OrderAny,
        params: Option<Params>,
        risk: Vec<ProposedRiskOrder>,
    },
    List {
        orders: Vec<OrderAny>,
        params: Option<Params>,
        risk: Vec<ProposedRiskOrder>,
    },
}

/// Stateless venue-agnostic planner converting DSL [`CompiledCommand`]s into Nautilus orders.
pub struct OrderPlanner;

impl OrderPlanner {
    /// Plans a tradeable DSL command into standard Nautilus [`OrderAny`] submission(s).
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] if any size, price, trigger, or modifier is invalid.
    pub fn plan(
        command: &CompiledCommand,
        ctx: &PlanContext<'_>,
    ) -> Result<PlannedSubmission, CommandError> {
        if command.edge || command.condition.is_some() {
            return Err(CommandError::new(
                "unsupported_command",
                "Conditional orders and edge routing are not enabled for live execution",
            ));
        }

        match &command.action {
            Action::Market {
                side,
                amount,
                risk,
                stop,
                slippage_bps,
                sl,
                tp,
            } => Self::plan_market(
                ctx,
                *side,
                amount,
                *risk,
                stop.as_ref(),
                *slippage_bps,
                sl.as_ref(),
                tp.as_ref(),
                command.reduce_only,
            ),
            Action::Limit {
                side,
                amount,
                price,
                time_in_force,
                post_only,
                sl,
                tp,
            } => Self::plan_limit(
                ctx,
                *side,
                amount,
                price,
                *time_in_force,
                *post_only,
                sl.as_ref(),
                tp.as_ref(),
                command.reduce_only,
            ),
            Action::Stop {
                side,
                amount,
                price,
                limit_price,
            } => Self::plan_trigger(
                ctx,
                *side,
                amount.as_ref(),
                price,
                limit_price.as_ref(),
                true,
                command.reduce_only,
            ),
            Action::Take {
                side,
                amount,
                price,
                limit_price,
            } => Self::plan_trigger(
                ctx,
                *side,
                Some(amount),
                price,
                limit_price.as_ref(),
                false,
                command.reduce_only,
            ),
            Action::Protect { amount, stop, take } => {
                Self::plan_protect(ctx, amount.as_ref(), stop, take)
            }
            Action::Scale {
                side,
                amount,
                slices,
                from,
                to,
                cubic,
            } => Self::plan_scale(
                ctx,
                *side,
                amount,
                slices,
                from,
                to,
                cubic.as_ref(),
                command.reduce_only,
            ),
            Action::TrailingStop {
                side,
                amount,
                retracement,
                activation_price,
            } => Self::plan_trailing_stop(
                ctx,
                *side,
                amount,
                retracement,
                activation_price.as_ref(),
                command.reduce_only,
            ),
            Action::Close { amount } => Self::plan_close(ctx, amount.as_ref()),
            _ => Err(CommandError::new(
                "unsupported_command",
                "Action is not a standard order submission",
            )),
        }
    }

    /// Plans a heterogeneous batch of independent strategy orders into a single atomic
    /// Nautilus `OrderList` (`SubmitOrderList` with `grouping = "na"`).
    ///
    /// Every leg shares one `OrderListId` with no contingency links so Hyperliquid packs
    /// all legs into a single WS `order` action (consuming 1 message rate-limit token).
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] if the batch is empty, exceeds [`MAX_BATCH_ORDERS`], or any
    /// leg has invalid price, trigger, or quantity parameters.
    pub fn plan_batch(
        legs: &[StrategyBatchOrder],
        ctx: &PlanContext<'_>,
    ) -> Result<PlannedSubmission, CommandError> {
        if legs.is_empty() || legs.len() > MAX_BATCH_ORDERS {
            return Err(invalid(format!(
                "Batch order requires between 1 and {MAX_BATCH_ORDERS} legs, got {}",
                legs.len()
            )));
        }

        let order_list_id = OrderListId::from(format!("OL-BATCH-{}", UUID4::new()).as_str());
        let mut orders = Vec::with_capacity(legs.len());
        let mut risk = Vec::with_capacity(legs.len());
        let mut slippage_by_cid = serde_json::Map::new();
        let mut limit_price_cap_by_cid = serde_json::Map::new();

        for leg in legs {
            match leg {
                StrategyBatchOrder::Limit {
                    side,
                    amount,
                    price,
                    tif,
                    reduce_only,
                } => {
                    let price_expr = parse_literal_expr(price)?;
                    let amount_expr = parse_literal_expr(amount)?;
                    let ref_px = reference_mid_price(ctx);
                    let resolved_px = resolve_price(ctx.instrument, &price_expr, ref_px)?;
                    let qty = resolve_quantity(ctx, &amount_expr, resolved_px, *reduce_only)?;
                    let (order_tif, post_only) = match tif {
                        Some(StrategyTimeInForce::Ioc) => (TimeInForce::Ioc, false),
                        Some(StrategyTimeInForce::Alo) => (TimeInForce::Gtc, true),
                        Some(StrategyTimeInForce::Gtc) | None => (TimeInForce::Gtc, false),
                    };
                    let cid = next_client_order_id("BLT");
                    orders.push(OrderAny::Limit(LimitOrder::new(
                        ctx.trader_id,
                        ctx.strategy_id,
                        ctx.instrument.id(),
                        cid,
                        *side,
                        qty,
                        resolved_px,
                        order_tif,
                        None,
                        post_only,
                        *reduce_only,
                        false,
                        None,
                        None,
                        None,
                        None,
                        Some(order_list_id),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        UUID4::new(),
                        ctx.ts_init,
                    )));
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        reduce_only: *reduce_only,
                        notional: Some(order_notional(qty, resolved_px)),
                    });
                }
                StrategyBatchOrder::Market {
                    side,
                    amount,
                    slippage_bps: leg_slippage,
                    reduce_only,
                } => {
                    validate_slippage_bps(*leg_slippage)?;
                    let amount_expr = parse_literal_expr(amount)?;
                    let ref_price = reference_market_price(ctx, *side)?;
                    let qty = resolve_quantity(ctx, &amount_expr, ref_price, *reduce_only)?;
                    let cid = next_client_order_id("BMK");
                    if let Some(bps) = leg_slippage {
                        slippage_by_cid.insert(cid.to_string(), json!(*bps));
                    }
                    let (budget_notional, buy_cap) = market_budget_notional_and_cap(
                        ctx.instrument,
                        *side,
                        qty,
                        ref_price,
                        *leg_slippage,
                    );
                    if let Some(cap) = buy_cap {
                        limit_price_cap_by_cid.insert(cid.to_string(), json!(cap.to_string()));
                    }
                    orders.push(OrderAny::Market(MarketOrder::new(
                        ctx.trader_id,
                        ctx.strategy_id,
                        ctx.instrument.id(),
                        cid,
                        *side,
                        qty,
                        TimeInForce::Ioc,
                        UUID4::new(),
                        ctx.ts_init,
                        *reduce_only,
                        false,
                        None,
                        Some(order_list_id),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                    )));
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        reduce_only: *reduce_only,
                        notional: Some(budget_notional),
                    });
                }
                StrategyBatchOrder::Stop {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                } => {
                    if amount.trim().is_empty() {
                        return Err(CommandError::new(
                            "invalid_order",
                            "Batch stop order requires an explicit amount; use single ctx.trade.stop without amount for dynamic whole-position stops",
                        ));
                    }
                    let trigger_expr = parse_literal_expr(trigger)?;
                    let limit_expr = limit_price
                        .as_deref()
                        .map(parse_literal_expr)
                        .transpose()?;
                    let amount_expr = parse_literal_expr(amount)?;
                    let ref_px = reference_mid_price(ctx);
                    let trigger_px = resolve_price(ctx.instrument, &trigger_expr, ref_px)?;
                    let limit_px = limit_expr
                        .as_ref()
                        .map(|e| resolve_price(ctx.instrument, e, Some(trigger_px)))
                        .transpose()?;
                    let qty = resolve_quantity(ctx, &amount_expr, trigger_px, *reduce_only)?;
                    let effective_reduce_only = *reduce_only;
                    let cid = next_client_order_id("BST");
                    let order = match limit_px {
                        None => OrderAny::StopMarket(StopMarketOrder::new(
                            ctx.trader_id,
                            ctx.strategy_id,
                            ctx.instrument.id(),
                            cid,
                            *side,
                            qty,
                            trigger_px,
                            TriggerType::MarkPrice,
                            TimeInForce::Gtc,
                            None,
                            effective_reduce_only,
                            false,
                            None,
                            None,
                            None,
                            None,
                            Some(order_list_id),
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            UUID4::new(),
                            ctx.ts_init,
                        )),
                        Some(lpx) => OrderAny::StopLimit(StopLimitOrder::new(
                            ctx.trader_id,
                            ctx.strategy_id,
                            ctx.instrument.id(),
                            cid,
                            *side,
                            qty,
                            lpx,
                            trigger_px,
                            TriggerType::MarkPrice,
                            TimeInForce::Gtc,
                            None,
                            false,
                            effective_reduce_only,
                            false,
                            None,
                            None,
                            None,
                            None,
                            Some(order_list_id),
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            UUID4::new(),
                            ctx.ts_init,
                        )),
                    };
                    orders.push(order);
                    let stop_notional = match limit_px {
                        Some(lpx) => order_notional(qty, lpx),
                        None => {
                            let (notional, buy_cap) = market_budget_notional_and_cap(
                                ctx.instrument,
                                *side,
                                qty,
                                trigger_px,
                                None,
                            );
                            if let Some(cap) = buy_cap {
                                limit_price_cap_by_cid
                                    .insert(cid.to_string(), json!(cap.to_string()));
                            }
                            notional
                        }
                    };
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        reduce_only: effective_reduce_only,
                        notional: Some(stop_notional),
                    });
                }
                StrategyBatchOrder::Take {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                } => {
                    let trigger_expr = parse_literal_expr(trigger)?;
                    let limit_expr = limit_price
                        .as_deref()
                        .map(parse_literal_expr)
                        .transpose()?;
                    let amount_expr = parse_literal_expr(amount)?;
                    let ref_px = reference_mid_price(ctx);
                    let trigger_px = resolve_price(ctx.instrument, &trigger_expr, ref_px)?;
                    let limit_px = limit_expr
                        .as_ref()
                        .map(|e| resolve_price(ctx.instrument, e, Some(trigger_px)))
                        .transpose()?;
                    let qty = resolve_quantity(ctx, &amount_expr, trigger_px, *reduce_only)?;
                    let cid = next_client_order_id("BTP");
                    let order = match limit_px {
                        None => OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
                            ctx.trader_id,
                            ctx.strategy_id,
                            ctx.instrument.id(),
                            cid,
                            *side,
                            qty,
                            trigger_px,
                            TriggerType::MarkPrice,
                            TimeInForce::Gtc,
                            None,
                            *reduce_only,
                            false,
                            None,
                            None,
                            None,
                            Some(order_list_id),
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            UUID4::new(),
                            ctx.ts_init,
                        )),
                        Some(lpx) => OrderAny::LimitIfTouched(LimitIfTouchedOrder::new(
                            ctx.trader_id,
                            ctx.strategy_id,
                            ctx.instrument.id(),
                            cid,
                            *side,
                            qty,
                            lpx,
                            trigger_px,
                            TriggerType::MarkPrice,
                            TimeInForce::Gtc,
                            None,
                            false,
                            *reduce_only,
                            false,
                            None,
                            None,
                            None,
                            None,
                            Some(order_list_id),
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            UUID4::new(),
                            ctx.ts_init,
                        )),
                    };
                    orders.push(order);
                    let take_notional = match limit_px {
                        Some(lpx) => order_notional(qty, lpx),
                        None => {
                            let (notional, buy_cap) = market_budget_notional_and_cap(
                                ctx.instrument,
                                *side,
                                qty,
                                trigger_px,
                                None,
                            );
                            if let Some(cap) = buy_cap {
                                limit_price_cap_by_cid
                                    .insert(cid.to_string(), json!(cap.to_string()));
                            }
                            notional
                        }
                    };
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        reduce_only: *reduce_only,
                        notional: Some(take_notional),
                    });
                }
            }
        }

        let mut params_obj = serde_json::Map::new();
        params_obj.insert(PARAMS_GROUPING.to_owned(), json!("na"));
        if !slippage_by_cid.is_empty() {
            params_obj.insert(
                PARAMS_ORDER_SLIPPAGE_BPS.to_owned(),
                serde_json::Value::Object(slippage_by_cid),
            );
        }
        if !limit_price_cap_by_cid.is_empty() {
            params_obj.insert(
                PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                serde_json::Value::Object(limit_price_cap_by_cid),
            );
        }
        let params: Params = serde_json::from_value(serde_json::Value::Object(params_obj)).unwrap();

        Ok(PlannedSubmission::List {
            orders,
            params: Some(params),
            risk,
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn plan_market(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: &Expr,
        is_risk: bool,
        risk_stop: Option<&Expr>,
        slippage_bps: Option<u32>,
        sl: Option<&Expr>,
        tp: Option<&Expr>,
        reduce_only: bool,
    ) -> Result<PlannedSubmission, CommandError> {
        validate_slippage_bps(slippage_bps)?;
        let ref_price = reference_market_price(ctx, side)?;
        let qty = if is_risk {
            let stop_expr = risk_stop.ok_or_else(|| invalid("Risk sizing requires a stop price"))?;
            let stop_px = resolve_price(ctx.instrument, stop_expr, Some(ref_price))?;
            resolve_risk_quantity(ctx.instrument, amount, ref_price, stop_px)?
        } else {
            resolve_quantity(ctx, amount, ref_price, reduce_only)?
        };

        let entry_cid = next_client_order_id("MKT");
        let (budget_notional, buy_cap) = market_budget_notional_and_cap(
            ctx.instrument,
            side,
            qty,
            ref_price,
            slippage_bps,
        );
        let mut params_obj = serde_json::Map::new();
        if let Some(bps) = slippage_bps {
            params_obj.insert("market_order_slippage_bps".to_owned(), json!(bps));
        }
        if let Some(cap) = buy_cap {
            let mut cap_map = serde_json::Map::new();
            cap_map.insert(entry_cid.to_string(), json!(cap.to_string()));
            params_obj.insert(
                PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                serde_json::Value::Object(cap_map),
            );
        }
        let params = if params_obj.is_empty() {
            None
        } else {
            Some(serde_json::from_value(serde_json::Value::Object(params_obj)).unwrap())
        };

        if sl.is_some() || tp.is_some() {
            let mut submission = Self::build_bracket(
                ctx,
                side,
                qty,
                ref_price,
                |order_list_id, linked| {
                    OrderAny::Market(MarketOrder::new(
                        ctx.trader_id,
                        ctx.strategy_id,
                        ctx.instrument.id(),
                        entry_cid,
                        side,
                        qty,
                        TimeInForce::Ioc,
                        UUID4::new(),
                        ctx.ts_init,
                        reduce_only,
                        false,
                        Some(ContingencyType::Oto),
                        Some(order_list_id),
                        Some(linked),
                        None,
                        None,
                        None,
                        None,
                        None,
                    ))
                },
                sl,
                tp,
                params,
            )?;
            if let PlannedSubmission::List { ref mut risk, .. } = submission
                && let Some(entry_risk) = risk.first_mut()
            {
                entry_risk.notional = Some(budget_notional);
            }
            return Ok(submission);
        }

        let order = OrderAny::Market(MarketOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            entry_cid,
            side,
            qty,
            TimeInForce::Ioc,
            UUID4::new(),
            ctx.ts_init,
            reduce_only,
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
        let risk = vec![ProposedRiskOrder {
            client_order_id: entry_cid,
            instrument_id: ctx.instrument.id(),
            reduce_only,
            notional: Some(budget_notional),
        }];
        Ok(PlannedSubmission::Single {
            order,
            params,
            risk,
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn plan_limit(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: &Expr,
        price_expr: &Expr,
        time_in_force: Option<TimeInForce>,
        post_only: bool,
        sl: Option<&Expr>,
        tp: Option<&Expr>,
        reduce_only: bool,
    ) -> Result<PlannedSubmission, CommandError> {
        let ref_px = reference_mid_price(ctx);
        let price = resolve_price(ctx.instrument, price_expr, ref_px)?;
        let qty = resolve_quantity(ctx, amount, price, reduce_only)?;
        let tif = time_in_force.unwrap_or(TimeInForce::Gtc);
        let entry_cid = next_client_order_id("LMT");

        if sl.is_some() || tp.is_some() {
            return Self::build_bracket(
                ctx,
                side,
                qty,
                price,
                |order_list_id, linked| {
                    OrderAny::Limit(LimitOrder::new(
                        ctx.trader_id,
                        ctx.strategy_id,
                        ctx.instrument.id(),
                        entry_cid,
                        side,
                        qty,
                        price,
                        tif,
                        None,
                        post_only,
                        reduce_only,
                        false,
                        None,
                        None,
                        None,
                        Some(ContingencyType::Oto),
                        Some(order_list_id),
                        Some(linked),
                        None,
                        None,
                        None,
                        None,
                        None,
                        UUID4::new(),
                        ctx.ts_init,
                    ))
                },
                sl,
                tp,
                None,
            );
        }

        let order = OrderAny::Limit(LimitOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            entry_cid,
            side,
            qty,
            price,
            tif,
            None,
            post_only,
            reduce_only,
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
            ctx.ts_init,
        ));
        let risk = vec![ProposedRiskOrder {
            client_order_id: entry_cid,
            instrument_id: ctx.instrument.id(),
            reduce_only,
            notional: Some(order_notional(qty, price)),
        }];
        Ok(PlannedSubmission::Single {
            order,
            params: None,
            risk,
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn build_bracket(
        ctx: &PlanContext<'_>,
        entry_side: OrderSide,
        qty: Quantity,
        entry_price: Price,
        build_parent: impl FnOnce(OrderListId, Vec<ClientOrderId>) -> OrderAny,
        sl: Option<&Expr>,
        tp: Option<&Expr>,
        params: Option<Params>,
    ) -> Result<PlannedSubmission, CommandError> {
        let exit_side = opposite_side(entry_side);
        let order_list_id = OrderListId::from(format!("OL-{}", UUID4::new()).as_str());
        let mut child_cids = Vec::new();
        let sl_cid = sl.map(|_| {
            let cid = next_client_order_id("SL");
            child_cids.push(cid);
            cid
        });
        let tp_cid = tp.map(|_| {
            let cid = next_client_order_id("TP");
            child_cids.push(cid);
            cid
        });

        let parent = build_parent(order_list_id, child_cids.clone());
        let parent_cid = parent.client_order_id();
        let parent_reduce_only = parent.is_reduce_only();

        let mut orders = vec![parent];

        if let (Some(sl_expr), Some(cid)) = (sl, sl_cid) {
            let trigger_px = resolve_offset_price(ctx.instrument, sl_expr, entry_price, entry_side, false)?;
            let linked = tp_cid.map(|other| vec![other]);
            let contingency = if tp_cid.is_some() {
                Some(ContingencyType::Oco)
            } else {
                None
            };
            orders.push(OrderAny::StopMarket(StopMarketOrder::new(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                exit_side,
                qty,
                trigger_px,
                TriggerType::MarkPrice,
                TimeInForce::Gtc,
                None,
                true,
                false,
                None,
                None,
                None,
                contingency,
                Some(order_list_id),
                linked,
                Some(parent_cid),
                None,
                None,
                None,
                None,
                UUID4::new(),
                ctx.ts_init,
            )));
        }

        if let (Some(tp_expr), Some(cid)) = (tp, tp_cid) {
            let trigger_px = resolve_offset_price(ctx.instrument, tp_expr, entry_price, entry_side, true)?;
            let linked = sl_cid.map(|other| vec![other]);
            let contingency = if sl_cid.is_some() {
                Some(ContingencyType::Oco)
            } else {
                None
            };
            orders.push(OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                exit_side,
                qty,
                trigger_px,
                TriggerType::MarkPrice,
                TimeInForce::Gtc,
                None,
                true,
                false,
                None,
                None,
                contingency,
                Some(order_list_id),
                linked,
                Some(parent_cid),
                None,
                None,
                None,
                None,
                UUID4::new(),
                ctx.ts_init,
            )));
        }

        let risk = vec![ProposedRiskOrder {
            client_order_id: parent_cid,
            instrument_id: ctx.instrument.id(),
            reduce_only: parent_reduce_only,
            notional: Some(order_notional(qty, entry_price)),
        }];

        Ok(PlannedSubmission::List {
            orders,
            params,
            risk,
        })
    }

    fn plan_trigger(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: Option<&Expr>,
        trigger_expr: &Expr,
        limit_expr: Option<&Expr>,
        is_stop: bool,
        reduce_only: bool,
    ) -> Result<PlannedSubmission, CommandError> {
        let ref_px = reference_mid_price(ctx);
        let trigger_px = resolve_price(ctx.instrument, trigger_expr, ref_px)?;
        let limit_px = limit_expr
            .map(|e| resolve_price(ctx.instrument, e, Some(trigger_px)))
            .transpose()?;

        let (qty, close_position) = match amount {
            Some(expr) => (resolve_quantity(ctx, expr, trigger_px, reduce_only)?, false),
            None => {
                // Whole-position dynamic stop (`stop sell at 45000` with no size) -> close_position = true
                let pos_qty = ctx
                    .open_position_qty
                    .map(|(_, q)| q)
                    .filter(|q| *q > Decimal::ZERO)
                    .unwrap_or_else(|| ctx.instrument.size_increment().as_decimal());
                let q = ctx
                    .instrument
                    .try_make_qty_from_decimal(pos_qty, Some(true))
                    .map_err(invalid)?;
                (q, true)
            }
        };

        let effective_reduce_only = reduce_only || close_position;
        let cid = next_client_order_id(if is_stop { "STP" } else { "TP" });

        let order = match (is_stop, limit_px) {
            (true, None) => OrderAny::StopMarket(StopMarketOrder::new(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                side,
                qty,
                trigger_px,
                TriggerType::MarkPrice,
                TimeInForce::Gtc,
                None,
                effective_reduce_only,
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
                ctx.ts_init,
            )),
            (true, Some(limit_px)) => OrderAny::StopLimit(StopLimitOrder::new(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                side,
                qty,
                limit_px,
                trigger_px,
                TriggerType::MarkPrice,
                TimeInForce::Gtc,
                None,
                false,
                effective_reduce_only,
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
                ctx.ts_init,
            )),
            (false, None) => OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                side,
                qty,
                trigger_px,
                TriggerType::MarkPrice,
                TimeInForce::Gtc,
                None,
                effective_reduce_only,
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
                UUID4::new(),
                ctx.ts_init,
            )),
            (false, Some(limit_px)) => OrderAny::LimitIfTouched(LimitIfTouchedOrder::new(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                side,
                qty,
                limit_px,
                trigger_px,
                TriggerType::MarkPrice,
                TimeInForce::Gtc,
                None,
                false,
                effective_reduce_only,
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
                ctx.ts_init,
            )),
        };

        let (budget_notional, buy_cap) = match limit_px {
            Some(lpx) => (order_notional(qty, lpx), None),
            None => market_budget_notional_and_cap(ctx.instrument, side, qty, trigger_px, None),
        };
        let mut params_obj = serde_json::Map::new();
        if close_position {
            params_obj.insert(PARAMS_CLOSE_POSITION.to_owned(), json!(true));
            params_obj.insert(PARAMS_GROUPING.to_owned(), json!("positionTpsl"));
        }
        if let Some(cap) = buy_cap {
            let mut cap_map = serde_json::Map::new();
            cap_map.insert(cid.to_string(), json!(cap.to_string()));
            params_obj.insert(
                PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                serde_json::Value::Object(cap_map),
            );
        }
        let params = if params_obj.is_empty() {
            None
        } else {
            Some(serde_json::from_value(serde_json::Value::Object(params_obj)).unwrap())
        };

        let risk = vec![ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: ctx.instrument.id(),
            reduce_only: effective_reduce_only,
            notional: Some(budget_notional),
        }];

        Ok(PlannedSubmission::Single {
            order,
            params,
            risk,
        })
    }

    fn plan_protect(
        ctx: &PlanContext<'_>,
        amount: Option<&Expr>,
        stop_expr: &Expr,
        take_expr: &Expr,
    ) -> Result<PlannedSubmission, CommandError> {
        let (pos_side, pos_size) = ctx.open_position_qty.ok_or_else(|| {
            CommandError::new(
                "no_open_position",
                format!("No open position for {} to protect", ctx.instrument.id()),
            )
        })?;
        let exit_side = opposite_side(pos_side);
        let ref_px = reference_mid_price(ctx);
        let stop_px = resolve_price(ctx.instrument, stop_expr, ref_px)?;
        let take_px = resolve_price(ctx.instrument, take_expr, ref_px)?;

        let ordered = match exit_side {
            OrderSide::Sell => stop_px < take_px,
            OrderSide::Buy => stop_px > take_px,
        };
        if !ordered {
            return Err(invalid(
                "Set the stop below the take-profit for a long position and above it for a short position",
            ));
        }

        let (qty, close_position) = match amount {
            Some(expr) => (resolve_quantity(ctx, expr, stop_px, true)?, false),
            None => {
                let q = ctx
                    .instrument
                    .try_make_qty_from_decimal(pos_size, Some(true))
                    .map_err(invalid)?;
                (q, true)
            }
        };

        let order_list_id = OrderListId::from(format!("OL-PROT-{}", UUID4::new()).as_str());
        let sl_cid = next_client_order_id("PSL");
        let tp_cid = next_client_order_id("PTP");

        let sl = OrderAny::StopMarket(StopMarketOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            sl_cid,
            exit_side,
            qty,
            stop_px,
            TriggerType::MarkPrice,
            TimeInForce::Gtc,
            None,
            true,
            false,
            None,
            None,
            None,
            Some(ContingencyType::Oco),
            Some(order_list_id),
            Some(vec![tp_cid]),
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        ));
        let tp = OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            tp_cid,
            exit_side,
            qty,
            take_px,
            TriggerType::MarkPrice,
            TimeInForce::Gtc,
            None,
            true,
            false,
            None,
            None,
            Some(ContingencyType::Oco),
            Some(order_list_id),
            Some(vec![sl_cid]),
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        ));

        let params: Params = if close_position {
            serde_json::from_value(json!({
                PARAMS_CLOSE_POSITION: true,
                PARAMS_GROUPING: "positionTpsl"
            }))
            .unwrap()
        } else {
            serde_json::from_value(json!({
                PARAMS_GROUPING: "positionTpsl"
            }))
            .unwrap()
        };

        Ok(PlannedSubmission::List {
            orders: vec![sl, tp],
            params: Some(params),
            risk: Vec::new(), // reduce_only exits do not add exposure
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn plan_scale(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: &Expr,
        slices_expr: &Expr,
        from_expr: &Expr,
        to_expr: &Expr,
        cubic_expr: Option<&Expr>,
        reduce_only: bool,
    ) -> Result<PlannedSubmission, CommandError> {
        let slices: usize = slices_expr
            .literal()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| (2..=MAX_SCALE_ORDERS).contains(&n))
            .ok_or_else(|| invalid(format!("Scale slices must be between 2 and {MAX_SCALE_ORDERS}")))?;
        let ref_px = reference_mid_price(ctx);
        let from_px = resolve_price(ctx.instrument, from_expr, ref_px)?;
        let to_px = resolve_price(ctx.instrument, to_expr, ref_px)?;
        let mid_px = Price::from_decimal_dp(
            (from_px.as_decimal() + to_px.as_decimal()) / Decimal::TWO,
            ctx.instrument.price_precision(),
        )
        .map_err(invalid)?;
        let total_qty = resolve_quantity(ctx, amount, mid_px, reduce_only)?;
        let skew = cubic_expr
            .and_then(Expr::literal)
            .map(Decimal::from_str_exact)
            .transpose()
            .map_err(invalid)?
            .unwrap_or(Decimal::ONE);

        // Compute normalized weights and prices across `slices`.
        let mut weights = Vec::with_capacity(slices);
        for i in 0..slices {
            let t = i as f64 / (slices - 1) as f64;
            let w = if skew == Decimal::ONE {
                1.0
            } else {
                let s = skew.to_f64().unwrap_or(1.0);
                (1.0 + s * t.powi(3)).max(0.05)
            };
            weights.push(w);
        }
        let weight_sum: f64 = weights.iter().sum();

        let step = ctx.instrument.size_increment().as_decimal();
        let total_dec = total_qty.as_decimal();
        let mut remaining = total_dec;
        let mut orders = Vec::with_capacity(slices);
        let mut risk = Vec::with_capacity(slices);
        let order_list_id = OrderListId::from(format!("OL-SCALE-{}", UUID4::new()).as_str());

        for (i, w) in weights.iter().enumerate() {
            let ratio = Decimal::from(i as u64) / Decimal::from((slices - 1) as u64);
            let raw_px = from_px.as_decimal() + (to_px.as_decimal() - from_px.as_decimal()) * ratio;
            let px = ctx
                .instrument
                .try_make_price_from_decimal(raw_px)
                .map_err(invalid)?;
            let slice_dec = if i + 1 == slices {
                remaining
            } else {
                let frac = Decimal::try_from(*w / weight_sum).unwrap_or(Decimal::ZERO);
                let raw = ((total_dec * frac) / step).floor() * step;
                remaining -= raw;
                raw
            };
            if slice_dec <= Decimal::ZERO {
                continue;
            }
            let qty = ctx
                .instrument
                .try_make_qty_from_decimal(slice_dec, Some(true))
                .map_err(invalid)?;
            let cid = next_client_order_id("SCL");
            orders.push(OrderAny::Limit(LimitOrder::new(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                side,
                qty,
                px,
                TimeInForce::Gtc,
                None,
                false,
                reduce_only,
                false,
                None,
                None,
                None,
                None,
                Some(order_list_id),
                None,
                None,
                None,
                None,
                None,
                None,
                UUID4::new(),
                ctx.ts_init,
            )));
            risk.push(ProposedRiskOrder {
                client_order_id: cid,
                instrument_id: ctx.instrument.id(),
                reduce_only,
                notional: Some(order_notional(qty, px)),
            });
        }

        if orders.is_empty() {
            return Err(invalid("Scale quantity is too small to split across slices"));
        }

        Ok(PlannedSubmission::List {
            orders,
            params: None,
            risk,
        })
    }

    fn plan_trailing_stop(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: &Expr,
        retracement: &Expr,
        activation_price: Option<&Expr>,
        reduce_only: bool,
    ) -> Result<PlannedSubmission, CommandError> {
        let ref_px = reference_mid_price(ctx);
        let activation = activation_price
            .map(|e| resolve_price(ctx.instrument, e, ref_px))
            .transpose()?;
        let sizing_px = activation
            .or(ref_px)
            .ok_or_else(|| invalid("Trailing stop requires a market quote or activation price for sizing"))?;
        let qty = resolve_quantity(ctx, amount, sizing_px, reduce_only)?;

        let lit = retracement
            .literal()
            .ok_or_else(|| invalid("Trailing stop retracement must be a literal value"))?;
        let raw_val = Decimal::from_str_exact(lit).map_err(invalid)?;
        if raw_val <= Decimal::ZERO {
            return Err(invalid("Trailing retracement must be positive"));
        }

        let (offset, offset_type, params) = match retracement.unit {
            Unit::Percent => {
                let bps = (raw_val * Decimal::from(100)).normalize();
                let params: Params = serde_json::from_value(json!({
                    PARAMS_TRAILING_RETRACEMENT_PCT: raw_val.normalize().to_string()
                }))
                .unwrap();
                (bps, TrailingOffsetType::BasisPoints, Some(params))
            }
            _ => {
                let norm_px = ctx
                    .instrument
                    .try_make_price_from_decimal(raw_val)
                    .map_err(invalid)?;
                let params: Params = serde_json::from_value(json!({
                    PARAMS_TRAILING_RETRACEMENT_PX: norm_px.as_decimal().normalize().to_string()
                }))
                .unwrap();
                (
                    norm_px.as_decimal().normalize(),
                    TrailingOffsetType::Price,
                    Some(params),
                )
            }
        };

        let cid = next_client_order_id("TSM");
        let order = OrderAny::TrailingStopMarket(
            TrailingStopMarketOrder::new_checked(
                ctx.trader_id,
                ctx.strategy_id,
                ctx.instrument.id(),
                cid,
                side,
                qty,
                activation,
                None,
                TriggerType::LastOrBidAsk,
                offset,
                offset_type,
                TimeInForce::Gtc,
                None,
                reduce_only,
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
                ctx.ts_init,
            )
            .map_err(invalid)?,
        );

        let risk = vec![ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: ctx.instrument.id(),
            reduce_only,
            notional: Some(order_notional(qty, sizing_px)),
        }];

        Ok(PlannedSubmission::Single {
            order,
            params,
            risk,
        })
    }

    fn plan_close(
        ctx: &PlanContext<'_>,
        amount: Option<&Expr>,
    ) -> Result<PlannedSubmission, CommandError> {
        let (pos_side, pos_size) = ctx.open_position_qty.ok_or_else(|| {
            CommandError::new(
                "no_open_position",
                format!("No open position for {} to close", ctx.instrument.id()),
            )
        })?;
        let close_side = opposite_side(pos_side);
        let ref_px = reference_market_price(ctx, close_side)?;
        let qty = match amount {
            Some(expr) => resolve_quantity(ctx, expr, ref_px, true)?,
            None => ctx
                .instrument
                .try_make_qty_from_decimal(pos_size, Some(true))
                .map_err(invalid)?,
        };
        let cid = next_client_order_id("CLS");
        let order = OrderAny::Market(MarketOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            close_side,
            qty,
            TimeInForce::Ioc,
            UUID4::new(),
            ctx.ts_init,
            true,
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
        Ok(PlannedSubmission::Single {
            order,
            params: None,
            risk: Vec::new(),
        })
    }
}

fn next_client_order_id(prefix: &str) -> ClientOrderId {
    let raw = UUID4::new().to_string();
    let short = &raw[..12];
    ClientOrderId::from(format!("VELO-{prefix}-{short}").as_str())
}

fn opposite_side(side: OrderSide) -> OrderSide {
    match side {
        OrderSide::Buy => OrderSide::Sell,
        OrderSide::Sell => OrderSide::Buy,
    }
}

fn reference_mid_price(ctx: &PlanContext<'_>) -> Option<Price> {
    ctx.mark_price.or_else(|| {
        ctx.quote.and_then(|q| {
            let mid = (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
            Price::from_decimal_dp(mid, ctx.instrument.price_precision()).ok()
        })
    })
}

fn reference_market_price(ctx: &PlanContext<'_>, side: OrderSide) -> Result<Price, CommandError> {
    if let Some(q) = ctx.quote {
        let px = match side {
            OrderSide::Buy => q.ask_price,
            _ => q.bid_price,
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

fn resolve_price(
    instrument: &InstrumentAny,
    expr: &Expr,
    reference: Option<Price>,
) -> Result<Price, CommandError> {
    let lit = expr
        .literal()
        .ok_or_else(|| invalid("Price expression must be a literal number"))?;
    let val = Decimal::from_str_exact(lit).map_err(invalid)?;
    let raw = match expr.unit {
        Unit::Percent => {
            let base = reference
                .ok_or_else(|| invalid("Percentage price requires a reference market price"))?
                .as_decimal();
            base * (Decimal::ONE + val / Decimal::from(100))
        }
        _ => val,
    };
    if raw <= Decimal::ZERO {
        return Err(invalid("Price must be positive"));
    }
    instrument
        .try_make_price_from_decimal(raw)
        .map_err(invalid)
}

fn resolve_offset_price(
    instrument: &InstrumentAny,
    expr: &Expr,
    entry_price: Price,
    entry_side: OrderSide,
    is_tp: bool,
) -> Result<Price, CommandError> {
    let lit = expr
        .literal()
        .ok_or_else(|| invalid("Protection price must be a literal number"))?;
    let val = Decimal::from_str_exact(lit).map_err(invalid)?;
    let raw = match expr.unit {
        Unit::Percent => {
            let pct = val.abs() / Decimal::from(100);
            let sign = match (entry_side, is_tp) {
                (OrderSide::Buy, true) | (OrderSide::Sell, false) => Decimal::ONE,
                _ => -Decimal::ONE,
            };
            entry_price.as_decimal() * (Decimal::ONE + sign * pct)
        }
        _ => val,
    };
    if raw <= Decimal::ZERO {
        return Err(invalid("Protection trigger price must be positive"));
    }
    instrument
        .try_make_price_from_decimal(raw)
        .map_err(invalid)
}

fn resolve_quantity(
    ctx: &PlanContext<'_>,
    expr: &Expr,
    price: Price,
    reduce_only: bool,
) -> Result<Quantity, CommandError> {
    let lit = expr
        .literal()
        .ok_or_else(|| invalid("Order amount must be a literal value"))?;
    let val = Decimal::from_str_exact(lit).map_err(invalid)?;
    if val <= Decimal::ZERO {
        return Err(invalid("Order amount must be positive"));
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
                        "Percentage reduce-only order requires an open position",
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
            let money = Money::from_decimal_exact(val, ctx.instrument.quote_currency())
                .map_err(invalid)?;
            money.as_decimal() / price.as_decimal()
        }
        Unit::Quantity | Unit::Scalar | Unit::Unspecified => val,
        _ => return Err(invalid("Unsupported order amount unit")),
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

fn resolve_risk_quantity(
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

/// Maximum allowed market-order slippage cap in basis points (`10_000` bps = 100%), matching
/// single-order DSL parsing (`crates/velo-command/src/dsl/parser.rs`).
pub const MAX_SLIPPAGE_BPS: u32 = 10_000;

fn validate_slippage_bps(slippage_bps: Option<u32>) -> Result<(), CommandError> {
    if let Some(bps) = slippage_bps
        && bps > MAX_SLIPPAGE_BPS
    {
        return Err(CommandError::new(
            "invalid_slippage",
            format!("Slippage {bps} bps exceeds maximum {MAX_SLIPPAGE_BPS} bps (100%)"),
        ));
    }
    Ok(())
}

/// Computes worst-case local exposure / notional budget and optional BUY outbound wire limit
/// price cap for a market / stop-market / take-profit-market order, aligned with Hyperliquid's
/// `derive_market_order_limit_price`.
///
/// For BUY orders, uses the slippage-widened outbound limit price (at least `ref_price`) and
/// returns `Some(cap)` so the Hyperliquid signing layer clamps the signed wire limit price
/// `<= cap` even if quotes move between admission and signing.
/// For SELL orders, uses `ref_price` (since sell slippage lowers the limit price).
fn market_budget_notional_and_cap(
    instrument: &InstrumentAny,
    side: OrderSide,
    qty: Quantity,
    ref_price: Price,
    slippage_bps: Option<u32>,
) -> (Decimal, Option<Decimal>) {
    let ref_dec = ref_price.as_decimal();
    let (budget_px, buy_cap) = match side {
        OrderSide::Buy => {
            let effective_bps =
                slippage_bps.unwrap_or(velo_venues::DEFAULT_MARKET_ORDER_SLIPPAGE_BPS);
            let ioc_limit = velo_venues::derive_market_order_limit_price(
                ref_dec,
                true,
                instrument.price_precision(),
                effective_bps,
            );
            let px = ioc_limit.max(ref_dec).normalize();
            (px, Some(px))
        }
        _ => (ref_dec, None),
    };
    ((qty.as_decimal() * budget_px).normalize(), buy_cap)
}

fn order_notional(qty: Quantity, price: Price) -> Decimal {
    (qty.as_decimal() * price.as_decimal()).normalize()
}

fn parse_literal_expr(raw: &str) -> Result<Expr, CommandError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 40 {
        return Err(invalid("Expected a single decimal trade argument"));
    }
    let (decimal, unit) = if let Some(d) = trimmed.strip_suffix('$') {
        (d, Unit::QuoteAmount)
    } else if let Some(d) = trimmed.strip_suffix('%') {
        (d, Unit::Percent)
    } else {
        (trimmed, Unit::Unspecified)
    };
    if Decimal::from_str_exact(decimal).is_err() {
        return Err(invalid(format!("Invalid decimal trade argument: {raw:?}")));
    }
    Ok(Expr {
        unit,
        value: Expression::Number {
            decimal: decimal.to_owned(),
        },
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::{InstrumentId, Symbol},
        instruments::CryptoPerpetual,
        types::Currency,
    };

    use super::*;

    fn test_btc_perp() -> InstrumentAny {
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
                .raw_symbol(Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.10"))
                .size_increment(Quantity::from("0.0001"))
                .ts_event(UnixNanos::from(1u64))
                .ts_init(UnixNanos::from(1u64))
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn plan_batch_builds_shared_order_list_with_na_grouping_and_cumulative_risk() {
        let inst = test_btc_perp();
        let quote = QuoteTick::new(
            inst.id(),
            Price::from("49999.00"),
            Price::from("50001.00"),
            Quantity::from("1.0000"),
            Quantity::from("1.0000"),
            UnixNanos::from(1u64),
            UnixNanos::from(1u64),
        );
        let ctx = PlanContext {
            trader_id: TraderId::from("TRADER-TEST"),
            strategy_id: StrategyId::from("STRAT-TEST"),
            instrument: &inst,
            quote: Some(quote),
            mark_price: None,
            available_quote_balance: Some(Decimal::from(100_000)),
            open_position_qty: None,
            ts_init: UnixNanos::from(10u64),
        };
        let legs = vec![
            StrategyBatchOrder::Limit {
                side: OrderSide::Buy,
                amount: "0.01".into(),
                price: "49900".into(),
                tif: Some(StrategyTimeInForce::Alo),
                reduce_only: false,
            },
            StrategyBatchOrder::Limit {
                side: OrderSide::Sell,
                amount: "0.02".into(),
                price: "50100".into(),
                tif: Some(StrategyTimeInForce::Gtc),
                reduce_only: false,
            },
            StrategyBatchOrder::Market {
                side: OrderSide::Buy,
                amount: "0.01".into(),
                slippage_bps: Some(15),
                reduce_only: false,
            },
            StrategyBatchOrder::Market {
                side: OrderSide::Sell,
                amount: "0.01".into(),
                slippage_bps: Some(80),
                reduce_only: false,
            },
            StrategyBatchOrder::Market {
                side: OrderSide::Buy,
                amount: "0.01".into(),
                slippage_bps: None,
                reduce_only: false,
            },
        ];
        let PlannedSubmission::List {
            orders,
            params,
            risk,
        } = OrderPlanner::plan_batch(&legs, &ctx).unwrap()
        else {
            panic!("expected PlannedSubmission::List");
        };
        assert_eq!(orders.len(), 5);
        assert_eq!(risk.len(), 5);
        let list_id = orders[0].order_list_id().expect("shared order_list_id");
        assert!(orders.iter().all(|o| o.order_list_id() == Some(list_id)));
        assert!(orders[0].is_post_only());
        assert!(!orders[1].is_post_only());
        let p = params.expect("batch params");
        assert_eq!(p.get_str(PARAMS_GROUPING), Some("na"));
        assert_eq!(
            p.get_u64("market_order_slippage_bps"),
            None,
            "Batch params must not collapse per-leg market slippage into a single batch-wide cap"
        );
        let per_leg = p
            .get(PARAMS_ORDER_SLIPPAGE_BPS)
            .and_then(|v| v.as_object())
            .expect("per-leg slippage map must be present");
        assert_eq!(
            per_leg
                .get(orders[2].client_order_id().as_str())
                .and_then(|v| v.as_u64()),
            Some(15)
        );
        assert_eq!(
            per_leg
                .get(orders[3].client_order_id().as_str())
                .and_then(|v| v.as_u64()),
            Some(80)
        );
        assert_eq!(
            per_leg.get(orders[4].client_order_id().as_str()),
            None,
            "Market leg without explicit slippage must fall back to client default"
        );
    }

    #[test]
    fn plan_batch_rejects_empty_or_oversized_batches() {
        let inst = test_btc_perp();
        let ctx = PlanContext {
            trader_id: TraderId::from("TRADER-TEST"),
            strategy_id: StrategyId::from("STRAT-TEST"),
            instrument: &inst,
            quote: None,
            mark_price: None,
            available_quote_balance: None,
            open_position_qty: None,
            ts_init: UnixNanos::from(10u64),
        };
        assert!(OrderPlanner::plan_batch(&[], &ctx).is_err());
        let too_many: Vec<StrategyBatchOrder> = (0..=MAX_BATCH_ORDERS)
            .map(|_| StrategyBatchOrder::Limit {
                side: OrderSide::Buy,
                amount: "0.01".into(),
                price: "49000".into(),
                tif: None,
                reduce_only: false,
            })
            .collect();
        assert!(OrderPlanner::plan_batch(&too_many, &ctx).is_err());
    }

    #[test]
    fn batch_and_single_market_slippage_bounds_and_budget_alignment() {
        let inst = test_btc_perp();
        let quote = QuoteTick::new(
            inst.id(),
            Price::from("49999.00"),
            Price::from("50000.00"),
            Quantity::from("5.000"),
            Quantity::from("5.000"),
            UnixNanos::from(10u64),
            UnixNanos::from(10u64),
        );
        let ctx = PlanContext {
            trader_id: TraderId::from("TRADER-TEST"),
            strategy_id: StrategyId::from("STRAT-TEST"),
            instrument: &inst,
            quote: Some(quote),
            mark_price: None,
            available_quote_balance: Some(Decimal::from(500_000)),
            open_position_qty: None,
            ts_init: UnixNanos::from(10u64),
        };

        // 1. Out-of-bounds slippage (`10_001` and `u32::MAX`) MUST be rejected on batch market legs!
        for bad_bps in [10_001u32, u32::MAX] {
            let err = OrderPlanner::plan_batch(
                &[StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.1".into(),
                    slippage_bps: Some(bad_bps),
                    reduce_only: false,
                }],
                &ctx,
            )
            .expect_err("slippage_bps > 10_000 must be rejected");
            assert_eq!(err.code, "invalid_slippage", "bps={bad_bps}: {err:?}");
        }

        // 2. Boundary values `0` and `10_000` (100%) MUST be accepted AND budget notional MUST
        //    match `qty * derive_market_order_limit_price(...)` identically for single & batch!
        let PlannedSubmission::List { risk, .. } = OrderPlanner::plan_batch(
            &[
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.1".into(),
                    slippage_bps: Some(0),
                    reduce_only: false,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.1".into(),
                    slippage_bps: Some(10_000),
                    reduce_only: false,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.1".into(),
                    slippage_bps: None, // default 50 bps -> 50250
                    reduce_only: false,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Sell,
                    amount: "0.1".into(),
                    slippage_bps: Some(10_000),
                    reduce_only: false,
                },
            ],
            &ctx,
        )
        .expect("boundary 0 and 10_000 bps must succeed")
        else {
            panic!("expected PlannedSubmission::List");
        };

        let qty = Decimal::from_str_exact("0.1").unwrap();
        let expected_buy_0 = qty
            * velo_venues::derive_market_order_limit_price(
                Decimal::from(50_000),
                true,
                inst.price_precision(),
                0,
            );
        let expected_buy_10000 = qty
            * velo_venues::derive_market_order_limit_price(
                Decimal::from(50_000),
                true,
                inst.price_precision(),
                10_000,
            );
        let expected_buy_default = qty
            * velo_venues::derive_market_order_limit_price(
                Decimal::from(50_000),
                true,
                inst.price_precision(),
                velo_venues::DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
            );
        assert_eq!(risk[0].notional, Some(expected_buy_0.normalize()));
        assert_eq!(risk[1].notional, Some(expected_buy_10000.normalize()));
        assert_eq!(risk[1].notional, Some(Decimal::from(10_000)));
        assert_eq!(risk[2].notional, Some(expected_buy_default.normalize()));
        assert_eq!(risk[2].notional, Some(Decimal::from(5_025)));
        // SELL market leg uses ref bid price (49999 * 0.1 = 4999.9) rather than zero.
        assert_eq!(
            risk[3].notional,
            Some(Decimal::from_str_exact("4999.9").unwrap())
        );

        // Single-order market buy with 10_000 bps MUST match batch valuation identically!
        let single_cmd = velo_command::dsl::compile("buy 0.1 slippage 10000bps").unwrap();
        let PlannedSubmission::Single {
            risk: single_risk, ..
        } = OrderPlanner::plan(&single_cmd, &ctx).unwrap()
        else {
            panic!("expected PlannedSubmission::Single");
        };
        assert_eq!(single_risk[0].notional, risk[1].notional);
    }

    #[test]
    fn batch_stop_requires_explicit_amount() {
        let inst = test_btc_perp();
        let ctx = PlanContext {
            trader_id: TraderId::from("TRADER-TEST"),
            strategy_id: StrategyId::from("STRAT-TEST"),
            instrument: &inst,
            quote: None,
            mark_price: None,
            available_quote_balance: None,
            open_position_qty: Some((OrderSide::Buy, Decimal::from_str_exact("0.5").unwrap())),
            ts_init: UnixNanos::from(10u64),
        };
        let err = OrderPlanner::plan_batch(
            &[StrategyBatchOrder::Stop {
                side: OrderSide::Sell,
                amount: "   ".into(),
                trigger: "45000".into(),
                limit_price: None,
                reduce_only: true,
            }],
            &ctx,
        )
        .expect_err("batch stop with empty amount must be rejected");
        assert_eq!(err.code, "invalid_order", "got: {err:?}");

        let ok = OrderPlanner::plan_batch(
            &[StrategyBatchOrder::Stop {
                side: OrderSide::Sell,
                amount: "0.25".into(),
                trigger: "45000".into(),
                limit_price: None,
                reduce_only: true,
            }],
            &ctx,
        )
        .expect("batch stop with explicit amount must succeed");
        let PlannedSubmission::List { orders, .. } = ok else {
            panic!("expected PlannedSubmission::List");
        };
        assert_eq!(orders.len(), 1);
        assert_eq!(
            orders[0].quantity().as_decimal(),
            Decimal::from_str_exact("0.25").unwrap()
        );
    }

    #[test]
    fn batch_and_single_buy_trigger_market_budget_matches_slippage_and_locks_cap() {
        let inst = test_btc_perp();
        let quote = QuoteTick::new(
            inst.id(),
            Price::from("49999.00"),
            Price::from("50000.00"),
            Quantity::from("5.000"),
            Quantity::from("5.000"),
            UnixNanos::from(10u64),
            UnixNanos::from(10u64),
        );
        let ctx = PlanContext {
            trader_id: TraderId::from("TRADER-TEST"),
            strategy_id: StrategyId::from("STRAT-TEST"),
            instrument: &inst,
            quote: Some(quote),
            mark_price: None,
            available_quote_balance: Some(Decimal::from(500_000)),
            open_position_qty: None,
            ts_init: UnixNanos::from(10u64),
        };

        let PlannedSubmission::List {
            orders,
            params,
            risk,
        } = OrderPlanner::plan_batch(
            &[
                StrategyBatchOrder::Stop {
                    side: OrderSide::Buy,
                    amount: "0.2".into(),
                    trigger: "52000".into(),
                    limit_price: None,
                    reduce_only: false,
                },
                StrategyBatchOrder::Take {
                    side: OrderSide::Buy,
                    amount: "0.2".into(),
                    trigger: "48000".into(),
                    limit_price: None,
                    reduce_only: false,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.2".into(),
                    slippage_bps: Some(100),
                    reduce_only: false,
                },
            ],
            &ctx,
        )
        .expect("plan_batch must succeed")
        else {
            panic!("expected PlannedSubmission::List");
        };

        let expected_stop_px = velo_venues::derive_market_order_limit_price(
            Decimal::from(52_000),
            true,
            inst.price_precision(),
            velo_venues::DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
        );
        let expected_take_px = velo_venues::derive_market_order_limit_price(
            Decimal::from(48_000),
            true,
            inst.price_precision(),
            velo_venues::DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
        );
        let expected_mkt_px = velo_venues::derive_market_order_limit_price(
            Decimal::from(50_000),
            true,
            inst.price_precision(),
            100,
        );

        let qty = Decimal::from_str_exact("0.2").unwrap();
        assert_eq!(risk[0].notional, Some((qty * expected_stop_px).normalize()));
        assert_eq!(risk[1].notional, Some((qty * expected_take_px).normalize()));
        assert_eq!(risk[2].notional, Some((qty * expected_mkt_px).normalize()));

        let caps = params
            .expect("batch params")
            .get(PARAMS_ORDER_LIMIT_PRICE_CAP)
            .and_then(|v| v.as_object())
            .cloned()
            .expect("limit price cap map must be populated for BUY market/trigger-market legs");
        assert_eq!(
            caps.get(orders[0].client_order_id().as_str())
                .and_then(|v| v.as_str()),
            Some(expected_stop_px.normalize().to_string().as_str())
        );
        assert_eq!(
            caps.get(orders[1].client_order_id().as_str())
                .and_then(|v| v.as_str()),
            Some(expected_take_px.normalize().to_string().as_str())
        );
        assert_eq!(
            caps.get(orders[2].client_order_id().as_str())
                .and_then(|v| v.as_str()),
            Some(expected_mkt_px.normalize().to_string().as_str())
        );

        // Single BUY stop-market must match batch BUY stop-market budget and cap!
        let single_stop = velo_command::dsl::compile("stop buy 0.2 at 52000").unwrap();
        let PlannedSubmission::Single {
            order: single_order,
            params: single_params,
            risk: single_risk,
        } = OrderPlanner::plan(&single_stop, &ctx).unwrap()
        else {
            panic!("expected PlannedSubmission::Single");
        };
        assert_eq!(single_risk[0].notional, risk[0].notional);
        let single_caps = single_params
            .expect("single stop params")
            .get(PARAMS_ORDER_LIMIT_PRICE_CAP)
            .and_then(|v| v.as_object())
            .cloned()
            .expect("single BUY stop-market must also lock limit cap");
        assert_eq!(
            single_caps
                .get(single_order.client_order_id().as_str())
                .and_then(|v| v.as_str()),
            Some(expected_stop_px.normalize().to_string().as_str())
        );
    }
}
