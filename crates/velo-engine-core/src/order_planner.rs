//! Venue-agnostic order planner translating typed [`Command`] and [`StrategyTrade`] inputs
//! into standard Nautilus [`OrderAny`] submissions and [`ProposedRiskOrder`] descriptors.

use std::str::FromStr;

use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, TimeInForce, TriggerType},
    identifiers::{ClientOrderId, OrderListId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::{
        LimitIfTouchedOrder, LimitOrder, MarketIfTouchedOrder, MarketOrder, Order, OrderAny,
        StopLimitOrder, StopMarketOrder,
    },
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::json;
use velo_command::{
    command::{Amount, Command, Side, Tif},
    protocol::CommandError,
    strategy::{MAX_STRATEGY_BATCH_ORDERS, StrategyBatchOrder, StrategyTimeInForce, StrategyTrade},
};

use crate::{
    params::{
        DEFAULT_MARKET_ORDER_SLIPPAGE_BPS, PARAMS_CLOSE_POSITION, PARAMS_EXPIRES_AFTER_MS,
        PARAMS_GROUPING, PARAMS_ORDER_LIMIT_PRICE_CAP, PARAMS_ORDER_SLIPPAGE_BPS,
        derive_market_order_limit_price,
    },
    risk_gate::ProposedRiskOrder,
};

fn invalid(error: impl std::fmt::Display) -> CommandError {
    CommandError::new("invalid_input", error.to_string())
}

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

/// Output of [`OrderPlanner::plan_command`] / [`OrderPlanner::plan_batch`].
#[derive(Clone, Debug)]
#[expect(clippy::large_enum_variant, reason = "Keep order planner output compact")]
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

/// One planned leg inside [`PlannedStrategyTrade::BatchModify`].
#[derive(Clone, Debug)]
pub struct PlannedAmendLeg {
    pub client_order_id: ClientOrderId,
    pub price: Option<Price>,
    pub remaining_quantity: Option<Quantity>,
}

/// Output of [`OrderPlanner::plan_strategy_trade`].
#[derive(Clone, Debug)]
pub enum PlannedStrategyTrade {
    Submit(Box<PlannedSubmission>),
    Cancel {
        client_order_id: ClientOrderId,
    },
    BatchCancel {
        client_order_ids: Vec<ClientOrderId>,
    },
    CancelAll,
    Amend {
        client_order_id: ClientOrderId,
        price: Option<Price>,
        remaining_quantity: Option<Quantity>,
        ttl_ms: Option<u64>,
    },
    BatchModify {
        legs: Vec<PlannedAmendLeg>,
        ttl_ms: Option<u64>,
    },
}

/// Stateless venue-agnostic planner converting typed commands into Nautilus orders.
pub struct OrderPlanner;

impl OrderPlanner {
    /// Plans a typed [`Command`] (`Limit`, `Market`, `Buy`, `Sell`, `Stop`, `Close`) into
    /// standard Nautilus [`OrderAny`] submission(s).
    pub fn plan_command(
        command: &Command,
        ctx: &PlanContext<'_>,
    ) -> Result<PlannedSubmission, CommandError> {
        let canonical = command.clone().canonicalize();
        match &canonical {
            Command::Market {
                side,
                amount,
                slippage_bps,
                reduce_only,
                ttl_ms,
                ..
            } => Self::plan_market(
                ctx,
                side_to_nautilus(*side),
                *amount,
                *slippage_bps,
                *reduce_only,
                *ttl_ms,
                None,
            ),
            Command::Limit {
                side,
                amount,
                price,
                tif,
                post_only,
                reduce_only,
                ttl_ms,
                ..
            } => {
                let (order_tif, effective_post_only) = match (tif, *post_only) {
                    (Some(Tif::Ioc), _) => (TimeInForce::Ioc, false),
                    (Some(Tif::Alo), _) => (TimeInForce::Gtc, true),
                    (Some(Tif::Gtc) | None, po) => (TimeInForce::Gtc, po),
                };
                Self::plan_limit(
                    ctx,
                    side_to_nautilus(*side),
                    *amount,
                    *price,
                    order_tif,
                    effective_post_only,
                    *reduce_only,
                    *ttl_ms,
                    None,
                )
            }
            Command::Stop {
                side,
                amount,
                trigger,
                limit,
                reduce_only,
                ..
            } => Self::plan_trigger(
                ctx,
                side_to_nautilus(*side),
                *amount,
                *trigger,
                *limit,
                true,
                *reduce_only,
                None,
                None,
            ),
            Command::Close { amount, .. } => Self::plan_close(ctx, *amount, None, None),
            _ => Err(CommandError::new(
                "unsupported_command",
                "Command is not a standard order submission",
            )),
        }
    }

    /// Plans a typed [`StrategyTrade`] directly into a [`PlannedStrategyTrade`].
    pub fn plan_strategy_trade(
        trade: &StrategyTrade,
        ctx: &PlanContext<'_>,
    ) -> Result<PlannedStrategyTrade, CommandError> {
        trade.check_target(ctx.instrument.id())?;
        match trade {
            StrategyTrade::Market {
                side,
                amount,
                slippage_bps,
                reduce_only,
                ttl_ms,
                client_order_id,
                ..
            } => {
                let amt = parse_amount(amount)?;
                Self::plan_market(
                    ctx,
                    *side,
                    amt,
                    *slippage_bps,
                    *reduce_only,
                    *ttl_ms,
                    client_order_id.as_deref(),
                )
                .map(Box::new)
                .map(PlannedStrategyTrade::Submit)
            }
            StrategyTrade::Limit {
                side,
                amount,
                price,
                tif,
                reduce_only,
                ttl_ms,
                client_order_id,
                ..
            } => {
                let amt = parse_amount(amount)?;
                let px = parse_positive_decimal(price, "price")?;
                let (order_tif, post_only) = match tif {
                    Some(StrategyTimeInForce::Ioc) => (TimeInForce::Ioc, false),
                    Some(StrategyTimeInForce::Alo) => (TimeInForce::Gtc, true),
                    Some(StrategyTimeInForce::Gtc) | None => (TimeInForce::Gtc, false),
                };
                Self::plan_limit(
                    ctx,
                    *side,
                    amt,
                    px,
                    order_tif,
                    post_only,
                    *reduce_only,
                    *ttl_ms,
                    client_order_id.as_deref(),
                )
                .map(Box::new)
                .map(PlannedStrategyTrade::Submit)
            }
            StrategyTrade::Stop {
                side,
                amount,
                trigger,
                limit_price,
                reduce_only,
                ttl_ms,
                client_order_id,
                ..
            } => {
                let amt = amount.as_deref().map(parse_amount).transpose()?;
                let trig = parse_positive_decimal(trigger, "trigger")?;
                let lim = limit_price
                    .as_deref()
                    .map(|s| parse_positive_decimal(s, "limit_price"))
                    .transpose()?;
                Self::plan_trigger(
                    ctx,
                    *side,
                    amt,
                    trig,
                    lim,
                    true,
                    *reduce_only,
                    *ttl_ms,
                    client_order_id.as_deref(),
                )
                .map(Box::new)
                .map(PlannedStrategyTrade::Submit)
            }
            StrategyTrade::Take {
                side,
                amount,
                trigger,
                limit_price,
                reduce_only,
                ttl_ms,
                client_order_id,
                ..
            } => {
                let amt = parse_amount(amount)?;
                let trig = parse_positive_decimal(trigger, "trigger")?;
                let lim = limit_price
                    .as_deref()
                    .map(|s| parse_positive_decimal(s, "limit_price"))
                    .transpose()?;
                Self::plan_trigger(
                    ctx,
                    *side,
                    Some(amt),
                    trig,
                    lim,
                    false,
                    *reduce_only,
                    *ttl_ms,
                    client_order_id.as_deref(),
                )
                .map(Box::new)
                .map(PlannedStrategyTrade::Submit)
            }
            StrategyTrade::Close {
                amount,
                ttl_ms,
                client_order_id,
                ..
            } => {
                let amt = amount.as_deref().map(parse_amount).transpose()?;
                Self::plan_close(ctx, amt, *ttl_ms, client_order_id.as_deref())
                    .map(Box::new)
                    .map(PlannedStrategyTrade::Submit)
            }
            StrategyTrade::Batch {
                orders,
                ttl_ms,
                client_order_id,
                ..
            } => Self::plan_batch_with_options(orders, ctx, *ttl_ms, client_order_id.as_deref())
                .map(Box::new)
                .map(PlannedStrategyTrade::Submit),
            StrategyTrade::Cancel { order_id, .. } => Ok(PlannedStrategyTrade::Cancel {
                client_order_id: parse_order_id(order_id)?,
            }),
            StrategyTrade::BatchCancel { order_ids, .. } => {
                if order_ids.is_empty() || order_ids.len() > MAX_BATCH_ORDERS {
                    return Err(invalid(format!(
                        "Batch cancel requires between 1 and {MAX_BATCH_ORDERS} order IDs, got {}",
                        order_ids.len()
                    )));
                }
                let mut cids = Vec::with_capacity(order_ids.len());
                for oid in order_ids {
                    cids.push(parse_order_id(oid)?);
                }
                Ok(PlannedStrategyTrade::BatchCancel {
                    client_order_ids: cids,
                })
            }
            StrategyTrade::CancelAll { .. } | StrategyTrade::CancelAllOwned {} => {
                Ok(PlannedStrategyTrade::CancelAll)
            }
            StrategyTrade::Amend {
                order_id,
                price,
                amount,
                ttl_ms,
                ..
            } => {
                let leg =
                    plan_amend_leg(ctx.instrument, order_id, price.as_deref(), amount.as_deref())?;
                Ok(PlannedStrategyTrade::Amend {
                    client_order_id: leg.client_order_id,
                    price: leg.price,
                    remaining_quantity: leg.remaining_quantity,
                    ttl_ms: *ttl_ms,
                })
            }
            StrategyTrade::BatchModify {
                modifies, ttl_ms, ..
            } => {
                if modifies.is_empty() || modifies.len() > MAX_BATCH_ORDERS {
                    return Err(invalid(format!(
                        "Batch modify requires between 1 and {MAX_BATCH_ORDERS} legs, got {}",
                        modifies.len()
                    )));
                }
                let mut legs = Vec::with_capacity(modifies.len());
                for m in modifies {
                    legs.push(plan_amend_leg(
                        ctx.instrument,
                        &m.order_id,
                        m.price.as_deref(),
                        m.amount.as_deref(),
                    )?);
                }
                Ok(PlannedStrategyTrade::BatchModify {
                    legs,
                    ttl_ms: *ttl_ms,
                })
            }
        }
    }

    /// Converts a desired remaining (leaves) amendment quantity into Nautilus total quantity.
    pub fn amendment_total_quantity(
        order: &OrderAny,
        remaining: Quantity,
    ) -> Result<Quantity, CommandError> {
        if remaining.is_zero() {
            return Err(invalid("Amend size must be positive"));
        }
        order
            .filled_qty()
            .checked_add(remaining)
            .ok_or_else(|| invalid("Amend size plus filled quantity is out of range"))
    }

    /// Plans a heterogeneous batch of independent strategy orders into one atomic `OrderList`.
    pub fn plan_batch(
        legs: &[StrategyBatchOrder],
        ctx: &PlanContext<'_>,
    ) -> Result<PlannedSubmission, CommandError> {
        Self::plan_batch_with_options(legs, ctx, None, None)
    }

    pub fn plan_batch_with_options(
        legs: &[StrategyBatchOrder],
        ctx: &PlanContext<'_>,
        ttl_ms: Option<u64>,
        base_cloid: Option<&str>,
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
        let mut limit_cap_by_cid = serde_json::Map::new();

        for (leg_idx, leg) in legs.iter().enumerate() {
            let leg_cloid = base_cloid.map(|b| format!("{b}-{leg_idx}"));
            match leg {
                StrategyBatchOrder::Limit {
                    side,
                    amount,
                    price,
                    tif,
                    reduce_only,
                } => {
                    let px = normalize_price(ctx.instrument, parse_positive_decimal(price, "price")?)?;
                    let qty = resolve_amount(ctx, parse_amount(amount)?, px, *reduce_only)?;
                    let (order_tif, post_only) = match tif {
                        Some(StrategyTimeInForce::Ioc) => (TimeInForce::Ioc, false),
                        Some(StrategyTimeInForce::Alo) => (TimeInForce::Gtc, true),
                        Some(StrategyTimeInForce::Gtc) | None => (TimeInForce::Gtc, false),
                    };
                    let cid = resolve_client_order_id(leg_cloid.as_deref(), "BLT")?;
                    orders.push(OrderAny::Limit(LimitOrder::new(
                        ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, *side, qty, px,
                        order_tif, None, post_only, *reduce_only, false, None, None, None, None,
                        Some(order_list_id), None, None, None, None, None, None, UUID4::new(), ctx.ts_init,
                    )));
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        strategy_id: Some(ctx.strategy_id),
                        side: *side,
                        price: px,
                        quantity: qty.as_decimal(),
                        reduce_only: *reduce_only,
                        notional: Some(qty.as_decimal() * px.as_decimal()),
                        is_resting_limit: !matches!(order_tif, TimeInForce::Ioc | TimeInForce::Fok),
                    });
                }
                StrategyBatchOrder::Market {
                    side,
                    amount,
                    slippage_bps,
                    reduce_only,
                } => {
                    validate_slippage_bps(*slippage_bps)?;
                    let ref_px = reference_market_price(ctx, *side)?;
                    let qty = resolve_amount(ctx, parse_amount(amount)?, ref_px, *reduce_only)?;
                    let cid = resolve_client_order_id(leg_cloid.as_deref(), "BMK")?;
                    if let Some(bps) = slippage_bps {
                        slippage_by_cid.insert(cid.to_string(), json!(*bps));
                    }
                    let (budget_ntl, buy_cap) =
                        market_budget_notional_and_cap(ctx.instrument, *side, qty, ref_px, *slippage_bps);
                    if let Some(cap) = buy_cap {
                        limit_cap_by_cid.insert(cid.to_string(), json!(cap.to_string()));
                    }
                    orders.push(OrderAny::Market(MarketOrder::new(
                        ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, *side, qty,
                        TimeInForce::Ioc, UUID4::new(), ctx.ts_init, *reduce_only, false, None,
                        Some(order_list_id), None, None, None, None, None, None,
                    )));
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        strategy_id: Some(ctx.strategy_id),
                        side: *side,
                        price: ref_px,
                        quantity: qty.as_decimal(),
                        reduce_only: *reduce_only,
                        notional: Some(budget_ntl),
                        is_resting_limit: false,
                    });
                }
                StrategyBatchOrder::Stop {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                } => {
                    let trig_px = normalize_price(ctx.instrument, parse_positive_decimal(trigger, "trigger")?)?;
                    let lim_px = limit_price
                        .as_deref()
                        .map(|s| normalize_price(ctx.instrument, parse_positive_decimal(s, "limit_price")?))
                        .transpose()?;
                    let qty = resolve_amount(ctx, parse_amount(amount)?, trig_px, *reduce_only)?;
                    let cid = resolve_client_order_id(leg_cloid.as_deref(), "BST")?;
                    let order = make_stop_order(ctx, cid, *side, qty, trig_px, lim_px, *reduce_only, Some(order_list_id));
                    orders.push(order);
                    let (ntl, eff_px) = trigger_notional_and_cap(ctx.instrument, *side, qty, trig_px, lim_px, cid, &mut limit_cap_by_cid);
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        strategy_id: Some(ctx.strategy_id),
                        side: *side,
                        price: eff_px,
                        quantity: qty.as_decimal(),
                        reduce_only: *reduce_only,
                        notional: Some(ntl),
                        is_resting_limit: false,
                    });
                }
                StrategyBatchOrder::Take {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                } => {
                    let trig_px = normalize_price(ctx.instrument, parse_positive_decimal(trigger, "trigger")?)?;
                    let lim_px = limit_price
                        .as_deref()
                        .map(|s| normalize_price(ctx.instrument, parse_positive_decimal(s, "limit_price")?))
                        .transpose()?;
                    let qty = resolve_amount(ctx, parse_amount(amount)?, trig_px, *reduce_only)?;
                    let cid = resolve_client_order_id(leg_cloid.as_deref(), "BTP")?;
                    let order = make_take_order(ctx, cid, *side, qty, trig_px, lim_px, *reduce_only, Some(order_list_id));
                    orders.push(order);
                    let (ntl, eff_px) = trigger_notional_and_cap(ctx.instrument, *side, qty, trig_px, lim_px, cid, &mut limit_cap_by_cid);
                    risk.push(ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: ctx.instrument.id(),
                        strategy_id: Some(ctx.strategy_id),
                        side: *side,
                        price: eff_px,
                        quantity: qty.as_decimal(),
                        reduce_only: *reduce_only,
                        notional: Some(ntl),
                        is_resting_limit: false,
                    });
                }
            }
        }

        let mut params_obj = serde_json::Map::new();
        params_obj.insert(PARAMS_GROUPING.to_owned(), json!("na"));
        if !slippage_by_cid.is_empty() {
            params_obj.insert(PARAMS_ORDER_SLIPPAGE_BPS.to_owned(), serde_json::Value::Object(slippage_by_cid));
        }
        if !limit_cap_by_cid.is_empty() {
            params_obj.insert(PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(), serde_json::Value::Object(limit_cap_by_cid));
        }
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let params: Params = serde_json::from_value(serde_json::Value::Object(params_obj)).unwrap();
        Ok(PlannedSubmission::List { orders, params: Some(params), risk })
    }

    fn plan_market(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: Amount,
        slippage_bps: Option<u32>,
        reduce_only: bool,
        ttl_ms: Option<u64>,
        explicit_cid: Option<&str>,
    ) -> Result<PlannedSubmission, CommandError> {
        validate_slippage_bps(slippage_bps)?;
        let ref_px = reference_market_price(ctx, side)?;
        let qty = resolve_amount(ctx, amount, ref_px, reduce_only)?;
        let cid = resolve_client_order_id(explicit_cid, "MKT")?;
        let (budget_ntl, buy_cap) = market_budget_notional_and_cap(ctx.instrument, side, qty, ref_px, slippage_bps);

        let mut params_obj = serde_json::Map::new();
        if let Some(bps) = slippage_bps {
            params_obj.insert("market_order_slippage_bps".to_owned(), json!(bps));
        }
        if let Some(cap) = buy_cap {
            let mut cap_map = serde_json::Map::new();
            cap_map.insert(cid.to_string(), json!(cap.to_string()));
            params_obj.insert(PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(), serde_json::Value::Object(cap_map));
        }
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let params = map_to_params(params_obj);

        let order = OrderAny::Market(MarketOrder::new(
            ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, side, qty,
            TimeInForce::Ioc, UUID4::new(), ctx.ts_init, reduce_only, false,
            None, None, None, None, None, None, None, None,
        ));
        let risk = vec![ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: ctx.instrument.id(),
            strategy_id: Some(ctx.strategy_id),
            side,
            price: ref_px,
            quantity: qty.as_decimal(),
            reduce_only,
            notional: Some(budget_ntl),
            is_resting_limit: false,
        }];
        Ok(PlannedSubmission::Single { order, params, risk })
    }

    #[expect(clippy::too_many_arguments)]
    fn plan_limit(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: Amount,
        raw_price: Decimal,
        tif: TimeInForce,
        post_only: bool,
        reduce_only: bool,
        ttl_ms: Option<u64>,
        explicit_cid: Option<&str>,
    ) -> Result<PlannedSubmission, CommandError> {
        let px = normalize_price(ctx.instrument, raw_price)?;
        let qty = resolve_amount(ctx, amount, px, reduce_only)?;
        let cid = resolve_client_order_id(explicit_cid, "LMT")?;
        let mut params_obj = serde_json::Map::new();
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let params = map_to_params(params_obj);

        let order = OrderAny::Limit(LimitOrder::new(
            ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, side, qty, px,
            tif, None, post_only, reduce_only, false, None, None, None, None, None,
            None, None, None, None, None, None, UUID4::new(), ctx.ts_init,
        ));
        let risk = vec![ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: ctx.instrument.id(),
            strategy_id: Some(ctx.strategy_id),
            side,
            price: px,
            quantity: qty.as_decimal(),
            reduce_only,
            notional: Some(qty.as_decimal() * px.as_decimal()),
            is_resting_limit: !matches!(tif, TimeInForce::Ioc | TimeInForce::Fok),
        }];
        Ok(PlannedSubmission::Single { order, params, risk })
    }

    #[expect(clippy::too_many_arguments)]
    fn plan_trigger(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: Option<Amount>,
        raw_trigger: Decimal,
        raw_limit: Option<Decimal>,
        is_stop: bool,
        reduce_only: bool,
        ttl_ms: Option<u64>,
        explicit_cid: Option<&str>,
    ) -> Result<PlannedSubmission, CommandError> {
        let trig_px = normalize_price(ctx.instrument, raw_trigger)?;
        let lim_px = raw_limit
            .map(|d| normalize_price(ctx.instrument, d))
            .transpose()?;
        let (qty, effective_reduce_only, close_position) = match amount {
            Some(amt) => (resolve_amount(ctx, amt, trig_px, reduce_only)?, reduce_only, false),
            None => {
                let Some((pos_side, pos_qty)) = ctx.open_position_qty else {
                    return Err(CommandError::new("no_open_position", "Whole-position stop requires an open position"));
                };
                if pos_side == side {
                    return Err(invalid("Whole-position stop side must oppose open position"));
                }
                (normalize_qty(ctx.instrument, pos_qty)?, true, true)
            }
        };
        let cid = resolve_client_order_id(explicit_cid, if is_stop { "STP" } else { "TKP" })?;
        let order = if is_stop {
            make_stop_order(ctx, cid, side, qty, trig_px, lim_px, effective_reduce_only, None)
        } else {
            make_take_order(ctx, cid, side, qty, trig_px, lim_px, effective_reduce_only, None)
        };
        let mut params_obj = serde_json::Map::new();
        if close_position {
            params_obj.insert(PARAMS_CLOSE_POSITION.to_owned(), json!(true));
        }
        let mut cap_map = serde_json::Map::new();
        let (ntl, eff_px) = trigger_notional_and_cap(ctx.instrument, side, qty, trig_px, lim_px, cid, &mut cap_map);
        if !cap_map.is_empty() {
            params_obj.insert(PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(), serde_json::Value::Object(cap_map));
        }
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let risk = vec![ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: ctx.instrument.id(),
            strategy_id: Some(ctx.strategy_id),
            side,
            price: eff_px,
            quantity: qty.as_decimal(),
            reduce_only: effective_reduce_only,
            notional: Some(ntl),
            is_resting_limit: false,
        }];
        Ok(PlannedSubmission::Single {
            order,
            params: map_to_params(params_obj),
            risk,
        })
    }

    fn plan_close(
        ctx: &PlanContext<'_>,
        amount: Option<Amount>,
        ttl_ms: Option<u64>,
        explicit_cid: Option<&str>,
    ) -> Result<PlannedSubmission, CommandError> {
        let Some((pos_side, pos_qty)) = ctx.open_position_qty else {
            return Err(CommandError::new("no_open_position", "No open position to close"));
        };
        if pos_qty <= Decimal::ZERO {
            return Err(CommandError::new("no_open_position", "No open position to close"));
        }
        let close_side = match pos_side {
            OrderSide::Buy => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let ref_px = reference_market_price(ctx, close_side)?;
        let target_base = match amount {
            None => pos_qty,
            Some(Amount::Base(d)) => d.min(pos_qty),
            Some(Amount::Percent(pct)) => (pos_qty * pct / Decimal::from(100)).min(pos_qty),
            Some(Amount::QuoteUsd(usd)) => (usd / ref_px.as_decimal()).min(pos_qty),
        };
        let qty = normalize_qty(ctx.instrument, target_base)?;
        let cid = resolve_client_order_id(explicit_cid, "CLS")?;
        let (budget_ntl, _) = market_budget_notional_and_cap(ctx.instrument, close_side, qty, ref_px, None);
        let mut params_obj = serde_json::Map::new();
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let order = OrderAny::Market(MarketOrder::new(
            ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, close_side, qty,
            TimeInForce::Ioc, UUID4::new(), ctx.ts_init, true, false,
            None, None, None, None, None, None, None, None,
        ));
        let risk = vec![ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: ctx.instrument.id(),
            strategy_id: Some(ctx.strategy_id),
            side: close_side,
            price: ref_px,
            quantity: qty.as_decimal(),
            reduce_only: true,
            notional: Some(budget_ntl),
            is_resting_limit: false,
        }];
        Ok(PlannedSubmission::Single { order, params: map_to_params(params_obj), risk })
    }
}

fn plan_amend_leg(
    instrument: &InstrumentAny,
    order_id: &str,
    price: Option<&str>,
    amount: Option<&str>,
) -> Result<PlannedAmendLeg, CommandError> {
    let client_order_id = parse_order_id(order_id)?;
    if price.is_none() && amount.is_none() {
        return Err(CommandError::new(
            "invalid_argument",
            "Amend requires at least one of price or amount",
        ));
    }
    let resolved_price = price
        .map(|s| normalize_price(instrument, parse_positive_decimal(s, "price")?))
        .transpose()?;
    let remaining_quantity = amount
        .map(|s| {
            let d = parse_positive_decimal(s, "amount")?;
            normalize_qty(instrument, d)
        })
        .transpose()?;
    Ok(PlannedAmendLeg {
        client_order_id,
        price: resolved_price,
        remaining_quantity,
    })
}

fn resolve_client_order_id(explicit: Option<&str>, prefix: &str) -> Result<ClientOrderId, CommandError> {
    match explicit {
        Some(raw) if !raw.trim().is_empty() => parse_order_id(raw),
        _ => Ok(next_client_order_id(prefix)),
    }
}

fn side_to_nautilus(side: Side) -> OrderSide {
    match side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    }
}

fn parse_amount(raw: &str) -> Result<Amount, CommandError> {
    Amount::from_str(raw.trim()).map_err(invalid)
}

fn parse_positive_decimal(raw: &str, label: &str) -> Result<Decimal, CommandError> {
    let val = Decimal::from_str_exact(raw.trim()).map_err(|e| invalid(format!("invalid {label}: {e}")))?;
    if val <= Decimal::ZERO {
        return Err(invalid(format!("{label} must be strictly positive")));
    }
    Ok(val)
}

fn parse_order_id(raw: &str) -> Result<ClientOrderId, CommandError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(CommandError::new(
            "invalid_argument",
            format!("Invalid order_id {raw:?}"),
        ));
    }
    Ok(ClientOrderId::from(trimmed))
}

fn normalize_price(instrument: &InstrumentAny, raw: Decimal) -> Result<Price, CommandError> {
    if raw <= Decimal::ZERO {
        return Err(invalid("Price must be strictly positive"));
    }
    let price = Price::from_decimal_dp(raw, instrument.price_precision()).map_err(invalid)?;
    let normalized = instrument.try_normalize_price(price).map_err(invalid)?;
    if normalized.as_decimal() <= Decimal::ZERO {
        return Err(invalid("Price must be positive at instrument tick size"));
    }
    Ok(normalized)
}

fn normalize_qty(instrument: &InstrumentAny, raw: Decimal) -> Result<Quantity, CommandError> {
    if raw <= Decimal::ZERO {
        return Err(invalid("Quantity must be strictly positive"));
    }
    let qty = instrument.try_make_qty_from_decimal(raw, Some(true)).map_err(invalid)?;
    if qty.is_zero() {
        return Err(invalid("Quantity must be positive at instrument step size"));
    }
    Ok(qty)
}

fn resolve_amount(
    ctx: &PlanContext<'_>,
    amount: Amount,
    ref_px: Price,
    reduce_only: bool,
) -> Result<Quantity, CommandError> {
    let base_dec = match amount {
        Amount::Base(d) => d,
        Amount::QuoteUsd(usd) => {
            if ref_px.as_decimal() <= Decimal::ZERO {
                return Err(invalid("Cannot convert USD amount without positive reference price"));
            }
            usd / ref_px.as_decimal()
        }
        Amount::Percent(pct) => {
            if reduce_only {
                let (_, pos_qty) = ctx
                    .open_position_qty
                    .ok_or_else(|| CommandError::new("no_open_position", "Percentage reduce_only requires an open position"))?;
                pos_qty * pct / Decimal::from(100)
            } else {
                let bal = ctx
                    .available_quote_balance
                    .filter(|b| *b > Decimal::ZERO)
                    .ok_or_else(|| CommandError::new("balance_unavailable", "Percentage sizing requires available balance"))?;
                (bal * pct / Decimal::from(100)) / ref_px.as_decimal()
            }
        }
    };
    normalize_qty(ctx.instrument, base_dec)
}

fn reference_market_price(ctx: &PlanContext<'_>, side: OrderSide) -> Result<Price, CommandError> {
    if let Some(q) = ctx.quote {
        let px = if side == OrderSide::Buy { q.ask_price } else { q.bid_price };
        if px.as_decimal() > Decimal::ZERO {
            return Ok(px);
        }
    }
    if let Some(mark) = ctx.mark_price
        && mark.as_decimal() > Decimal::ZERO
    {
        return Ok(mark);
    }
    Err(CommandError::new(
        "market_data_unavailable",
        "No live quote or mark price available to plan market order",
    ))
}

fn validate_slippage_bps(slippage_bps: Option<u32>) -> Result<(), CommandError> {
    if let Some(bps) = slippage_bps
        && bps > 10_000
    {
        return Err(CommandError::new(
            "invalid_slippage",
            "slippage_bps must be between 0 and 10000",
        ));
    }
    Ok(())
}

fn market_budget_notional_and_cap(
    instrument: &InstrumentAny,
    side: OrderSide,
    qty: Quantity,
    ref_price: Price,
    slippage_bps: Option<u32>,
) -> (Decimal, Option<Decimal>) {
    let bps = slippage_bps.unwrap_or(DEFAULT_MARKET_ORDER_SLIPPAGE_BPS);
    let is_buy = side == OrderSide::Buy;
    let derived = derive_market_order_limit_price(ref_price.as_decimal(), is_buy, instrument.price_precision(), bps);
    let notional = qty.as_decimal() * derived;
    (notional, is_buy.then_some(derived))
}

#[expect(clippy::too_many_arguments)]
fn make_stop_order(
    ctx: &PlanContext<'_>,
    cid: ClientOrderId,
    side: OrderSide,
    qty: Quantity,
    trigger_px: Price,
    limit_px: Option<Price>,
    reduce_only: bool,
    order_list_id: Option<OrderListId>,
) -> OrderAny {
    match limit_px {
        None => OrderAny::StopMarket(StopMarketOrder::new(
            ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, side, qty, trigger_px,
            TriggerType::MarkPrice, TimeInForce::Gtc, None, reduce_only, false, None, None, None,
            None, order_list_id, None, None, None, None, None, None, UUID4::new(), ctx.ts_init,
        )),
        Some(lpx) => OrderAny::StopLimit(StopLimitOrder::new(
            ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, side, qty, lpx, trigger_px,
            TriggerType::MarkPrice, TimeInForce::Gtc, None, false, reduce_only, false, None, None,
            None, None, order_list_id, None, None, None, None, None, None, UUID4::new(), ctx.ts_init,
        )),
    }
}

#[expect(clippy::too_many_arguments)]
fn make_take_order(
    ctx: &PlanContext<'_>,
    cid: ClientOrderId,
    side: OrderSide,
    qty: Quantity,
    trigger_px: Price,
    limit_px: Option<Price>,
    reduce_only: bool,
    order_list_id: Option<OrderListId>,
) -> OrderAny {
    match limit_px {
        None => OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
            ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, side, qty, trigger_px,
            TriggerType::MarkPrice, TimeInForce::Gtc, None, reduce_only, false, None, None, None,
            order_list_id, None, None, None, None, None, None, UUID4::new(), ctx.ts_init,
        )),
        Some(lpx) => OrderAny::LimitIfTouched(LimitIfTouchedOrder::new(
            ctx.trader_id, ctx.strategy_id, ctx.instrument.id(), cid, side, qty, lpx, trigger_px,
            TriggerType::MarkPrice, TimeInForce::Gtc, None, false, reduce_only, false, None, None,
            None, None, order_list_id, None, None, None, None, None, None, UUID4::new(), ctx.ts_init,
        )),
    }
}

fn trigger_notional_and_cap(
    instrument: &InstrumentAny,
    side: OrderSide,
    qty: Quantity,
    trigger_px: Price,
    limit_px: Option<Price>,
    cid: ClientOrderId,
    cap_map: &mut serde_json::Map<String, serde_json::Value>,
) -> (Decimal, Price) {
    match limit_px {
        Some(lpx) => (qty.as_decimal() * lpx.as_decimal(), lpx),
        None => {
            let (ntl, cap) = market_budget_notional_and_cap(instrument, side, qty, trigger_px, None);
            if let Some(c) = cap {
                cap_map.insert(cid.to_string(), json!(c.to_string()));
            }
            (ntl, trigger_px)
        }
    }
}

fn attach_ttl(params: &mut serde_json::Map<String, serde_json::Value>, ts_init: UnixNanos, ttl_ms: Option<u64>) {
    if let Some(ttl) = ttl_ms.filter(|&v| v > 0) {
        let base_ms = ts_init.as_millis();
        let expires = if base_ms > 0 {
            base_ms.saturating_add(ttl)
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(ttl, |d| u64::try_from(d.as_millis()).unwrap_or(0).saturating_add(ttl))
        };
        params.insert(PARAMS_EXPIRES_AFTER_MS.to_owned(), json!(expires));
    }
}

fn map_to_params(obj: serde_json::Map<String, serde_json::Value>) -> Option<Params> {
    if obj.is_empty() {
        None
    } else {
        serde_json::from_value(serde_json::Value::Object(obj)).ok()
    }
}

fn next_client_order_id(prefix: &str) -> ClientOrderId {
    ClientOrderId::from(format!("{prefix}-{}", UUID4::new()).as_str())
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::{InstrumentId, Symbol, Venue},
        instruments::CryptoPerpetual,
        types::Currency,
    };
    use super::*;

    fn btc_inst() -> InstrumentAny {
        let id = InstrumentId::new(Symbol::from("BTC-USD-PERP"), Venue::from("HYPERLIQUID"));
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::build_checked(
                id, Symbol::from("BTC"), Currency::BTC(), Currency::USD(), Currency::USDC(),
                false, 2, 4, Price::from("0.01"), Quantity::from("0.0001"),
                None, None, None, None, None, None, None, None, None, None, None, None,
                UnixNanos::from(1), UnixNanos::from(1),
            )
            .unwrap(),
        )
    }

    #[test]
    fn plans_limit_market_stop_and_close_commands_with_ttl() {
        let inst = btc_inst();
        let quote = QuoteTick::new(
            inst.id(), Price::from("50000.00"), Price::from("50001.00"),
            Quantity::from("2.0"), Quantity::from("2.0"),
            UnixNanos::from(1_000_000_000), UnixNanos::from(1_000_000_000),
        );
        let ctx = PlanContext {
            trader_id: TraderId::from("TRADER-001"),
            strategy_id: StrategyId::from("VELO-MANUAL-001"),
            instrument: &inst,
            quote: Some(quote),
            mark_price: None,
            available_quote_balance: Some(Decimal::from(10_000)),
            open_position_qty: Some((OrderSide::Buy, Decimal::from_str_exact("0.5").unwrap())),
            ts_init: UnixNanos::from(1_700_000_000_000_000_000),
        };

        let limit_cmd = Command::parse_repl("limit buy 500$ 49000 --post-only --ttl-ms 2500").unwrap();
        let PlannedSubmission::Single { order, params, risk } = OrderPlanner::plan_command(&limit_cmd, &ctx).unwrap() else {
            panic!("expected single limit");
        };
        assert!(order.is_post_only());
        assert_eq!(params.unwrap().get(PARAMS_EXPIRES_AFTER_MS).and_then(|v| v.as_u64()), Some(1_700_000_002_500));
        assert!(risk[0].is_resting_limit);

        let buy_cmd = Command::parse_repl("buy 0.1").unwrap();
        let PlannedSubmission::Single { order, risk, .. } = OrderPlanner::plan_command(&buy_cmd, &ctx).unwrap() else {
            panic!("expected single market");
        };
        assert_eq!(order.order_side(), OrderSide::Buy);
        assert!(!risk[0].is_resting_limit);

        let close_cmd = Command::parse_repl("close 50%").unwrap();
        let PlannedSubmission::Single { order, .. } = OrderPlanner::plan_command(&close_cmd, &ctx).unwrap() else {
            panic!("expected single close");
        };
        assert!(order.is_reduce_only());
        assert_eq!(order.order_side(), OrderSide::Sell);
        assert_eq!(order.quantity().as_decimal(), Decimal::from_str_exact("0.25").unwrap());
    }
}
