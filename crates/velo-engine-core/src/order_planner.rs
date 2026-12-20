//! Venue-agnostic order planner translating typed [`Command`] and [`StrategyTrade`] inputs
//! into standard Nautilus [`OrderAny`] submissions and [`ProposedRiskOrder`] descriptors.

use std::str::FromStr;

mod strategy_cache;
pub use strategy_cache::StrategySizing;

use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::QuoteTick,
    enums::{ContingencyType, OrderSide, TimeInForce, TriggerType},
    identifiers::{ClientOrderId, OrderListId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::{
        LimitIfTouchedOrder, LimitOrder, MarketIfTouchedOrder, MarketOrder, Order, OrderAny,
        StopLimitOrder, StopMarketOrder,
    },
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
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
    risk_guard::ProposedRiskOrder,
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
#[expect(
    clippy::large_enum_variant,
    reason = "Keep order planner output compact"
)]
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
    CancelAllOwned,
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

#[derive(Clone, Copy, Debug)]
pub struct ResolvedAmendment {
    pub price: Option<Price>,
    pub total: Quantity,
    pub remaining: Quantity,
}

impl OrderPlanner {
    /// Independent exits in a single submission share the strategy's net position.
    /// Contingent bracket children are sized from their parent instead.
    pub(crate) fn validate_strategy_reductions(
        position: Option<(OrderSide, Decimal)>,
        exits: impl IntoIterator<Item = (OrderSide, Decimal)>,
    ) -> Result<(), CommandError> {
        let mut remaining = position.map_or(Decimal::ZERO, |(_, qty)| qty);
        for (side, qty) in exits {
            let Some((held, _)) = position.filter(|(_, q)| *q > Decimal::ZERO) else {
                return Err(CommandError::new(
                    "no_open_position",
                    "A reduce-only order requires an open position owned by this strategy",
                ));
            };
            if !matches!(
                (held, side),
                (OrderSide::Buy, OrderSide::Sell) | (OrderSide::Sell, OrderSide::Buy)
            ) {
                return Err(invalid(
                    "Reduce-only side must oppose the strategy position",
                ));
            }
            if qty <= Decimal::ZERO || qty > remaining {
                return Err(invalid(
                    "Reduce-only quantity exceeds the available strategy position",
                ));
            }
            remaining -= qty;
        }
        Ok(())
    }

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
                sl,
                tp,
                ttl_ms,
                ..
            } => {
                let (sl_s, tp_s) = (sl.map(|d| d.to_string()), tp.map(|d| d.to_string()));
                let opts = EntryOpts {
                    ttl_ms: *ttl_ms,
                    explicit_cid: None,
                    sl: sl_s.as_deref(),
                    tp: tp_s.as_deref(),
                };
                Self::plan_market(
                    ctx,
                    side_to_nautilus(*side),
                    *amount,
                    *slippage_bps,
                    *reduce_only,
                    opts,
                )
            }
            Command::Limit {
                side,
                amount,
                price,
                tif,
                post_only,
                reduce_only,
                sl,
                tp,
                ttl_ms,
                ..
            } => {
                let (order_tif, po) = match (tif, *post_only) {
                    (Some(Tif::Ioc), true) => {
                        return Err(invalid("--post-only cannot be combined with --tif ioc"));
                    }
                    (Some(Tif::Ioc), false) => (TimeInForce::Ioc, false),
                    (Some(Tif::Alo), _) => (TimeInForce::Gtc, true),
                    (Some(Tif::Gtc) | None, po) => (TimeInForce::Gtc, po),
                };
                let (sl_s, tp_s) = (sl.map(|d| d.to_string()), tp.map(|d| d.to_string()));
                let opts = EntryOpts {
                    ttl_ms: *ttl_ms,
                    explicit_cid: None,
                    sl: sl_s.as_deref(),
                    tp: tp_s.as_deref(),
                };
                Self::plan_limit(
                    ctx,
                    side_to_nautilus(*side),
                    *amount,
                    *price,
                    (order_tif, po, *reduce_only),
                    opts,
                )
            }
            Command::Stop {
                side,
                amount,
                trigger,
                limit,
                reduce_only,
                ttl_ms,
                ..
            } => Self::plan_trigger(
                ctx,
                side_to_nautilus(*side),
                *amount,
                (*trigger, *limit, true),
                *reduce_only,
                *ttl_ms,
                None,
            ),
            Command::Take {
                side,
                amount,
                trigger,
                limit,
                reduce_only,
                ttl_ms,
                ..
            } => Self::plan_trigger(
                ctx,
                side_to_nautilus(*side),
                *amount,
                (*trigger, *limit, false),
                *reduce_only,
                *ttl_ms,
                None,
            ),
            Command::Close { amount, ttl_ms, .. } => Self::plan_close(ctx, *amount, *ttl_ms, None),
            _ => Err(CommandError::new(
                "unsupported_command",
                "Command is not a standard order submission",
            )),
        }
    }

    pub fn plan_strategy_trade(
        trade: &StrategyTrade,
        ctx: &PlanContext<'_>,
    ) -> Result<PlannedStrategyTrade, CommandError> {
        trade.check_target(ctx.instrument.id())?;
        let wrap = |r: Result<PlannedSubmission, CommandError>| {
            let submission = r?;
            if let PlannedSubmission::Single { order, .. } = &submission
                && order.is_reduce_only()
            {
                Self::validate_strategy_reductions(
                    ctx.open_position_qty,
                    [(order.order_side(), order.quantity().as_decimal())],
                )?;
            }
            Ok(PlannedStrategyTrade::Submit(Box::new(submission)))
        };
        match trade {
            StrategyTrade::Market {
                side,
                amount,
                slippage_bps,
                sl,
                tp,
                reduce_only,
                ttl_ms,
                client_order_id,
                ..
            } => {
                let opts = EntryOpts {
                    ttl_ms: *ttl_ms,
                    explicit_cid: client_order_id.as_deref(),
                    sl: sl.as_deref(),
                    tp: tp.as_deref(),
                };
                wrap(Self::plan_market(
                    ctx,
                    *side,
                    parse_amount(amount)?,
                    *slippage_bps,
                    *reduce_only,
                    opts,
                ))
            }
            StrategyTrade::Limit {
                side,
                amount,
                price,
                tif,
                sl,
                tp,
                reduce_only,
                ttl_ms,
                client_order_id,
                ..
            } => {
                let (order_tif, po) = strategy_tif(*tif);
                let opts = EntryOpts {
                    ttl_ms: *ttl_ms,
                    explicit_cid: client_order_id.as_deref(),
                    sl: sl.as_deref(),
                    tp: tp.as_deref(),
                };
                wrap(Self::plan_limit(
                    ctx,
                    *side,
                    parse_amount(amount)?,
                    parse_positive_decimal(price, "price")?,
                    (order_tif, po, *reduce_only),
                    opts,
                ))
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
                // A venue-wide close-position trigger would also close sibling
                // strategies. Bind a strategy stop to its current owned size.
                let amt = match amount.as_deref() {
                    Some(a) => parse_amount(a)?,
                    None => Amount::Base(
                        ctx.open_position_qty
                            .ok_or_else(|| {
                                CommandError::new(
                                    "no_open_position",
                                    "Whole-position stop requires a strategy position",
                                )
                            })?
                            .1,
                    ),
                };
                let trig = parse_positive_decimal(trigger, "trigger")?;
                let lim = limit_price
                    .as_deref()
                    .map(|s| parse_positive_decimal(s, "limit_price"))
                    .transpose()?;
                wrap(Self::plan_trigger(
                    ctx,
                    *side,
                    Some(amt),
                    (trig, lim, true),
                    *reduce_only || amount.is_none(),
                    *ttl_ms,
                    client_order_id.as_deref(),
                ))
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
                wrap(Self::plan_trigger(
                    ctx,
                    *side,
                    Some(amt),
                    (trig, lim, false),
                    *reduce_only,
                    *ttl_ms,
                    client_order_id.as_deref(),
                ))
            }
            StrategyTrade::Close {
                amount,
                ttl_ms,
                client_order_id,
                ..
            } => wrap(Self::plan_close(
                ctx,
                amount.as_deref().map(parse_amount).transpose()?,
                *ttl_ms,
                client_order_id.as_deref(),
            )),
            StrategyTrade::Batch {
                orders,
                ttl_ms,
                client_order_id,
                ..
            } => wrap(Self::plan_batch_with_options(
                orders,
                ctx,
                *ttl_ms,
                client_order_id.as_deref(),
            )),
            StrategyTrade::Cancel { order_id, .. } => Ok(PlannedStrategyTrade::Cancel {
                client_order_id: parse_order_id(order_id)?,
            }),
            StrategyTrade::BatchCancel { order_ids, .. } => {
                check_batch_len(order_ids.len(), "Batch cancel", "order IDs")?;
                let client_order_ids = order_ids
                    .iter()
                    .map(|oid| parse_order_id(oid))
                    .collect::<Result<_, _>>()?;
                Ok(PlannedStrategyTrade::BatchCancel { client_order_ids })
            }
            StrategyTrade::CancelAll { .. } => Ok(PlannedStrategyTrade::CancelAll),
            StrategyTrade::CancelAllOwned {} => Ok(PlannedStrategyTrade::CancelAllOwned),
            StrategyTrade::Amend {
                order_id,
                price,
                amount,
                ttl_ms,
                ..
            } => {
                let leg = plan_amend_leg(
                    ctx.instrument,
                    order_id,
                    price.as_deref(),
                    amount.as_deref(),
                )?;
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
                check_batch_len(modifies.len(), "Batch modify", "legs")?;
                let legs = modifies
                    .iter()
                    .map(|m| {
                        plan_amend_leg(
                            ctx.instrument,
                            &m.order_id,
                            m.price.as_deref(),
                            m.amount.as_deref(),
                        )
                    })
                    .collect::<Result<_, _>>()?;
                Ok(PlannedStrategyTrade::BatchModify {
                    legs,
                    ttl_ms: *ttl_ms,
                })
            }
        }
    }

    /// Resolve once against the same cached version used for admission. Passing
    /// the total explicitly also preserves partial fills between planning and send.
    pub fn resolve_amendment(
        order: &OrderAny,
        price: Option<Price>,
        remaining: Option<Quantity>,
    ) -> Result<ResolvedAmendment, CommandError> {
        let remaining = remaining.unwrap_or_else(|| order.leaves_qty());
        Ok(ResolvedAmendment {
            price: price.or_else(|| order.price()),
            total: Self::amendment_total_quantity(order, remaining)?,
            remaining,
        })
    }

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
        check_batch_len(legs.len(), "Batch order", "legs")?;
        let order_list_id = OrderListId::from(format!("OL-BATCH-{}", UUID4::new()).as_str());
        let (mut orders, mut risk) = (
            Vec::with_capacity(legs.len()),
            Vec::with_capacity(legs.len()),
        );
        let (mut slippage_by_cid, mut limit_cap_by_cid) = (Map::new(), Map::new());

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
                    let px =
                        normalize_price(ctx.instrument, parse_positive_decimal(price, "price")?)?;
                    let qty = resolve_amount(ctx, parse_amount(amount)?, px, *reduce_only)?;
                    let (order_tif, post_only) = strategy_tif(*tif);
                    let cid = resolve_client_order_id(leg_cloid.as_deref(), "BLT")?;
                    let order = make_limit_order(
                        ctx,
                        cid,
                        *side,
                        qty,
                        px,
                        (order_tif, post_only, *reduce_only),
                        Some(order_list_id),
                    );
                    risk.push(risk_for(
                        &order,
                        px,
                        qty.as_decimal() * px.as_decimal(),
                        !matches!(order_tif, TimeInForce::Ioc | TimeInForce::Fok),
                    ));
                    orders.push(order);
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
                    let (budget_ntl, bound) = market_budget_notional_and_cap(
                        ctx.instrument,
                        *side,
                        qty,
                        ref_px,
                        *slippage_bps,
                    );
                    limit_cap_by_cid.insert(cid.to_string(), json!(bound.to_string()));
                    let order =
                        make_market_order(ctx, cid, *side, qty, *reduce_only, Some(order_list_id));
                    risk.push(risk_for(&order, ref_px, budget_ntl, false));
                    orders.push(order);
                }
                StrategyBatchOrder::Stop {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                }
                | StrategyBatchOrder::Take {
                    side,
                    amount,
                    trigger,
                    limit_price,
                    reduce_only,
                } => {
                    let is_stop = matches!(leg, StrategyBatchOrder::Stop { .. });
                    let trig_px = normalize_price(
                        ctx.instrument,
                        parse_positive_decimal(trigger, "trigger")?,
                    )?;
                    let lim_px = limit_price
                        .as_deref()
                        .map(|s| {
                            normalize_price(
                                ctx.instrument,
                                parse_positive_decimal(s, "limit_price")?,
                            )
                        })
                        .transpose()?;
                    let qty = resolve_amount(ctx, parse_amount(amount)?, trig_px, *reduce_only)?;
                    let cid = resolve_client_order_id(
                        leg_cloid.as_deref(),
                        if is_stop { "BST" } else { "BTP" },
                    )?;
                    let order = make_trigger_order(
                        ctx,
                        cid,
                        *side,
                        qty,
                        (trig_px, lim_px, is_stop),
                        *reduce_only,
                        Some(order_list_id),
                    );
                    let (ntl, eff_px) = trigger_notional_and_cap(
                        ctx.instrument,
                        *side,
                        qty,
                        trig_px,
                        lim_px,
                        cid,
                        &mut limit_cap_by_cid,
                    );
                    risk.push(risk_for(&order, eff_px, ntl, false));
                    orders.push(order);
                }
            }
        }

        // An ordinary leg can fill before the independent reduce-only legs.
        // Opposite-side orders cannot be relied upon to replenish the position.
        if let Some(exit) = risk.iter().find(|r| r.reduce_only) {
            Self::validate_strategy_reductions(
                ctx.open_position_qty,
                risk.iter()
                    .filter(|r| r.reduce_only || r.side == exit.side)
                    .map(|r| (r.side, r.quantity)),
            )?;
        }
        let mut params_obj = Map::new();
        params_obj.insert(PARAMS_GROUPING.to_owned(), json!("na"));
        if !slippage_by_cid.is_empty() {
            params_obj.insert(
                PARAMS_ORDER_SLIPPAGE_BPS.to_owned(),
                Value::Object(slippage_by_cid),
            );
        }
        if !limit_cap_by_cid.is_empty() {
            params_obj.insert(
                PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                Value::Object(limit_cap_by_cid),
            );
        }
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let params: Params = serde_json::from_value(Value::Object(params_obj)).unwrap();
        Ok(PlannedSubmission::List {
            orders,
            params: Some(params),
            risk,
        })
    }

    fn plan_market(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: Amount,
        slippage_bps: Option<u32>,
        reduce_only: bool,
        opts: EntryOpts<'_>,
    ) -> Result<PlannedSubmission, CommandError> {
        validate_slippage_bps(slippage_bps)?;
        let ref_px = reference_market_price(ctx, side)?;
        let qty = resolve_amount(ctx, amount, ref_px, reduce_only)?;
        let cid = resolve_client_order_id(opts.explicit_cid, "MKT")?;
        let (budget_ntl, bound) =
            market_budget_notional_and_cap(ctx.instrument, side, qty, ref_px, slippage_bps);

        let mut params_obj = Map::new();
        if let Some(bps) = slippage_bps {
            params_obj.insert("market_order_slippage_bps".to_owned(), json!(bps));
        }
        let mut cap_map = Map::new();
        cap_map.insert(cid.to_string(), json!(bound.to_string()));
        attach_ttl(&mut params_obj, ctx.ts_init, opts.ttl_ms);

        if opts.sl.is_none() && opts.tp.is_none() {
            params_obj.insert(
                PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                Value::Object(cap_map),
            );
            let order = make_market_order(ctx, cid, side, qty, reduce_only, None);
            let risk = vec![risk_for(&order, ref_px, budget_ntl, false)];
            return Ok(PlannedSubmission::Single {
                order,
                params: map_to_params(params_obj),
                risk,
            });
        }
        let tpsl = plan_tpsl_children(
            ctx,
            (side, qty, ref_px, reduce_only),
            cid,
            opts,
            &mut cap_map,
        )?;
        params_obj.insert(
            PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
            Value::Object(cap_map),
        );
        let entry = OrderAny::Market(MarketOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            side,
            qty,
            TimeInForce::Ioc,
            UUID4::new(),
            ctx.ts_init,
            false,
            false,
            Some(ContingencyType::Oto),
            Some(tpsl.ol_id),
            Some(tpsl.child_ids),
            None,
            None,
            None,
            None,
            None,
        ));
        let mut risk = Vec::with_capacity(1 + tpsl.risk.len());
        risk.push(risk_for(&entry, ref_px, budget_ntl, false));
        risk.extend(tpsl.risk);
        let mut orders = Vec::with_capacity(1 + tpsl.children.len());
        orders.push(entry);
        orders.extend(tpsl.children);
        Ok(PlannedSubmission::List {
            orders,
            params: map_to_params(params_obj),
            risk,
        })
    }

    fn plan_limit(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: Amount,
        raw_price: Decimal,
        flags: (TimeInForce, bool, bool),
        opts: EntryOpts<'_>,
    ) -> Result<PlannedSubmission, CommandError> {
        let (tif, post_only, reduce_only) = flags;
        let px = normalize_price(ctx.instrument, raw_price)?;
        let qty = resolve_amount(ctx, amount, px, reduce_only)?;
        let cid = resolve_client_order_id(opts.explicit_cid, "LMT")?;
        let mut params_obj = Map::new();
        attach_ttl(&mut params_obj, ctx.ts_init, opts.ttl_ms);
        let resting = !matches!(tif, TimeInForce::Ioc | TimeInForce::Fok);

        if opts.sl.is_none() && opts.tp.is_none() {
            let order = make_limit_order(ctx, cid, side, qty, px, flags, None);
            let risk = vec![risk_for(
                &order,
                px,
                qty.as_decimal() * px.as_decimal(),
                resting,
            )];
            return Ok(PlannedSubmission::Single {
                order,
                params: map_to_params(params_obj),
                risk,
            });
        }
        let mut cap_map = Map::new();
        let tpsl = plan_tpsl_children(ctx, (side, qty, px, reduce_only), cid, opts, &mut cap_map)?;
        if !cap_map.is_empty() {
            params_obj.insert(
                PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                Value::Object(cap_map),
            );
        }
        let entry = OrderAny::Limit(LimitOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            side,
            qty,
            px,
            tif,
            None,
            post_only,
            false,
            false,
            None,
            None,
            None,
            Some(ContingencyType::Oto),
            Some(tpsl.ol_id),
            Some(tpsl.child_ids),
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        ));
        let mut risk = Vec::with_capacity(1 + tpsl.risk.len());
        risk.push(risk_for(
            &entry,
            px,
            qty.as_decimal() * px.as_decimal(),
            resting,
        ));
        risk.extend(tpsl.risk);
        let mut orders = Vec::with_capacity(1 + tpsl.children.len());
        orders.push(entry);
        orders.extend(tpsl.children);
        Ok(PlannedSubmission::List {
            orders,
            params: map_to_params(params_obj),
            risk,
        })
    }

    fn plan_trigger(
        ctx: &PlanContext<'_>,
        side: OrderSide,
        amount: Option<Amount>,
        spec: (Decimal, Option<Decimal>, bool),
        reduce_only: bool,
        ttl_ms: Option<u64>,
        explicit_cid: Option<&str>,
    ) -> Result<PlannedSubmission, CommandError> {
        let (raw_trigger, raw_limit, is_stop) = spec;
        let trig_px = normalize_price(ctx.instrument, raw_trigger)?;
        let lim_px = raw_limit
            .map(|d| normalize_price(ctx.instrument, d))
            .transpose()?;
        let (qty, effective_reduce_only, close_position) = match amount {
            Some(amt) => (
                resolve_amount(ctx, amt, trig_px, reduce_only)?,
                reduce_only,
                false,
            ),
            None => {
                let Some((pos_side, pos_qty)) = ctx.open_position_qty else {
                    return Err(CommandError::new(
                        "no_open_position",
                        "Whole-position stop requires an open position",
                    ));
                };
                if pos_side == side {
                    return Err(invalid(
                        "Whole-position stop side must oppose open position",
                    ));
                }
                (normalize_qty(ctx.instrument, pos_qty)?, true, true)
            }
        };
        let cid = resolve_client_order_id(explicit_cid, if is_stop { "STP" } else { "TKP" })?;
        let order = make_trigger_order(
            ctx,
            cid,
            side,
            qty,
            (trig_px, lim_px, is_stop),
            effective_reduce_only,
            None,
        );
        let mut params_obj = Map::new();
        if close_position {
            params_obj.insert(PARAMS_CLOSE_POSITION.to_owned(), json!(true));
        }
        let mut cap_map = Map::new();
        let (ntl, eff_px) = trigger_notional_and_cap(
            ctx.instrument,
            side,
            qty,
            trig_px,
            lim_px,
            cid,
            &mut cap_map,
        );
        if !cap_map.is_empty() {
            params_obj.insert(
                PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
                Value::Object(cap_map),
            );
        }
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let risk = vec![risk_for(&order, eff_px, ntl, false)];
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
        let Some((pos_side, pos_qty)) = ctx.open_position_qty.filter(|(_, q)| *q > Decimal::ZERO)
        else {
            return Err(CommandError::new(
                "no_open_position",
                "No open position to close",
            ));
        };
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
        let (budget_ntl, bound) =
            market_budget_notional_and_cap(ctx.instrument, close_side, qty, ref_px, None);
        let mut params_obj = Map::new();
        params_obj.insert(
            PARAMS_ORDER_LIMIT_PRICE_CAP.to_owned(),
            json!({cid.to_string(): bound.to_string()}),
        );
        attach_ttl(&mut params_obj, ctx.ts_init, ttl_ms);
        let order = make_market_order(ctx, cid, close_side, qty, true, None);
        let risk = vec![risk_for(&order, ref_px, budget_ntl, false)];
        Ok(PlannedSubmission::Single {
            order,
            params: map_to_params(params_obj),
            risk,
        })
    }
}

#[derive(Clone, Copy)]
struct EntryOpts<'a> {
    ttl_ms: Option<u64>,
    explicit_cid: Option<&'a str>,
    sl: Option<&'a str>,
    tp: Option<&'a str>,
}

struct PlannedTpsl {
    ol_id: OrderListId,
    child_ids: Vec<ClientOrderId>,
    children: Vec<OrderAny>,
    risk: Vec<ProposedRiskOrder>,
}

fn plan_tpsl_children(
    ctx: &PlanContext<'_>,
    entry: (OrderSide, Quantity, Price, bool),
    entry_cid: ClientOrderId,
    opts: EntryOpts<'_>,
    cap_map: &mut Map<String, Value>,
) -> Result<PlannedTpsl, CommandError> {
    let (side, qty, entry_ref, reduce_only) = entry;
    if reduce_only {
        return Err(invalid("Bracket sl/tp cannot be combined with reduce_only"));
    }
    let sl_px = opts
        .sl
        .map(|s| normalize_price(ctx.instrument, parse_positive_decimal(s, "sl")?))
        .transpose()?;
    let tp_px = opts
        .tp
        .map(|s| normalize_price(ctx.instrument, parse_positive_decimal(s, "tp")?))
        .transpose()?;
    let is_buy = side == OrderSide::Buy;
    if let Some(sl) = sl_px
        && ((is_buy && sl >= entry_ref) || (!is_buy && sl <= entry_ref))
    {
        return Err(invalid(if is_buy {
            "Buy stop-loss must be below entry price"
        } else {
            "Sell stop-loss must be above entry price"
        }));
    }
    if let Some(tp) = tp_px
        && ((is_buy && tp <= entry_ref) || (!is_buy && tp >= entry_ref))
    {
        return Err(invalid(if is_buy {
            "Buy take-profit must be above entry price"
        } else {
            "Sell take-profit must be below entry price"
        }));
    }
    let exit_side = if is_buy {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let ol_id = OrderListId::from(format!("OL-TPSL-{}", UUID4::new()).as_str());
    let tp_cid = tp_px
        .map(|_| {
            resolve_client_order_id(
                opts.explicit_cid.map(|b| format!("{b}-tp")).as_deref(),
                "BTP",
            )
        })
        .transpose()?;
    let sl_cid = sl_px
        .map(|_| {
            resolve_client_order_id(
                opts.explicit_cid.map(|b| format!("{b}-sl")).as_deref(),
                "BSL",
            )
        })
        .transpose()?;
    let (mut child_ids, mut children, mut risk) = (
        Vec::with_capacity(2),
        Vec::with_capacity(2),
        Vec::with_capacity(2),
    );
    if let (Some(px), Some(cid)) = (tp_px, tp_cid) {
        let linked = sl_cid.map(|s| vec![s]);
        let ord = OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            exit_side,
            qty,
            px,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            true,
            false,
            None,
            None,
            Some(ContingencyType::Oco),
            Some(ol_id),
            linked,
            Some(entry_cid),
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        ));
        let (ntl, eff_px) =
            trigger_notional_and_cap(ctx.instrument, exit_side, qty, px, None, cid, cap_map);
        risk.push(risk_for(&ord, eff_px, ntl, false));
        child_ids.push(cid);
        children.push(ord);
    }
    if let (Some(px), Some(cid)) = (sl_px, sl_cid) {
        let linked = tp_cid.map(|t| vec![t]);
        let ord = OrderAny::StopMarket(StopMarketOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            exit_side,
            qty,
            px,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            true,
            false,
            None,
            None,
            None,
            Some(ContingencyType::Oco),
            Some(ol_id),
            linked,
            Some(entry_cid),
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        ));
        let (ntl, eff_px) =
            trigger_notional_and_cap(ctx.instrument, exit_side, qty, px, None, cid, cap_map);
        risk.push(risk_for(&ord, eff_px, ntl, false));
        child_ids.push(cid);
        children.push(ord);
    }
    Ok(PlannedTpsl {
        ol_id,
        child_ids,
        children,
        risk,
    })
}

fn check_batch_len(len: usize, label: &str, unit: &str) -> Result<(), CommandError> {
    if len == 0 || len > MAX_BATCH_ORDERS {
        return Err(invalid(format!(
            "{label} requires between 1 and {MAX_BATCH_ORDERS} {unit}, got {len}"
        )));
    }
    Ok(())
}

fn strategy_tif(tif: Option<StrategyTimeInForce>) -> (TimeInForce, bool) {
    match tif {
        Some(StrategyTimeInForce::Ioc) => (TimeInForce::Ioc, false),
        Some(StrategyTimeInForce::Alo) => (TimeInForce::Gtc, true),
        Some(StrategyTimeInForce::Gtc) | None => (TimeInForce::Gtc, false),
    }
}

fn risk_for(
    order: &OrderAny,
    price: Price,
    notional: Decimal,
    is_resting_limit: bool,
) -> ProposedRiskOrder {
    ProposedRiskOrder {
        client_order_id: order.client_order_id(),
        instrument_id: order.instrument_id(),
        strategy_id: Some(order.strategy_id()),
        side: order.order_side(),
        price,
        quantity: order.quantity().as_decimal(),
        reduce_only: order.is_reduce_only(),
        notional: Some(notional),
        is_resting_limit,
    }
}

fn make_market_order(
    ctx: &PlanContext<'_>,
    cid: ClientOrderId,
    side: OrderSide,
    qty: Quantity,
    reduce_only: bool,
    order_list_id: Option<OrderListId>,
) -> OrderAny {
    OrderAny::Market(MarketOrder::new(
        ctx.trader_id,
        ctx.strategy_id,
        ctx.instrument.id(),
        cid,
        side,
        qty,
        TimeInForce::Ioc,
        UUID4::new(),
        ctx.ts_init,
        reduce_only,
        false,
        None,
        order_list_id,
        None,
        None,
        None,
        None,
        None,
        None,
    ))
}

fn make_limit_order(
    ctx: &PlanContext<'_>,
    cid: ClientOrderId,
    side: OrderSide,
    qty: Quantity,
    px: Price,
    flags: (TimeInForce, bool, bool),
    order_list_id: Option<OrderListId>,
) -> OrderAny {
    OrderAny::Limit(LimitOrder::new(
        ctx.trader_id,
        ctx.strategy_id,
        ctx.instrument.id(),
        cid,
        side,
        qty,
        px,
        flags.0,
        None,
        flags.1,
        flags.2,
        false,
        None,
        None,
        None,
        None,
        order_list_id,
        None,
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        ctx.ts_init,
    ))
}

fn make_trigger_order(
    ctx: &PlanContext<'_>,
    cid: ClientOrderId,
    side: OrderSide,
    qty: Quantity,
    spec: (Price, Option<Price>, bool),
    reduce_only: bool,
    order_list_id: Option<OrderListId>,
) -> OrderAny {
    let (trig, lim, is_stop) = spec;
    match (is_stop, lim) {
        (true, None) => OrderAny::StopMarket(StopMarketOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            side,
            qty,
            trig,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            reduce_only,
            false,
            None,
            None,
            None,
            None,
            order_list_id,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        )),
        (true, Some(lpx)) => OrderAny::StopLimit(StopLimitOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            side,
            qty,
            lpx,
            trig,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            false,
            reduce_only,
            false,
            None,
            None,
            None,
            None,
            order_list_id,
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
            trig,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            reduce_only,
            false,
            None,
            None,
            None,
            order_list_id,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        )),
        (false, Some(lpx)) => OrderAny::LimitIfTouched(LimitIfTouchedOrder::new(
            ctx.trader_id,
            ctx.strategy_id,
            ctx.instrument.id(),
            cid,
            side,
            qty,
            lpx,
            trig,
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            false,
            reduce_only,
            false,
            None,
            None,
            None,
            None,
            order_list_id,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            ctx.ts_init,
        )),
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
    let price = price
        .map(|s| normalize_price(instrument, parse_positive_decimal(s, "price")?))
        .transpose()?;
    let remaining_quantity = amount
        .map(|s| normalize_qty(instrument, parse_positive_decimal(s, "amount")?))
        .transpose()?;
    Ok(PlannedAmendLeg {
        client_order_id,
        price,
        remaining_quantity,
    })
}

fn resolve_client_order_id(
    explicit: Option<&str>,
    prefix: &str,
) -> Result<ClientOrderId, CommandError> {
    match explicit {
        Some(raw) if !raw.trim().is_empty() => parse_order_id(raw),
        _ => Ok(ClientOrderId::from(
            format!("{prefix}-{}", UUID4::new()).as_str(),
        )),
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
    let val = Decimal::from_str_exact(raw.trim())
        .map_err(|e| invalid(format!("invalid {label}: {e}")))?;
    if val <= Decimal::ZERO {
        return Err(invalid(format!("{label} must be strictly positive")));
    }
    Ok(val)
}

fn parse_order_id(raw: &str) -> Result<ClientOrderId, CommandError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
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
    let qty = instrument
        .try_make_qty_from_decimal(raw, Some(true))
        .map_err(invalid)?;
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
                return Err(invalid(
                    "Cannot convert USD amount without positive reference price",
                ));
            }
            usd / ref_px.as_decimal()
        }
        Amount::Percent(pct) if reduce_only => {
            let (_, pos_qty) = ctx.open_position_qty.ok_or_else(|| {
                CommandError::new(
                    "no_open_position",
                    "Percentage reduce_only requires an open position",
                )
            })?;
            pos_qty * pct / Decimal::from(100)
        }
        Amount::Percent(pct) => {
            let bal = ctx
                .available_quote_balance
                .filter(|b| *b > Decimal::ZERO)
                .ok_or_else(|| {
                    CommandError::new(
                        "balance_unavailable",
                        "Percentage sizing requires available balance",
                    )
                })?;
            (bal * pct / Decimal::from(100)) / ref_px.as_decimal()
        }
    };
    normalize_qty(ctx.instrument, base_dec)
}

fn reference_market_price(ctx: &PlanContext<'_>, side: OrderSide) -> Result<Price, CommandError> {
    if let Some(q) = ctx.quote {
        let px = if side == OrderSide::Buy {
            q.ask_price
        } else {
            q.bid_price
        };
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
) -> (Decimal, Decimal) {
    let bps = slippage_bps.unwrap_or(DEFAULT_MARKET_ORDER_SLIPPAGE_BPS);
    let is_buy = side == OrderSide::Buy;
    let reference = ref_price.as_decimal();
    let cap = |bps| {
        derive_market_order_limit_price(reference, is_buy, instrument.price_precision(), bps)
            // At 10,000 bps SELL, the lowest executable price is still one tick.
            .max(instrument.price_increment().as_decimal())
    };
    let derived = cap(bps);
    // Five significant digits can round even the zero-slippage sell above
    // reference. Keep that floor when a wider bound moves back below it.
    let zero_cap = if bps == 0 { derived } else { cap(0) };
    let risk_price = derived.max(reference).max(zero_cap);
    (qty.as_decimal() * risk_price, derived)
}

fn trigger_notional_and_cap(
    instrument: &InstrumentAny,
    side: OrderSide,
    qty: Quantity,
    trigger_px: Price,
    limit_px: Option<Price>,
    cid: ClientOrderId,
    cap_map: &mut Map<String, Value>,
) -> (Decimal, Price) {
    match limit_px {
        Some(lpx) => (qty.as_decimal() * lpx.as_decimal(), lpx),
        None => {
            let (ntl, cap) =
                market_budget_notional_and_cap(instrument, side, qty, trigger_px, None);
            cap_map.insert(cid.to_string(), json!(cap.to_string()));
            (ntl, trigger_px)
        }
    }
}

fn attach_ttl(params: &mut Map<String, Value>, ts_init: UnixNanos, ttl_ms: Option<u64>) {
    if let Some(ttl) = ttl_ms.filter(|&v| v > 0) {
        let base_ms = ts_init.as_millis();
        let expires = if base_ms > 0 {
            base_ms.saturating_add(ttl)
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(ttl, |d| {
                    u64::try_from(d.as_millis())
                        .unwrap_or(0)
                        .saturating_add(ttl)
                })
        };
        params.insert(PARAMS_EXPIRES_AFTER_MS.to_owned(), json!(expires));
    }
}

fn map_to_params(obj: Map<String, Value>) -> Option<Params> {
    if obj.is_empty() {
        None
    } else {
        serde_json::from_value(Value::Object(obj)).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{params::approved_order_price, risk_guard::VeloRiskGuard};
    use nautilus_common::cache::Cache;
    use nautilus_model::{
        enums::{LiquiditySide, OrderType},
        events::{
            OrderAccepted, OrderCanceled, OrderEventAny, OrderFilled, OrderPendingCancel,
            OrderPendingUpdate, OrderSubmitted, OrderTriggered,
        },
        identifiers::{AccountId, InstrumentId, Symbol, TradeId, Venue, VenueOrderId},
        instruments::CryptoPerpetual,
        types::Currency,
    };
    use velo_storage::{PersistedRiskConfig, StrategyRiskLimit};

    fn btc_inst() -> InstrumentAny {
        let id = InstrumentId::new(Symbol::from("BTC-USD-PERP"), Venue::from("HYPERLIQUID"));
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::build_checked(
                id,
                Symbol::from("BTC"),
                Currency::BTC(),
                Currency::USD(),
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
                UnixNanos::from(1),
                UnixNanos::from(1),
            )
            .unwrap(),
        )
    }

    fn market_context(instrument: &InstrumentAny) -> PlanContext<'_> {
        PlanContext {
            trader_id: TraderId::from("TRADER-001"),
            strategy_id: StrategyId::from("VELO-MANUAL-001"),
            instrument,
            quote: Some(QuoteTick::new(
                instrument.id(),
                Price::from("50000.00"),
                Price::from("50001.00"),
                Quantity::from("2.0"),
                Quantity::from("2.0"),
                UnixNanos::from(1_000_000_000),
                UnixNanos::from(1_000_000_000),
            )),
            mark_price: None,
            available_quote_balance: Some(Decimal::from(10_000)),
            open_position_qty: None,
            ts_init: UnixNanos::from(1_000_000_000),
        }
    }

    fn check_market_limits(risk: &[ProposedRiskOrder], budget: Decimal, input: &str) {
        let cent = Decimal::new(1, 2);
        for limit in [Decimal::from(499), budget - cent, budget, budget + cent] {
            let mut strategy_cfg = PersistedRiskConfig::default();
            strategy_cfg.per_strategy.insert(
                "VELO-MANUAL-001".into(),
                StrategyRiskLimit {
                    max_order_notional: Some(limit),
                    ..Default::default()
                },
            );
            let order_cfg = PersistedRiskConfig {
                max_order_notional: Some(limit),
                ..Default::default()
            };
            let account_cfg = PersistedRiskConfig {
                max_account_exposure: Some(limit),
                ..Default::default()
            };
            for (config, code, reason) in [
                (order_cfg, "risk_order_limit", "Order notional"),
                (account_cfg, "risk_limit_exceeded", "Account exposure"),
                (
                    strategy_cfg,
                    "risk_limit_exceeded",
                    "Strategy VELO-MANUAL-001 order notional",
                ),
            ] {
                let gate = VeloRiskGuard::in_memory_with_config(config).unwrap();
                let result = gate.admit(risk);
                if limit < budget {
                    let err = result.unwrap_err();
                    assert_eq!(err.code, code, "{input} {limit}");
                    assert!(err.message.starts_with(reason), "{input} {err:?}");
                    assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                } else {
                    result.unwrap();
                    assert_eq!(gate.status().total_open_notional, budget, "{input} {limit}");
                }
            }
        }
    }

    #[test]
    fn market_slippage_preserves_execution_caps_and_never_discounts_risk() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        // For 0.01 BTC, the risk price in dollars is also the budget in cents.
        for (flags, buy_cap, sell_cap) in [
            (" --slippage-bps 0", 50001, 50000),
            (" --slippage-bps 1", 50006, 49995),
            ("", 50251, 49750),
            (" --slippage-bps 50", 50251, 49750),
        ] {
            for (side, cap, cents) in [("buy", buy_cap, buy_cap), ("sell", sell_cap, 50000)] {
                let input = format!("market {side} 0.01{flags}");
                let cmd = Command::parse_repl(&input).unwrap();
                let PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                } = OrderPlanner::plan_command(&cmd, &ctx).unwrap()
                else {
                    panic!("expected single market order")
                };
                let budget = Decimal::new(cents, 2);
                assert_eq!(
                    approved_order_price(params.as_ref(), order.client_order_id().as_str()),
                    Some(cap.into()),
                    "{input}"
                );
                assert_eq!(risk[0].notional, Some(budget), "{input}");
                check_market_limits(&risk, budget, &input);
            }
        }
    }

    #[test]
    fn rounded_market_budget_is_monotone_across_all_slippage_steps() {
        let inst = btc_inst();
        let qty = Quantity::from("0.01");
        // Exercise a change of significant-digit scale, rounding in each direction,
        // and the one-tick floor at the extreme end of the sell range.
        for reference in ["100006.00", "99999.99", "1234.56", "1234.54", "0.06"] {
            let px = Price::from(reference);
            for side in [OrderSide::Buy, OrderSide::Sell] {
                let mut previous = qty.as_decimal() * px.as_decimal();
                for bps in 0..=10_000 {
                    let (budget, cap) =
                        market_budget_notional_and_cap(&inst, side, qty, px, Some(bps));
                    assert!(
                        budget >= previous,
                        "{side} {reference} {bps}: {budget} < {previous}"
                    );
                    assert!(budget >= qty.as_decimal() * cap);
                    previous = budget;
                }
            }
        }
    }

    #[test]
    fn sell_budget_retains_zero_slippage_rounding_without_changing_signed_prices() {
        let inst = btc_inst();
        let mut ctx = market_context(&inst);
        for (bid, ask, caps, budget) in [
            (
                "100006.00",
                "100008.00",
                ["100010", "99996", "99506"],
                "1000.10",
            ),
            (
                "1234.56",
                "1234.58",
                ["1234.6", "1234.4", "1228.4"],
                "12.346",
            ),
        ] {
            let quote = ctx.quote.as_mut().unwrap();
            quote.bid_price = Price::from(bid);
            quote.ask_price = Price::from(ask);
            let budget = Decimal::from_str_exact(budget).unwrap();
            for (bps, cap) in [0, 1, 50].into_iter().zip(caps) {
                let input = format!("market sell 0.01 --slippage-bps {bps}");
                let cmd = Command::parse_repl(&input).unwrap();
                let PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                } = OrderPlanner::plan_command(&cmd, &ctx).unwrap()
                else {
                    panic!("expected sell")
                };
                assert_eq!(
                    approved_order_price(params.as_ref(), order.client_order_id().as_str()),
                    Some(Decimal::from_str_exact(cap).unwrap())
                );
                assert_eq!(risk[0].notional, Some(budget));
                check_market_limits(&risk, budget, &input);
            }
            let legs = [
                StrategyBatchOrder::Market {
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    slippage_bps: Some(1),
                    reduce_only: false,
                },
                StrategyBatchOrder::Stop {
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    trigger: bid.into(),
                    limit_price: None,
                    reduce_only: false,
                },
            ];
            let PlannedSubmission::List {
                orders,
                params,
                risk,
            } = OrderPlanner::plan_batch(&legs, &ctx).unwrap()
            else {
                panic!("expected batch")
            };
            for i in 0..2 {
                assert_eq!(risk[i].notional, Some(budget));
                assert_eq!(
                    approved_order_price(params.as_ref(), orders[i].client_order_id().as_str()),
                    Some(Decimal::from_str_exact(caps[i + 1]).unwrap())
                );
            }
            let gate = VeloRiskGuard::in_memory();
            gate.admit(&risk).unwrap();
            assert_eq!(gate.status().total_open_notional, budget * Decimal::TWO);
        }
    }

    #[test]
    fn batch_market_and_stop_market_reserve_reference_values_per_instrument() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let legs = [
            StrategyBatchOrder::Market {
                side: OrderSide::Sell,
                amount: "0.01".into(),
                slippage_bps: Some(1),
                reduce_only: false,
            },
            StrategyBatchOrder::Stop {
                side: OrderSide::Sell,
                amount: "0.01".into(),
                trigger: "50000".into(),
                limit_price: None,
                reduce_only: false,
            },
        ];
        let PlannedSubmission::List {
            orders,
            params,
            risk,
        } = OrderPlanner::plan_batch(&legs, &ctx).unwrap()
        else {
            panic!("expected batch")
        };
        for (i, cap) in [49995, 49750].into_iter().enumerate() {
            assert_eq!(
                approved_order_price(params.as_ref(), orders[i].client_order_id().as_str()),
                Some(cap.into())
            );
            assert_eq!(risk[i].notional, Some(500.into()));
        }
        let market_gate = |limit: i64| {
            VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
                max_market_exposure: Some(limit.into()),
                ..Default::default()
            })
            .unwrap()
        };
        let gate = market_gate(999);
        assert_eq!(gate.admit(&risk).unwrap_err().code, "risk_market_limit");
        assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
        let gate = market_gate(1000);
        gate.admit(&risk).unwrap();
        assert_eq!(gate.status().total_open_notional, Decimal::from(1000));

        let stop = StrategyTrade::Stop {
            instrument_id: inst.id(),
            side: OrderSide::Sell,
            amount: Some("0.01".into()),
            trigger: "50000".into(),
            limit_price: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        };
        let PlannedStrategyTrade::Submit(sub) =
            OrderPlanner::plan_strategy_trade(&stop, &ctx).unwrap()
        else {
            panic!("expected strategy submission")
        };
        let PlannedSubmission::Single {
            order,
            params,
            risk,
        } = *sub
        else {
            panic!("expected stop market")
        };
        assert_eq!(
            approved_order_price(params.as_ref(), order.client_order_id().as_str()),
            Some(49750.into())
        );
        assert_eq!(risk[0].notional, Some(500.into()));
        assert_eq!(
            market_gate(499).admit(&risk).unwrap_err().code,
            "risk_market_limit"
        );
    }

    fn accepted_conditional_order(order: OrderAny) -> (Cache, OrderTriggered) {
        accepted_conditional_order_for(
            order,
            AccountId::from("HYPERLIQUID-001"),
            VenueOrderId::from("101"),
        )
    }

    fn accepted_conditional_order_for(
        order: OrderAny,
        account: AccountId,
        venue_id: VenueOrderId,
    ) -> (Cache, OrderTriggered) {
        let (trader, sid, inst, cid) = (
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
        );
        let ts = UnixNanos::from(1_000_000_000);
        let mut cache = Cache::default();
        cache.add_order(order, None, None, false).unwrap();
        cache
            .update_order(&OrderEventAny::Submitted(OrderSubmitted::new(
                trader,
                sid,
                inst,
                cid,
                account,
                UUID4::new(),
                ts,
                ts,
            )))
            .unwrap();
        cache
            .update_order(&OrderEventAny::Accepted(OrderAccepted::new(
                trader,
                sid,
                inst,
                cid,
                venue_id,
                account,
                UUID4::new(),
                ts,
                ts,
                false,
            )))
            .unwrap();
        let triggered = OrderTriggered::new(
            trader,
            sid,
            inst,
            cid,
            UUID4::new(),
            ts,
            ts,
            false,
            Some(venue_id),
            Some(account),
        );
        (cache, triggered)
    }

    #[test]
    fn triggered_limit_preserves_both_sides_and_blocks_later_orders_and_amends() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let (exit, bid) = (OrderSide::Sell, OrderSide::Buy);
        let qty = Quantity::from("0.01");
        let cid = ClientOrderId::from("STOP");
        let limit = Price::from("49994");
        let stop = make_trigger_order(
            &ctx,
            cid,
            exit,
            qty,
            (Price::from("49995"), Some(limit), true),
            true,
            None,
        );
        let pending = risk_for(&stop, limit, qty.as_decimal() * limit.as_decimal(), false);
        let contra = |name: &str, price: &str| {
            let px = Price::from(price);
            let order = make_limit_order(
                &ctx,
                ClientOrderId::from(name),
                bid,
                qty,
                px,
                (TimeInForce::Gtc, false, false),
                None,
            );
            risk_for(&order, px, qty.as_decimal() * px.as_decimal(), true)
        };
        let (mut cache, event) = accepted_conditional_order(stop);
        let gate = VeloRiskGuard::in_memory();
        let existing = contra("B1", "49995");
        gate.admit(std::slice::from_ref(&existing)).unwrap();
        gate.admit(&[pending]).unwrap();
        assert!(!gate.close_reservations(inst.id(), exit)[0].is_resting_limit);
        gate.admit(&[contra("B2", "49994")]).unwrap();
        gate.release(&ClientOrderId::from("B2"));
        gate.admit_amend(&cid, Some(Price::from("49993")), None, None)
            .unwrap();
        gate.reject_amend(&cid, None);
        // A pending retreat cannot hide the actual limit when the stop triggers.
        gate.admit_amend(&cid, Some(Price::from("49999")), None, None)
            .unwrap();
        cache
            .update_order(&OrderEventAny::Triggered(event))
            .unwrap();
        gate.on_order_triggered(&cache, &event, None);
        gate.on_order_triggered(&cache, &event, None);
        assert_eq!(
            gate.admit(&[contra("B3", "49994")]).unwrap_err().code,
            "self_trade_prevented"
        );
        gate.reject_amend(&cid, None);
        for (side, id, px) in [
            (bid, existing.client_order_id, existing.price),
            (exit, cid, limit),
        ] {
            let open = gate.close_reservations(inst.id(), side);
            assert_eq!(open.len(), 1);
            assert_eq!(open[0].client_order_id, id);
            assert_eq!(open[0].price, px);
            assert!(open[0].is_resting_limit);
        }
        assert_eq!(
            gate.status().total_open_notional,
            existing.notional.unwrap()
        );
        assert_eq!(
            gate.admit_amend(&cid, Some(existing.price), None, None)
                .unwrap_err()
                .code,
            "self_trade_prevented"
        );
        let safe = contra("B4", "49992");
        gate.admit(std::slice::from_ref(&safe)).unwrap();
        assert_eq!(
            gate.admit_amend(&safe.client_order_id, Some(limit), None, None)
                .unwrap_err()
                .code,
            "self_trade_prevented"
        );
        cache
            .update_order(&OrderEventAny::Canceled(OrderCanceled::new(
                event.trader_id,
                event.strategy_id,
                event.instrument_id,
                cid,
                UUID4::new(),
                event.ts_event,
                event.ts_init,
                false,
                event.venue_order_id,
                event.account_id,
                None,
            )))
            .unwrap();
        gate.on_order_canceled(&cid);
        gate.on_order_triggered(&cache, &event, None);
        assert!(gate.close_reservations(inst.id(), exit).is_empty());
        gate.admit_amend(&safe.client_order_id, Some(limit), None, None)
            .unwrap();
    }

    #[test]
    fn stop_market_budget_survives_account_sync_and_partial_fills() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let venue = inst.id().venue;
        for (side, cents, cap) in [
            (OrderSide::Sell, 100010, 99506),
            (OrderSide::Buy, 100510, 100510),
        ] {
            let PlannedSubmission::Single {
                order,
                params,
                risk,
            } = OrderPlanner::plan_trigger(
                &ctx,
                side,
                Some(Amount::Base(Decimal::new(1, 2))),
                (100006.into(), None, true),
                false,
                None,
                None,
            )
            .unwrap()
            else {
                panic!("single stop expected")
            };
            let cid = order.client_order_id();
            assert_eq!(
                approved_order_price(params.as_ref(), cid.as_str()),
                Some(cap.into())
            );
            let budget = Decimal::new(cents, 2);
            let (mut cache, event) = accepted_conditional_order(order);
            cache.add_instrument(inst.clone()).unwrap();
            let account = event.account_id.unwrap();
            let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
                max_account_exposure: Some(Decimal::new(150008, 2)),
                ..Default::default()
            })
            .unwrap();
            gate.admit(&risk).unwrap();
            let mut follow = risk[0].clone();
            follow.client_order_id = ClientOrderId::from("NEXT");
            follow.price = Price::from("50000");
            follow.notional = Some(500.into());
            let check = || {
                assert_eq!(gate.status().total_open_notional, budget);
                let err = gate.admit(std::slice::from_ref(&follow)).unwrap_err();
                assert_eq!(err.code, "risk_limit_exceeded");
                assert!(err.message.starts_with("Account exposure"));
            };
            check();
            gate.observe_accepted_order(&cache.order(&cid).unwrap())
                .unwrap();
            gate.sync_account_from_cache(&cache, &venue, &account)
                .unwrap();
            check();
            for ms in 1..=2 {
                gate.sync_verified_account(&cache, &venue, &account, ms, 10000.into(), &[])
                    .unwrap();
                check();
            }
            let fill = partial_fill(&event, OrderType::StopMarket, side, Price::from("100006"));
            let streamed = VeloRiskGuard::in_memory();
            streamed.admit(&risk).unwrap();
            cache
                .update_order(&OrderEventAny::Filled(fill.clone()))
                .unwrap();
            gate.sync_account_from_cache(&cache, &venue, &account)
                .unwrap();
            assert_eq!(gate.status().total_open_notional, budget / Decimal::TWO);
            // The first callback may precede the account image or replay a
            // fill that was already included. Neither may reset the unit price.
            for view in [&gate, &streamed] {
                view.on_cached_fill(&cache, &fill);
                view.observe_accepted_order(&cache.order(&cid).unwrap())
                    .unwrap();
                assert_eq!(view.status().total_open_notional, budget / Decimal::TWO);
                for ms in 3..=4 {
                    view.sync_verified_account(&cache, &venue, &account, ms, 10000.into(), &[])
                        .unwrap();
                    assert_eq!(view.status().total_open_notional, budget / Decimal::TWO);
                }
                view.release(&cid);
                assert_eq!(view.status().total_open_notional, Decimal::ZERO);
            }
        }
    }

    #[test]
    fn a_reused_id_cannot_transfer_a_market_budget_to_a_different_order() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("REUSED");
        let qty = Quantity::from("0.01");
        let original = Price::from("100006");
        let buy = OrderSide::Buy;
        for (side, trigger, limit, stop, cents) in [
            (buy, "100006", None, true, 100010),
            (buy, "100006", None, false, 100010),
            (OrderSide::Sell, "100006", None, true, 100010),
            (buy, "99000", None, true, 99000),
            (buy, "100006", Some("99999"), true, 99999),
        ] {
            let order =
                make_trigger_order(&ctx, cid, buy, qty, (original, None, true), false, None);
            let gate = VeloRiskGuard::in_memory();
            gate.admit(&[risk_for(&order, original, Decimal::new(100510, 2), false)])
                .unwrap();
            let (cache, event) = accepted_conditional_order(order);
            let scope = (inst.id().venue, event.account_id.unwrap());
            gate.sync_account_from_cache(&cache, &scope.0, &scope.1)
                .unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::new(100510, 2));
            let replacement = make_trigger_order(
                &ctx,
                cid,
                side,
                qty,
                (Price::from(trigger), limit.map(Price::from), stop),
                false,
                None,
            );
            let (next, _) = accepted_conditional_order(replacement);
            gate.sync_account_from_cache(&next, &scope.0, &scope.1)
                .unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::new(cents, 2));
        }
    }

    #[test]
    fn first_ack_binds_native_market_identity_and_replays_cannot_rebind_it() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("BOUND");
        let trigger = Price::from("100006");
        let order = make_trigger_order(
            &ctx,
            cid,
            OrderSide::Buy,
            Quantity::from("0.01"),
            (trigger, None, true),
            false,
            None,
        );
        let (cache, event) = accepted_conditional_order(order.clone());
        let account = event.account_id.unwrap();
        let venue_id = event.venue_order_id.unwrap();
        for (owner, oid, protection) in [
            (AccountId::from("HYPERLIQUID-002"), venue_id, None),
            (account, VenueOrderId::from("102"), None),
            (account, venue_id, Some(Price::from("99990"))),
        ] {
            let gate = VeloRiskGuard::in_memory();
            gate.admit(&[risk_for(&order, trigger, Decimal::new(100510, 2), false)])
                .unwrap();
            gate.observe_accepted_order(&cache.order(&cid).unwrap())
                .unwrap();
            let mut changed = order.clone();
            if let OrderAny::StopMarket(ref mut stop) = changed {
                stop.protection_price = protection;
            }
            let (next, _) = accepted_conditional_order_for(changed, owner, oid);
            gate.observe_accepted_order(&next.order(&cid).unwrap())
                .unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::new(100510, 2));
            gate.sync_account_from_cache(&next, &inst.id().venue, &owner)
                .unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::new(100010, 2));
        }
    }

    #[test]
    fn cache_quantity_change_after_a_fill_does_not_consume_that_fill_again() {
        use nautilus_model::events::OrderUpdated;

        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("RESIZED-PARTIAL");
        let px = Price::from("100006");
        let order = make_trigger_order(
            &ctx,
            cid,
            OrderSide::Buy,
            Quantity::from("0.01"),
            (px, None, true),
            false,
            None,
        );
        let gate = VeloRiskGuard::in_memory();
        gate.admit(&[risk_for(&order, px, Decimal::new(100510, 2), false)])
            .unwrap();
        let (mut cache, event) = accepted_conditional_order(order);
        let fill = partial_fill(&event, OrderType::StopMarket, OrderSide::Buy, px);
        cache
            .update_order(&OrderEventAny::Filled(fill.clone()))
            .unwrap();
        gate.sync_from_cache(&cache);
        assert_eq!(gate.status().total_open_notional, Decimal::new(50255, 2));
        // Two outstanding quantity changes. The first reaches the cache
        // before its callback. Its smaller total is not another fill.
        for millis in [4, 7] {
            gate.admit_amend(&cid, None, Some(Decimal::new(millis, 3)), None)
                .unwrap();
        }
        let updated = OrderUpdated::new(
            event.trader_id,
            event.strategy_id,
            event.instrument_id,
            cid,
            Quantity::from("0.009"),
            UUID4::new(),
            event.ts_event,
            event.ts_init,
            false,
            event.venue_order_id,
            event.account_id,
            None,
            None,
            None,
            false,
        );
        cache
            .update_order(&OrderEventAny::Updated(updated))
            .unwrap();
        for _ in 0..2 {
            gate.sync_from_cache(&cache);
            assert_eq!(gate.status().total_open_notional, Decimal::new(70357, 2));
        }
    }

    #[test]
    fn pending_market_quantity_converges_when_account_snapshot_precedes_fill() {
        use nautilus_model::{
            data::MarkPriceUpdate, enums::OmsType, identifiers::PositionId, position::Position,
        };
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("PENDING-FILL");
        let px = Price::from("100006");
        let side = OrderSide::Buy;
        let order = make_trigger_order(
            &ctx,
            cid,
            side,
            Quantity::from("0.01"),
            (px, None, true),
            false,
            None,
        );
        let proposal = risk_for(&order, px, Decimal::new(100510, 2), false);
        for (millis, peak, after_ack) in [(12, 70357, 70357), (8, 50255, 30153)] {
            for cache_first in [false, true] {
                for accept in [false, true] {
                    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
                        max_account_exposure: Some(Decimal::new(200008, 2)),
                        ..Default::default()
                    })
                    .unwrap();
                    gate.admit(std::slice::from_ref(&proposal)).unwrap();
                    let (mut cache, event) = accepted_conditional_order(order.clone());
                    let account = event.account_id.unwrap();
                    cache.add_instrument(inst.clone()).unwrap();
                    gate.observe_accepted_order(&cache.order(&cid).unwrap())
                        .unwrap();
                    gate.admit_amend(&cid, None, Some(Decimal::new(millis, 3)), None)
                        .unwrap();
                    let command = UUID4::new();
                    gate.bind_amend(&cid, command);
                    let mut fill = partial_fill(&event, OrderType::StopMarket, side, px);
                    fill.position_id = Some(PositionId::from("PARTIAL"));
                    cache
                        .update_order(&OrderEventAny::Filled(fill.clone()))
                        .unwrap();
                    cache
                        .add_position(&Position::new(&inst, fill.clone()), OmsType::Netting)
                        .unwrap();
                    let mark = MarkPriceUpdate::new(inst.id(), px, fill.ts_event, fill.ts_init);
                    let check = || {
                        assert_eq!(
                            gate.status().total_open_notional,
                            Decimal::new(peak, 2),
                            "amount={millis} cache_first={cache_first}"
                        );
                    };
                    if cache_first {
                        gate.sync_account_from_cache(&cache, &inst.id().venue, &account)
                            .unwrap();
                    } else {
                        gate.on_cached_fill(&cache, &fill);
                    }
                    check();
                    for ms in 1000..=1001 {
                        gate.sync_verified_account(
                            &cache,
                            &inst.id().venue,
                            &account,
                            ms,
                            10000.into(),
                            &[mark],
                        )
                        .unwrap();
                        gate.on_cached_fill(&cache, &fill);
                        check();
                    }
                    // Position 500.03 and the peak of both outcomes count exactly once.
                    let mut follow = proposal.clone();
                    follow.client_order_id = ClientOrderId::from("FOLLOW");
                    let room = Decimal::new(200008 - 50003 - peak, 2);
                    follow.price = Price::from("50000");
                    follow.notional = Some(room + Decimal::new(1, 2));
                    let err = gate.admit(std::slice::from_ref(&follow)).unwrap_err();
                    assert!(err.message.starts_with("Account exposure"));
                    for ntl in [750.into(), room] {
                        follow.notional = Some(ntl);
                        gate.admit(std::slice::from_ref(&follow)).unwrap();
                        gate.release(&follow.client_order_id);
                    }
                    if accept {
                        gate.on_order_updated(&cid, Some(command), None, None);
                    } else {
                        gate.reject_amend(&cid, Some(command));
                    }
                    assert_eq!(
                        gate.status().total_open_notional,
                        Decimal::new(if accept { after_ack } else { 50255 }, 2)
                    );
                }
            }
        }
    }

    #[test]
    fn pending_quantity_uses_the_bound_unit_budget_until_a_price_change() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("RESIZE");
        let trigger = Price::from("100006");
        let side = OrderSide::Buy;
        let order = make_trigger_order(
            &ctx,
            cid,
            side,
            Quantity::from("0.01"),
            (trigger, None, true),
            false,
            None,
        );
        let proposal = risk_for(&order, trigger, Decimal::new(100510, 2), false);
        let larger = Decimal::new(12, 3);
        let capped = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
            max_account_exposure: Some(Decimal::new(120611, 2)),
            ..Default::default()
        })
        .unwrap();
        capped.admit(std::slice::from_ref(&proposal)).unwrap();
        assert_eq!(
            capped
                .admit_amend(&cid, None, Some(larger), None)
                .unwrap_err()
                .code,
            "risk_limit_exceeded"
        );
        for accept in [true, false] {
            let (mut cache, event) = accepted_conditional_order(order.clone());
            let gate = VeloRiskGuard::in_memory();
            gate.admit(std::slice::from_ref(&proposal)).unwrap();
            gate.admit_amend(&cid, None, Some(larger), None).unwrap();
            let command = UUID4::new();
            gate.bind_amend(&cid, command);
            gate.observe_accepted_order(&cache.order(&cid).unwrap())
                .unwrap();
            gate.sync_from_cache(&cache);
            assert_eq!(gate.status().total_open_notional, Decimal::new(120612, 2));
            let fill = partial_fill(&event, OrderType::StopMarket, side, trigger);
            cache
                .update_order(&OrderEventAny::Filled(fill.clone()))
                .unwrap();
            gate.on_cached_fill(&cache, &fill);
            gate.on_cached_fill(&cache, &fill);
            gate.sync_from_cache(&cache);
            assert_eq!(gate.status().total_open_notional, Decimal::new(70357, 2));
            if accept {
                gate.on_order_updated(&cid, Some(command), None, None);
            } else {
                gate.reject_amend(&cid, Some(command));
            }
            let leaves = Decimal::new(if accept { 7 } else { 5 }, 3);
            assert_eq!(
                gate.status().total_open_notional,
                leaves * Decimal::from(100510)
            );
            let lower = Price::from("99999");
            gate.admit_amend(&cid, Some(lower), None, None).unwrap();
            gate.on_order_updated(&cid, None, Some(lower), None);
            assert_eq!(
                gate.status().total_open_notional,
                leaves * lower.as_decimal()
            );
            gate.on_order_updated(&cid, None, Some(trigger), None);
            assert_eq!(
                gate.status().total_open_notional,
                leaves * trigger.as_decimal()
            );
        }
    }

    #[test]
    fn cold_stop_market_uses_observable_prices_without_assuming_original_slippage() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("COLD");
        for (side, protection, cents) in [
            (OrderSide::Buy, None, 100010),
            (OrderSide::Sell, None, 100010),
            (OrderSide::Buy, Some("100510"), 100510),
            (OrderSide::Sell, Some("99506"), 100010),
        ] {
            let mut order = make_trigger_order(
                &ctx,
                cid,
                side,
                Quantity::from("0.01"),
                (Price::from("100006"), None, true),
                false,
                None,
            );
            if let OrderAny::StopMarket(ref mut stop) = order {
                stop.protection_price = protection.map(Price::from);
            }
            let (mut cache, event) = accepted_conditional_order(order);
            cache.add_instrument(inst.clone()).unwrap();
            let cold = VeloRiskGuard::in_memory();
            let external = VeloRiskGuard::in_memory();
            for _ in 0..2 {
                cold.sync_account_from_cache(&cache, &inst.id().venue, &event.account_id.unwrap())
                    .unwrap();
                external
                    .observe_accepted_order(&cache.order(&cid).unwrap())
                    .unwrap();
                for gate in [&cold, &external] {
                    assert_eq!(gate.status().total_open_notional, Decimal::new(cents, 2));
                    assert!(!gate.close_reservations(inst.id(), side)[0].is_resting_limit);
                }
            }
        }
    }

    #[test]
    fn partial_fill_and_trigger_ordering_agree_with_rebuild() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("STOP");
        let limit = Price::from("48999");
        let qty = Quantity::from("0.01");
        let bid = make_limit_order(
            &ctx,
            ClientOrderId::from("BID"),
            OrderSide::Buy,
            qty,
            limit,
            (TimeInForce::Gtc, false, false),
            None,
        );
        let contra = risk_for(&bid, limit, qty.as_decimal() * limit.as_decimal(), true);
        for global in [false, true] {
            for pending in [None, Some(false), Some(true)] {
                for fill_first in [true, false] {
                    let order = make_trigger_order(
                        &ctx,
                        cid,
                        OrderSide::Sell,
                        qty,
                        (Price::from("49000"), Some(limit), true),
                        true,
                        None,
                    );
                    let (mut cache, event) = accepted_conditional_order(order);
                    let gate = VeloRiskGuard::in_memory();
                    gate.set_global_event_sync(global);
                    gate.sync_from_cache(&cache);
                    let account = event.account_id.unwrap();
                    let scope = global.then_some((inst.id().venue, account));
                    if !fill_first {
                        cache
                            .update_order(&OrderEventAny::Triggered(event))
                            .unwrap();
                        gate.on_order_triggered(&cache, &event, scope);
                    }
                    let ts = event.ts_event;
                    if let Some(cancel) = pending {
                        let native = if cancel {
                            OrderEventAny::PendingCancel(OrderPendingCancel::new(
                                ctx.trader_id,
                                ctx.strategy_id,
                                inst.id(),
                                cid,
                                Some(account),
                                UUID4::new(),
                                ts,
                                ts,
                                false,
                                event.venue_order_id,
                            ))
                        } else {
                            gate.admit_amend(&cid, Some(Price::from("49001")), None, None)
                                .unwrap();
                            OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
                                ctx.trader_id,
                                ctx.strategy_id,
                                inst.id(),
                                cid,
                                Some(account),
                                UUID4::new(),
                                ts,
                                ts,
                                false,
                                event.venue_order_id,
                            ))
                        };
                        cache.update_order(&native).unwrap();
                    }
                    let fill = partial_fill(&event, OrderType::StopLimit, OrderSide::Sell, limit);
                    cache
                        .update_order(&OrderEventAny::Filled(fill.clone()))
                        .unwrap();
                    gate.on_cached_fill(&cache, &fill);
                    gate.on_cached_fill(&cache, &fill);
                    let partial = gate.close_reservations(inst.id(), OrderSide::Sell);
                    assert_eq!(partial[0].remaining_qty, Decimal::new(5, 3));
                    assert!(partial[0].is_resting_limit);
                    if fill_first {
                        // A pending update can still accept a trigger, whereas
                        // PartiallyFilled rejects it. Protection must already hold.
                        let late = cache.update_order(&OrderEventAny::Triggered(event));
                        if pending.is_none() {
                            assert!(late.is_err());
                        }
                        if late.is_ok() {
                            gate.on_order_triggered(&cache, &event, scope);
                        }
                    }
                    if pending == Some(false) {
                        gate.reject_amend(&cid, None);
                    }
                    let cold = VeloRiskGuard::in_memory();
                    cold.sync_account_from_cache(&cache, &inst.id().venue, &account)
                        .unwrap();
                    for view in [&gate, &cold] {
                        let open = view.close_reservations(inst.id(), OrderSide::Sell);
                        assert_eq!(open.len(), 1);
                        assert_eq!(open[0].remaining_qty, Decimal::new(5, 3));
                        assert!(open[0].is_resting_limit);
                        assert_eq!(open[0].price, limit);
                        assert_eq!(
                            view.admit(std::slice::from_ref(&contra)).unwrap_err().code,
                            "self_trade_prevented"
                        );
                    }
                    gate.release(&cid);
                    gate.on_cached_fill(&cache, &fill);
                    assert!(
                        gate.close_reservations(inst.id(), OrderSide::Sell)
                            .is_empty()
                    );
                }
            }
        }
    }

    fn partial_fill(
        event: &OrderTriggered,
        kind: OrderType,
        side: OrderSide,
        price: Price,
    ) -> OrderFilled {
        OrderFilled::new(
            event.trader_id,
            event.strategy_id,
            event.instrument_id,
            event.client_order_id,
            event.venue_order_id.unwrap(),
            event.account_id.unwrap(),
            TradeId::from("PART"),
            side,
            kind,
            Quantity::from("0.005"),
            price,
            Currency::USDC(),
            LiquiditySide::Maker,
            UUID4::new(),
            event.ts_event,
            event.ts_init,
            false,
            None,
            None,
            None,
        )
    }

    #[test]
    fn partial_fill_does_not_rest_an_ioc_fok_or_protected_stop_market() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("STOP");
        let limit = Price::from("48999");
        for tif in [TimeInForce::Gtc, TimeInForce::Ioc, TimeInForce::Fok] {
            let mut order = make_trigger_order(
                &ctx,
                cid,
                OrderSide::Sell,
                Quantity::from("0.01"),
                (
                    Price::from("49000"),
                    (tif != TimeInForce::Gtc).then_some(limit),
                    true,
                ),
                true,
                None,
            );
            match &mut order {
                OrderAny::StopMarket(o) => o.protection_price = Some(limit),
                OrderAny::StopLimit(o) => o.time_in_force = tif,
                _ => unreachable!(),
            }
            let kind = order.order_type();
            let (mut cache, event) = accepted_conditional_order(order);
            let gate = VeloRiskGuard::in_memory();
            gate.sync_from_cache(&cache);
            let fill = partial_fill(&event, kind, OrderSide::Sell, limit);
            cache
                .update_order(&OrderEventAny::Filled(fill.clone()))
                .unwrap();
            gate.on_cached_fill(&cache, &fill);
            gate.sync_triggered_limits(&cache, inst.id(), &event.account_id.unwrap());
            assert!(!gate.close_reservations(inst.id(), OrderSide::Sell)[0].is_resting_limit);
            gate.sync_from_cache(&cache);
            assert!(!gate.close_reservations(inst.id(), OrderSide::Sell)[0].is_resting_limit);
        }
    }

    #[test]
    fn replay_amend_observes_a_cache_trigger_even_without_a_callback() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let qty = Quantity::from("0.01");
        let limit = Price::from("49994");
        let exit = make_trigger_order(
            &ctx,
            ClientOrderId::from("STOP"),
            OrderSide::Sell,
            qty,
            (Price::from("49995"), Some(limit), true),
            true,
            None,
        );
        let (mut cache, event) = accepted_conditional_order(exit);
        let gate = VeloRiskGuard::in_memory();
        gate.sync_from_cache(&cache);
        let bid = ClientOrderId::from("BID");
        let px = Price::from("49992");
        let order = make_limit_order(
            &ctx,
            bid,
            OrderSide::Buy,
            qty,
            px,
            (TimeInForce::Gtc, false, false),
            None,
        );
        gate.admit(&[risk_for(
            &order,
            px,
            qty.as_decimal() * px.as_decimal(),
            true,
        )])
        .unwrap();
        cache.add_order(order, None, None, false).unwrap();
        cache
            .update_order(&OrderEventAny::Triggered(event))
            .unwrap();
        let legs = [(bid, Some(limit), None)];
        gate.check_strategy_amendments(&cache, ctx.strategy_id, inst.id(), None, &legs)
            .unwrap();
        assert_eq!(
            gate.admit_batch_amend(&legs, None).unwrap_err().code,
            "self_trade_prevented"
        );
        gate.admit_amend(&bid, Some(Price::from("49993")), None, None)
            .unwrap();
    }

    #[test]
    fn cache_rebuild_only_indexes_triggered_resting_limits() {
        let inst = btc_inst();
        let ctx = market_context(&inst);
        let cid = ClientOrderId::from("EXIT");
        let side = OrderSide::Buy;
        let trigger = Price::from("50025");
        let limit = Price::from("50026");
        for (is_stop, px) in [(true, None), (true, Some(limit)), (false, Some(limit))] {
            let mut order = make_trigger_order(
                &ctx,
                cid,
                side,
                Quantity::from("0.01"),
                (trigger, px, is_stop),
                true,
                None,
            );
            if let OrderAny::StopMarket(ref mut stop) = order {
                stop.protection_price = Some(limit);
            }
            let (mut cache, event) = accepted_conditional_order(order);
            let gate = VeloRiskGuard::in_memory();
            gate.sync_from_cache(&cache);
            let external = VeloRiskGuard::in_memory();
            external
                .observe_accepted_order(&cache.order(&cid).unwrap())
                .unwrap();
            assert!(!external.close_reservations(inst.id(), side)[0].is_resting_limit);
            let dormant = gate.close_reservations(inst.id(), side);
            assert_eq!(dormant.len(), 1);
            assert!(!dormant[0].is_resting_limit);
            if px.is_none() {
                continue;
            }
            gate.admit_amend(&cid, Some(Price::from("50022")), None, None)
                .unwrap();
            cache
                .update_order(&OrderEventAny::Triggered(event))
                .unwrap();
            gate.sync_from_cache(&cache);
            gate.reject_amend(&cid, None);
            let cold = VeloRiskGuard::in_memory();
            let venue = inst.id().venue;
            let account = event.account_id.unwrap();
            cold.sync_account_from_cache(&cache, &venue, &account)
                .unwrap();
            let other = AccountId::from("HYPERLIQUID-002");
            external.on_order_triggered(&cache, &event, Some((venue, other)));
            external.on_order_triggered(&cache, &event, Some((Venue::from("OTHER"), account)));
            let scope = Some((venue, account));
            external.on_order_triggered(
                &cache,
                &OrderTriggered {
                    account_id: Some(other),
                    ..event
                },
                scope,
            );
            assert!(!external.close_reservations(inst.id(), side)[0].is_resting_limit);
            external.on_order_triggered(&cache, &event, scope);
            let version = || {
                external
                    .state_version()
                    .load(std::sync::atomic::Ordering::Acquire)
            };
            let promoted = version();
            external.on_order_triggered(&cache, &event, scope);
            assert_eq!(version(), promoted);
            let unsolicited = VeloRiskGuard::in_memory();
            unsolicited.on_order_triggered(&cache, &event, scope);
            for view in [&gate, &cold, &external, &unsolicited] {
                let open = view.close_reservations(inst.id(), side);
                assert_eq!(open.len(), 1);
                assert!(open[0].is_resting_limit);
                assert_eq!(open[0].price, limit);
            }
        }
    }

    #[test]
    fn only_reducing_market_ioc_and_fok_orders_bypass_resting_self_cross() {
        let inst = btc_inst();
        for (held, side, price) in [
            (OrderSide::Buy, OrderSide::Sell, 50000),
            (OrderSide::Sell, OrderSide::Buy, 50001),
        ] {
            let mut ctx = market_context(&inst);
            let qty = Decimal::new(1, 2);
            ctx.open_position_qty = Some((held, qty));
            let limit = |side, tif, reduce_only| {
                OrderPlanner::plan_limit(
                    &ctx,
                    side,
                    Amount::Base(qty),
                    price.into(),
                    (tif, false, reduce_only),
                    EntryOpts {
                        ttl_ms: None,
                        explicit_cid: None,
                        sl: None,
                        tp: None,
                    },
                )
                .unwrap()
            };
            let gate = VeloRiskGuard::in_memory();
            let PlannedSubmission::Single { risk: entry, .. } =
                limit(held, TimeInForce::Gtc, false)
            else {
                panic!("expected entry")
            };
            gate.admit(&entry).unwrap();
            gate.on_order_filled(
                &entry[0].client_order_id,
                inst.id(),
                held,
                qty,
                price.into(),
                true,
            );
            let PlannedSubmission::Single { risk: resting, .. } =
                limit(held, TimeInForce::Gtc, false)
            else {
                panic!("expected resting limit")
            };
            gate.admit(&resting).unwrap();
            for reduce_only in [false, true] {
                let trade = StrategyTrade::Market {
                    instrument_id: inst.id(),
                    side,
                    amount: "0.01".into(),
                    slippage_bps: None,
                    sl: None,
                    tp: None,
                    reduce_only,
                    ttl_ms: None,
                    client_order_id: None,
                };
                let PlannedStrategyTrade::Submit(market) =
                    OrderPlanner::plan_strategy_trade(&trade, &ctx).unwrap()
                else {
                    panic!("expected market submission")
                };
                for plan in [
                    *market,
                    limit(side, TimeInForce::Ioc, reduce_only),
                    limit(side, TimeInForce::Fok, reduce_only),
                ] {
                    let PlannedSubmission::Single {
                        order,
                        params,
                        risk,
                    } = plan
                    else {
                        panic!("expected single order")
                    };
                    assert!(!risk[0].is_resting_limit);
                    assert_eq!(risk[0].reduce_only, reduce_only);
                    let checks = crate::risk_guard::extract_opening_price_checks(
                        &[order],
                        params.as_ref(),
                        &inst,
                        ctx.quote,
                    );
                    let result = gate.admit_with_price_guard(&risk, &checks, None, 1);
                    if reduce_only {
                        result.unwrap();
                        gate.release(&risk[0].client_order_id);
                    } else {
                        assert_eq!(result.unwrap_err().code, "self_trade_prevented");
                    }
                }
            }
        }
    }

    #[test]
    fn strategy_reductions_require_owned_size_after_conversion_and_across_legs() {
        let inst = btc_inst();
        let mut ctx = PlanContext {
            trader_id: TraderId::from("TRADER-001"),
            strategy_id: StrategyId::from("STRATEGY-001"),
            instrument: &inst,
            quote: None,
            mark_price: Some(Price::from("50000.00")),
            available_quote_balance: Some(Decimal::from(10_000)),
            open_position_qty: None,
            ts_init: UnixNanos::from(1),
        };
        let plan = |ctx: &PlanContext<'_>, side, amount: &str| {
            OrderPlanner::plan_strategy_trade(
                &StrategyTrade::Market {
                    instrument_id: inst.id(),
                    side,
                    amount: amount.into(),
                    slippage_bps: None,
                    sl: None,
                    tp: None,
                    reduce_only: true,
                    ttl_ms: None,
                    client_order_id: None,
                },
                ctx,
            )
        };
        for amount in ["0.01", "500$", "100%"] {
            assert_eq!(
                plan(&ctx, OrderSide::Sell, amount).unwrap_err().code,
                "no_open_position"
            );
        }
        ctx.open_position_qty = Some((OrderSide::Buy, Decimal::new(1, 2)));
        for amount in ["0.01", "500$", "100%"] {
            assert_eq!(
                plan(&ctx, OrderSide::Buy, amount).unwrap_err().code,
                "invalid_input"
            );
            plan(&ctx, OrderSide::Sell, amount).unwrap();
        }
        for amount in ["0.011", "550$"] {
            assert_eq!(
                plan(&ctx, OrderSide::Sell, amount).unwrap_err().code,
                "invalid_input"
            );
        }
        let leg = |amount: &str| StrategyBatchOrder::Market {
            side: OrderSide::Sell,
            amount: amount.into(),
            slippage_bps: None,
            reduce_only: true,
        };
        OrderPlanner::plan_batch(&[leg("50%"), leg("250$")], &ctx).unwrap();
        let ordinary = |side, amount: &str| StrategyBatchOrder::Market {
            side,
            amount: amount.into(),
            slippage_bps: None,
            reduce_only: false,
        };
        let sell = ordinary(OrderSide::Sell, "0.006");
        for legs in [[sell.clone(), leg("100%")], [leg("100%"), sell.clone()]] {
            assert_eq!(
                OrderPlanner::plan_batch(&legs, &ctx).unwrap_err().code,
                "invalid_input"
            );
        }
        OrderPlanner::plan_batch(&[leg("40%"), sell.clone()], &ctx).unwrap();
        OrderPlanner::plan_batch(&[ordinary(OrderSide::Buy, "0.006"), leg("100%")], &ctx).unwrap();
        OrderPlanner::plan_batch(&[sell.clone(), sell], &ctx).unwrap();
        assert_eq!(
            OrderPlanner::plan_batch(&[leg("50%"), leg("0.006")], &ctx)
                .unwrap_err()
                .code,
            "invalid_input"
        );
        let stop = StrategyTrade::Stop {
            instrument_id: inst.id(),
            side: OrderSide::Sell,
            amount: None,
            trigger: "49000".into(),
            limit_price: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        };
        let PlannedStrategyTrade::Submit(sub) =
            OrderPlanner::plan_strategy_trade(&stop, &ctx).unwrap()
        else {
            panic!("expected submit")
        };
        let PlannedSubmission::Single { order, params, .. } = *sub else {
            panic!("expected stop")
        };
        assert!(order.is_reduce_only());
        assert_eq!(order.quantity(), Quantity::from("0.0100"));
        assert!(!params.is_some_and(|p| p.get(PARAMS_CLOSE_POSITION).is_some()));
    }

    #[test]
    fn plans_limit_market_stop_and_close_commands_with_ttl() {
        let inst = btc_inst();
        let ctx = PlanContext {
            open_position_qty: Some((OrderSide::Buy, Decimal::from_str_exact("0.5").unwrap())),
            ts_init: UnixNanos::from(1_700_000_000_000_000_000),
            ..market_context(&inst)
        };

        let limit_cmd =
            Command::parse_repl("limit buy 500$ 49000 --post-only --ttl-ms 2500").unwrap();
        let PlannedSubmission::Single {
            order,
            params,
            risk,
        } = OrderPlanner::plan_command(&limit_cmd, &ctx).unwrap()
        else {
            panic!("expected single limit");
        };
        let price_only =
            OrderPlanner::resolve_amendment(&order, Some(Price::from("49100.00")), None).unwrap();
        assert_eq!(price_only.total, order.quantity());
        assert_eq!(price_only.remaining, order.leaves_qty());
        let qty_only =
            OrderPlanner::resolve_amendment(&order, None, Some(Quantity::from("0.002"))).unwrap();
        assert_eq!(qty_only.price, order.price());
        assert_eq!(qty_only.total, Quantity::from("0.002"));
        assert!(order.is_post_only());
        assert_eq!(
            params
                .unwrap()
                .get(PARAMS_EXPIRES_AFTER_MS)
                .and_then(|v| v.as_u64()),
            Some(1_700_000_002_500)
        );
        assert!(risk[0].is_resting_limit);

        let buy_cmd = Command::parse_repl("buy 0.1").unwrap();
        let PlannedSubmission::Single { order, risk, .. } =
            OrderPlanner::plan_command(&buy_cmd, &ctx).unwrap()
        else {
            panic!("expected single market");
        };
        assert_eq!(order.order_side(), OrderSide::Buy);
        assert!(!risk[0].is_resting_limit);

        let sell_cmd = Command::parse_repl("market sell 0.01 --slippage-bps 1").unwrap();
        let PlannedSubmission::Single { order, params, .. } =
            OrderPlanner::plan_command(&sell_cmd, &ctx).unwrap()
        else {
            panic!("expected single sell");
        };
        assert_eq!(
            crate::params::approved_order_price(params.as_ref(), order.client_order_id().as_str()),
            Some(Decimal::from(49_995))
        );

        let close_cmd = Command::parse_repl("close 50%").unwrap();
        let PlannedSubmission::Single { order, params, .. } =
            OrderPlanner::plan_command(&close_cmd, &ctx).unwrap()
        else {
            panic!("expected single close");
        };
        assert!(order.is_reduce_only());
        assert_eq!(order.order_side(), OrderSide::Sell);
        assert_eq!(
            crate::params::approved_order_price(params.as_ref(), order.client_order_id().as_str()),
            Some(Decimal::from(49_750))
        );
        assert_eq!(
            order.quantity().as_decimal(),
            Decimal::from_str_exact("0.25").unwrap()
        );
    }

    #[test]
    fn plans_native_normal_tpsl_brackets_and_validates_bounds() {
        let inst = btc_inst();
        let quote = QuoteTick::new(
            inst.id(),
            Price::from("50000.00"),
            Price::from("50001.00"),
            Quantity::from("2.0"),
            Quantity::from("2.0"),
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(1_000_000_000),
        );
        let ctx = PlanContext {
            trader_id: TraderId::from("TRADER-001"),
            strategy_id: StrategyId::from("STRAT-1"),
            instrument: &inst,
            quote: Some(quote),
            mark_price: None,
            available_quote_balance: Some(Decimal::from(10_000)),
            open_position_qty: None,
            ts_init: UnixNanos::from(1_700_000_000_000_000_000),
        };
        let trade = StrategyTrade::Limit {
            instrument_id: inst.id(),
            side: OrderSide::Buy,
            amount: "0.1".into(),
            price: "49500".into(),
            tif: Some(StrategyTimeInForce::Gtc),
            sl: Some("48500".into()),
            tp: Some("52000".into()),
            reduce_only: false,
            ttl_ms: None,
            client_order_id: Some("ENT-1".into()),
        };
        let PlannedStrategyTrade::Submit(sub) =
            OrderPlanner::plan_strategy_trade(&trade, &ctx).unwrap()
        else {
            panic!("expected submit");
        };
        let PlannedSubmission::List { orders, risk, .. } = *sub else {
            panic!("expected bracket list");
        };
        assert_eq!(orders.len(), 3);
        assert_eq!(orders[0].contingency_type(), Some(ContingencyType::Oto));
        assert!(!orders[0].is_reduce_only());
        assert_eq!(orders[1].contingency_type(), Some(ContingencyType::Oco));
        assert!(orders[1].is_reduce_only());
        assert_eq!(
            orders[1].parent_order_id(),
            Some(orders[0].client_order_id())
        );
        assert_eq!(orders[2].contingency_type(), Some(ContingencyType::Oco));
        assert!(orders[2].is_reduce_only());
        assert_eq!(
            orders[2].parent_order_id(),
            Some(orders[0].client_order_id())
        );
        assert_eq!(
            orders[1].linked_order_ids(),
            Some([orders[2].client_order_id()].as_slice())
        );
        assert_eq!(
            orders[2].linked_order_ids(),
            Some([orders[1].client_order_id()].as_slice())
        );
        assert!(!risk[0].reduce_only && risk[1].reduce_only && risk[2].reduce_only);

        // Reject invalid SL direction and reduce_only + sl/tp
        let bad_sl = StrategyTrade::Market {
            instrument_id: inst.id(),
            side: OrderSide::Buy,
            amount: "0.1".into(),
            slippage_bps: None,
            sl: Some("51000".into()),
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: None,
        };
        assert_eq!(
            OrderPlanner::plan_strategy_trade(&bad_sl, &ctx)
                .unwrap_err()
                .code,
            "invalid_input"
        );
        let bad_ro = StrategyTrade::Market {
            instrument_id: inst.id(),
            side: OrderSide::Buy,
            amount: "0.1".into(),
            slippage_bps: None,
            sl: Some("49000".into()),
            tp: None,
            reduce_only: true,
            ttl_ms: None,
            client_order_id: None,
        };
        assert_eq!(
            OrderPlanner::plan_strategy_trade(&bad_ro, &ctx)
                .unwrap_err()
                .code,
            "invalid_input"
        );
    }
}
